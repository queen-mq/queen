//! WP-1.7c — the real [`RaftFacade`] end to end (PLAN_RAFT.md §9.1, §7.5, D7).
//!
//! These build the facade DIRECTLY (not through the process-global builder hook,
//! which the boot paths register and the WP-1.7a seam tests must not see), each
//! over its own throwaway data directory, and drive the message path the way a
//! receiver does: a wire-shaped body in, the rendered wire body out, and — for a
//! pop — the payload bytes read back off this node's own queue logs.
//!
//! What they prove:
//! - push renders `queued` verdicts with offsets, and a retry with the same
//!   `transactionId` renders `duplicate` at the ORIGINAL offset (the dedup smoke
//!   the WP asks for);
//! - a queue-mode pop claims the pushed messages, renders every wire field, and
//!   the payloads come back off the files (D7);
//! - renew reports the live lease; ack advances the cursor and a second pop is
//!   empty;
//! - a `kill`-free restart (shutdown + reopen of the same directory) recovers the
//!   pushed state — the facade over the LocalReplicator's recovery (§11.5).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::Value;

use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiReq, Deadline, PopReq, PushReq, RenewReq, ReqCtx, Rsm, RsmBuildCtx, RsmError,
};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    // A small store map keeps the sparse file tiny on a laptop (§0.3 smoke).
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-facade-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn build_ctx(dir: &Path) -> RsmBuildCtx {
    RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 85.0,
        disk_low_pct: 80.0,
    }
}

fn ctx() -> ReqCtx {
    ReqCtx::new(
        crate::config::DEFAULT_TENANT,
        Deadline::after(Duration::from_secs(5)),
    )
}

fn parse(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|e| panic!("bad JSON body: {e}\n{body}"))
}

/// Every dead letter filed on this node, once at least `want` have become
/// visible to a fresh read. The reply to an ack is delivered on `applied()`
/// (I4) while the store write txn stays open; the commit that makes the row
/// visible to an independent read follows on the ratified store-commit cadence
/// (`QUEEN_RAFT_STORE_COMMIT_MS`, 4 ms), so a read the instant the ack returns
/// can miss it. Poll briefly rather than race the cadence.
async fn dlq_rows_settled(
    facade: &RaftFacade,
    want: usize,
) -> Vec<crate::rsm::store::rows::DlqRow> {
    let mut rows = facade.dlq_rows();
    for _ in 0..400 {
        if rows.len() >= want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        rows = facade.dlq_rows();
    }
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn push_pop_renew_ack_render_end_to_end() {
    let dir = scratch("e2e");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    // ---- push three messages to one queue (queue implicitly created) --------
    let push = facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"orders","payload":{"n":1},"transactionId":"t1"},
                    {"queue":"orders","payload":{"n":2},"transactionId":"t2"},
                    {"queue":"orders","payload":{"n":3},"transactionId":"t3"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let arr = parse(&push.body);
    let items = arr.as_array().expect("push array");
    assert_eq!(items.len(), 3);
    for (i, it) in items.iter().enumerate() {
        assert_eq!(it["status"], "queued", "item {i}: {it}");
        assert_eq!(it["offset"].as_u64(), Some(i as u64), "gapless offsets");
        assert!(it["message_id"].as_str().is_some_and(|s| !s.is_empty()));
    }

    // ---- pop them (queue mode seeds `all`, so it sees the backlog) -----------
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "orders".into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    assert!(!popped.empty, "the pop must claim the backlog");
    let pop = parse(&popped.body);
    let msgs = pop["messages"].as_array().expect("messages");
    assert_eq!(msgs.len(), 3, "three messages: {}", popped.body);
    // Payloads come back off this node's files (D7), in order.
    assert_eq!(msgs[0]["data"]["n"], 1);
    assert_eq!(msgs[1]["data"]["n"], 2);
    assert_eq!(msgs[2]["data"]["n"], 3);
    assert_eq!(msgs[0]["transactionId"], "t1");
    assert_eq!(msgs[0]["offset"].as_u64(), Some(0));
    let partition_id = pop["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease_id = pop["leaseId"].as_str().expect("leaseId").to_string();
    assert!(
        !lease_id.is_empty(),
        "a leased (non-autoAck) pop has a leaseId"
    );

    // ---- renew the live lease ------------------------------------------------
    let renew = facade
        .renew(
            ctx(),
            RenewReq {
                lease_id: lease_id.clone(),
                seconds: 30,
            },
        )
        .await
        .expect("renew");
    let rn = parse(&renew.body);
    assert_eq!(rn["success"], true, "renew of a live lease: {}", renew.body);
    assert!(rn["renewed"].as_i64().unwrap_or(0) >= 1);

    // An unknown transaction is a resolved request with a negative verdict,
    // not a successful noop. Keep the wording both SDK conformance suites use
    // as their retry-safety signal.
    let unknown = facade
        .ack(
            ctx(),
            AckReq {
                queue: Some("orders".into()),
                group: "__QUEUE_MODE__".into(),
                raw: format!(
                    r#"{{"transactionId":"ghost","partitionId":"{partition_id}","status":"completed","leaseId":"{lease_id}"}}"#
                )
                .into_bytes(),
            },
        )
        .await
        .expect("unknown ack");
    let unknown = parse(&unknown.body);
    assert_eq!(unknown[0]["success"], false, "{unknown}");
    assert!(
        unknown[0]["error"]
            .as_str()
            .is_some_and(|error| error.contains("unresolv")),
        "{unknown}"
    );

    // ---- ack all three -------------------------------------------------------
    let ack_body = format!(
        r#"{{"consumerGroup":"__QUEUE_MODE__","acknowledgments":[
            {{"transactionId":"t1","partitionId":"{pid}","status":"completed","leaseId":"{lease}"}},
            {{"transactionId":"t2","partitionId":"{pid}","status":"completed","leaseId":"{lease}"}},
            {{"transactionId":"t3","partitionId":"{pid}","status":"completed","leaseId":"{lease}"}}
        ]}}"#,
        pid = partition_id,
        lease = lease_id,
    );
    let acked = facade
        .ack(
            ctx(),
            AckReq {
                queue: Some("orders".into()),
                group: "__QUEUE_MODE__".into(),
                raw: ack_body.into_bytes(),
            },
        )
        .await
        .expect("ack");
    let ack = parse(&acked.body);
    let results = ack.as_array().expect("ack array");
    assert_eq!(results.len(), 3);
    for (i, r) in results.iter().enumerate() {
        assert_eq!(r["success"], true, "ack result: {r}");
        assert_eq!(
            r["transactionId"],
            format!("t{}", i + 1),
            "ack echoes the txn"
        );
    }

    // ---- a second pop finds nothing ------------------------------------------
    let empty = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "orders".into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("second pop");
    assert!(empty.empty, "everything was acked: {}", empty.body);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_retry_with_the_same_transaction_id_is_a_duplicate() {
    let dir = scratch("dedup");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    let body = br#"{"items":[{"queue":"q","payload":{"v":1},"transactionId":"dup"}]}"#.to_vec();

    let first = facade
        .push(ctx(), PushReq { raw: body.clone() })
        .await
        .expect("push 1");
    let f = parse(&first.body);
    assert_eq!(f[0]["status"], "queued");
    assert_eq!(f[0]["offset"].as_u64(), Some(0));

    // A fresh HTTP push of the same transactionId: the dedup window (003) makes
    // it a duplicate at the ORIGINAL offset. (A new request id per push, so this
    // is txn dedup, not request-id dedup.)
    let second = facade
        .push(ctx(), PushReq { raw: body })
        .await
        .expect("push 2");
    let s = parse(&second.body);
    assert_eq!(
        s[0]["status"], "duplicate",
        "retry of the same txn: {}",
        second.body
    );
    assert_eq!(s[0]["offset"].as_u64(), Some(0), "the original offset");
    assert_eq!(
        s[0]["message_id"], f[0]["message_id"],
        "a duplicate reports the original message id"
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// W7 fuzzing finding: the raft push is dispatched before the HTTP boundary's
/// `MAX_TXN_BYTES` check, so the facade enforces the u16 frame limit itself —
/// an over-long transactionId is a 400, never a truncated frame (or, in debug,
/// a `debug_assert` panic in `pack_frames`). Same for a transaction's push op.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_over_long_transaction_id_is_rejected_not_packed() {
    let dir = scratch("txnlen");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    let long = "t".repeat(u16::MAX as usize + 1);
    let body = serde_json::json!({"items": [
        {"queue": "q", "payload": 1, "transactionId": "ok"},
        {"queue": "q", "payload": 2, "transactionId": long},
    ]});
    let err = facade
        .push(
            ctx(),
            PushReq {
                raw: body.to_string().into_bytes(),
            },
        )
        .await
        .expect_err("an over-long transactionId must be refused");
    let shown = format!("{err:?}");
    assert!(
        shown.contains("item 1") && shown.contains("65535"),
        "{shown}"
    );

    let bundle = serde_json::json!({"operations": [
        {"type": "push", "items": [{"queue": "q", "payload": 3, "transactionId": long}]},
    ]});
    let err = facade
        .transaction(
            ctx(),
            crate::rsm::facade::TxnReq {
                raw: bundle.to_string().into_bytes(),
            },
        )
        .await
        .expect_err("an over-long transactionId in a bundle must be refused");
    assert!(format!("{err:?}").contains("65535"), "{err:?}");

    // At the limit exactly is still a valid push.
    let edge = "e".repeat(u16::MAX as usize);
    let body = serde_json::json!({"items": [{"queue": "q", "payload": 4, "transactionId": edge}]});
    let ok = facade
        .push(
            ctx(),
            PushReq {
                raw: body.to_string().into_bytes(),
            },
        )
        .await
        .expect("a 65535-byte transactionId is within the limit");
    assert_eq!(parse(&ok.body)[0]["status"], "queued", "{}", ok.body);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_restart_recovers_the_pushed_state() {
    let dir = scratch("recover");

    // Run 1: push two messages, then shut down cleanly.
    {
        let facade = RaftFacade::open(&build_ctx(&dir)).expect("open 1");
        let push = facade
            .push(
                ctx(),
                PushReq {
                    raw: br#"{"items":[
                        {"queue":"orders","payload":{"n":10},"transactionId":"r1"},
                        {"queue":"orders","payload":{"n":20},"transactionId":"r2"}
                    ]}"#
                    .to_vec(),
                },
            )
            .await
            .expect("push");
        let arr = parse(&push.body);
        assert_eq!(arr[0]["offset"].as_u64(), Some(0));
        assert_eq!(arr[1]["offset"].as_u64(), Some(1));
        facade.shutdown().await;
    }

    // Run 2: reopen the SAME directory and read the backlog back — proving the
    // segments and the store recovered (§11.5).
    {
        let facade = RaftFacade::open(&build_ctx(&dir)).expect("reopen");
        let popped = facade
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "orders".into(),
                    group: None,
                    batch: 10,
                    auto_ack: true,
                    wait: false,
                    timeout_ms: 1000,
                    options: Default::default(),
                },
            )
            .await
            .expect("pop after restart");
        assert!(!popped.empty, "the pushed backlog survived the restart");
        let pop = parse(&popped.body);
        let msgs = pop["messages"].as_array().expect("messages");
        assert_eq!(msgs.len(), 2, "both recovered: {}", popped.body);
        assert_eq!(msgs[0]["data"]["n"], 10);
        assert_eq!(msgs[1]["data"]["n"], 20);
        facade.shutdown().await;
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// Push two messages to one partition, lease both under one pop, then ONE batch
/// ack that completes the first and dead-letters the second. The two acks land
/// on the same `(partition, lease)` target, whose `AckResult` reports the DLQ as
/// a COUNT (`dlq: u32`, WP-1.1's shape). The render must attribute the flag to
/// the item that carried the signal, not broadcast the target's count onto the
/// completed sibling — the batch-ack mis-attribution the refutation caught. The
/// WP's e2e test acked all three as "completed", so it never exercised this.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_mixed_batch_ack_flags_dlq_per_item_not_per_target() {
    let dir = scratch("ack-mixed");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    let push = facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"mix","payload":{"n":1},"transactionId":"done"},
                    {"queue":"mix","payload":{"n":2},"transactionId":"poison"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let arr = parse(&push.body);
    assert_eq!(arr[0]["offset"].as_u64(), Some(0));
    assert_eq!(arr[1]["offset"].as_u64(), Some(1));

    // One pop leases BOTH messages of the one partition under one worker/lease.
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "mix".into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    let pop = parse(&popped.body);
    assert_eq!(pop["messages"].as_array().map(|m| m.len()), Some(2));
    let pid = pop["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease = pop["leaseId"].as_str().expect("leaseId").to_string();
    assert!(!lease.is_empty());

    // ONE target (same pid + lease), mixed statuses: complete `done`, DLQ
    // `poison`.
    let ack_body = format!(
        r#"{{"consumerGroup":"__QUEUE_MODE__","acknowledgments":[
            {{"transactionId":"done","partitionId":"{pid}","status":"completed","leaseId":"{lease}"}},
            {{"transactionId":"poison","partitionId":"{pid}","status":"dlq","leaseId":"{lease}"}}
        ]}}"#,
    );
    let acked = facade
        .ack(
            ctx(),
            AckReq {
                queue: Some("mix".into()),
                group: "__QUEUE_MODE__".into(),
                raw: ack_body.into_bytes(),
            },
        )
        .await
        .expect("ack");
    let results = parse(&acked.body);
    let results = results.as_array().expect("ack array");
    assert_eq!(results.len(), 2);

    // `done` completed and MUST NOT inherit the target's dlq flag.
    assert_eq!(results[0]["transactionId"], "done");
    assert_eq!(results[0]["success"], true, "done: {}", results[0]);
    assert_eq!(
        results[0]["dlq"], false,
        "the completed sibling must not be flagged dlq: {}",
        acked.body
    );
    // `poison` is the one dead letter.
    assert_eq!(results[1]["transactionId"], "poison");
    assert_eq!(results[1]["dlq"], true, "poison: {}", results[1]);

    // Exactly one dead letter was filed, and it is `poison` — not `done`.
    let dlq = dlq_rows_settled(&facade, 1).await;
    assert_eq!(dlq.len(), 1, "exactly one dead letter filed");
    assert_eq!(
        dlq[0].txn, "poison",
        "the dead letter is the poison, not done"
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A forced-DLQ ack files a dead letter that carries the transaction id off the
/// ack wire and the original frame snapshot. DLQ replay must reproduce the
/// original payload rather than a content-less message.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_forced_dlq_ack_files_the_transaction_id() {
    let dir = scratch("dlq-txn");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[{"queue":"pq","payload":{"bad":true},"transactionId":"tx-poison"}]}"#
                    .to_vec(),
            },
        )
        .await
        .expect("push");

    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "pq".into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    let pop = parse(&popped.body);
    let pid = pop["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease = pop["leaseId"].as_str().expect("leaseId").to_string();

    let ack_body = format!(
        r#"{{"transactionId":"tx-poison","partitionId":"{pid}","status":"dlq","leaseId":"{lease}"}}"#,
    );
    let acked = facade
        .ack(
            ctx(),
            AckReq {
                queue: Some("pq".into()),
                group: "__QUEUE_MODE__".into(),
                raw: ack_body.into_bytes(),
            },
        )
        .await
        .expect("ack");
    let res = parse(&acked.body);
    assert_eq!(res[0]["dlq"], true, "the ack reports the dead letter");

    let dlq = dlq_rows_settled(&facade, 1).await;
    assert_eq!(dlq.len(), 1, "one dead letter filed");
    assert_eq!(
        dlq[0].txn, "tx-poison",
        "the filed dead letter carries the txn, not a blank string"
    );
    assert!(
        dlq[0].message_id.is_some(),
        "the original message id is kept"
    );
    assert_eq!(dlq[0].payload, br#"{"bad":true}"#);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A batch nacked as a whole on a spent budget (`retryLimit` 0) goes to the
/// DLQ as a batch, and every item's `dlq` flag says what happened to it; a
/// `retry` above the head stops the settling and its message redelivers.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_nacked_batch_goes_to_the_dlq_as_a_batch_and_each_flag_is_true() {
    let dir = scratch("ack-nack-batch");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let configured = facade
        .api(
            ctx(),
            ApiReq {
                method: "POST".into(),
                path: "/api/v1/configure".into(),
                query: None,
                body: serde_json::to_vec(&serde_json::json!({
                    "queue":"nack","options":{"retryLimit":0,"deadLetterQueue":true}
                }))
                .unwrap(),
            },
        )
        .await
        .expect("configure");
    assert_eq!(configured.status, 200, "{}", configured.body);

    // Round 1: a, b, c all nacked -> all three dead letters.
    // Round 2: d failed, e retry, f failed -> d filed; e and f come back.
    let mut filed = 0;
    for (round, (txns, statuses, want)) in [
        (
            ["a", "b", "c"],
            ["failed", "failed", "failed"],
            [true, true, true],
        ),
        (
            ["d", "e", "f"],
            ["failed", "retry", "failed"],
            [true, false, false],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let items: Vec<String> = txns
            .iter()
            .map(|t| format!(r#"{{"queue":"nack","payload":{{"t":"{t}"}},"transactionId":"{t}"}}"#))
            .collect();
        facade
            .push(
                ctx(),
                PushReq {
                    raw: format!(r#"{{"items":[{}]}}"#, items.join(",")).into_bytes(),
                },
            )
            .await
            .expect("push");
        let popped = facade
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "nack".into(),
                    group: None,
                    batch: 10,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 1000,
                    options: Default::default(),
                },
            )
            .await
            .expect("pop");
        let pop = parse(&popped.body);
        assert_eq!(
            pop["messages"].as_array().map(|m| m.len()),
            Some(3),
            "round {round}"
        );
        let pid = pop["partitionId"]
            .as_str()
            .expect("partitionId")
            .to_string();
        let lease = pop["leaseId"].as_str().expect("leaseId").to_string();
        let acks: Vec<String> = txns
            .iter()
            .zip(statuses)
            .map(|(t, s)| {
                format!(
                    r#"{{"transactionId":"{t}","partitionId":"{pid}","status":"{s}","leaseId":"{lease}"}}"#
                )
            })
            .collect();
        let acked = facade
            .ack(
                ctx(),
                AckReq {
                    queue: Some("nack".into()),
                    group: "__QUEUE_MODE__".into(),
                    raw: format!(
                        r#"{{"consumerGroup":"__QUEUE_MODE__","acknowledgments":[{}]}}"#,
                        acks.join(",")
                    )
                    .into_bytes(),
                },
            )
            .await
            .expect("ack");
        let results = parse(&acked.body);
        let flags: Vec<bool> = results
            .as_array()
            .expect("ack array")
            .iter()
            .map(|r| r["dlq"].as_bool().expect("dlq flag"))
            .collect();
        assert_eq!(flags, want, "round {round}: {}", acked.body);
        filed += want.iter().filter(|w| **w).count();
        let rows = dlq_rows_settled(&facade, filed).await;
        assert_eq!(rows.len(), filed, "round {round}");
    }
    let mut txns: Vec<String> = dlq_rows_settled(&facade, 4)
        .await
        .into_iter()
        .map(|r| r.txn)
        .collect();
    txns.sort();
    assert_eq!(txns, ["a", "b", "c", "d"]);

    // e and f come back.
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "nack".into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    let back: Vec<String> = parse(&popped.body)["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|m| m["transactionId"].as_str().unwrap_or_default().to_string())
        .collect();
    assert_eq!(back, ["e", "f"]);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn phase_two_admin_detail_and_stream_state_accept_the_raft_partition_id() {
    let dir = scratch("phase2-api");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let call = |method: &str, path: &str, body: Value| ApiReq {
        method: method.to_string(),
        path: path.to_string(),
        query: None,
        body: serde_json::to_vec(&body).unwrap(),
    };

    let configured = facade
        .api(
            ctx(),
            call(
                "POST",
                "/api/v1/configure",
                serde_json::json!({
                    "queue":"stream-source",
                    "namespace":"phase2",
                    "task":"state",
                    "options":{"leaseTime":17,"retryLimit":2}
                }),
            ),
        )
        .await
        .expect("configure");
    assert_eq!(configured.status, 200, "{}", configured.body);

    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"stream-source","payload":{"n":1},"transactionId":"stream-tx"},
                    {"queue":"stream-source","payload":{"n":2},"transactionId":"stream-z"},
                    {"queue":"stream-source","payload":{"n":3},"transactionId":"stream-a"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "stream-source".into(),
                group: Some("stream-group".into()),
                batch: 3,
                auto_ack: false,
                wait: false,
                timeout_ms: 1_000,
                options: crate::rsm::facade::PopOptions {
                    subscription_mode: "all".into(),
                    ..Default::default()
                },
            },
        )
        .await
        .expect("pop");
    let pop = parse(&popped.body);
    let pid = pop["partitionId"].as_str().expect("numeric pid");
    let lease = pop["leaseId"].as_str().expect("lease id");
    assert_eq!(pop["messages"].as_array().map(Vec::len), Some(3));
    assert!(pid.parse::<u64>().is_ok(), "Raft partition id: {pid}");

    let detail = facade
        .api(
            ctx(),
            call(
                "GET",
                &format!("/api/v1/messages/{pid}/stream-tx"),
                Value::Null,
            ),
        )
        .await
        .expect("message detail");
    assert_eq!(detail.status, 200, "{}", detail.body);
    let detail = parse(&detail.body);
    assert_eq!(detail["queueConfig"]["leaseTime"], 17);
    assert_eq!(detail["namespace"], "phase2");
    assert_eq!(detail["task"], "state");

    let registered = facade
        .api(
            ctx(),
            call(
                "POST",
                "/streams/v1/queries",
                serde_json::json!({
                    "name":"phase2-stream",
                    "source_queue":"stream-source",
                    "sink_queue":"stream-sink",
                    "config_hash":"hash-1"
                }),
            ),
        )
        .await
        .expect("register stream");
    assert_eq!(registered.status, 200, "{}", registered.body);
    let qid = parse(&registered.body)["query_id"]
        .as_str()
        .expect("query id")
        .to_string();

    let cycle = facade
        .api(
            ctx(),
            call(
                "POST",
                "/streams/v1/cycle",
                serde_json::json!({
                    "query_id":qid.clone(),
                    "partition_id":pid,
                    "consumer_group":"stream-group",
                    "state_ops":[{"type":"upsert","key":"count","value":{"n":1}}],
                    "push_items":[],
                    "ack":{"leaseId":lease,"status":"completed","count":3},
                    "release_lease":true
                }),
            ),
        )
        .await
        .expect("stream cycle");
    assert_eq!(cycle.status, 200, "{}", cycle.body);
    let cycle = parse(&cycle.body);
    assert_eq!(cycle["success"], true, "{cycle}");
    assert_eq!(cycle["ack_result"]["count"], 3, "{cycle}");
    assert_eq!(cycle["ack_result"]["lease_released"], true, "{cycle}");

    let empty = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "stream-source".into(),
                group: Some("stream-group".into()),
                batch: 3,
                auto_ack: false,
                wait: false,
                timeout_ms: 1_000,
                options: crate::rsm::facade::PopOptions {
                    subscription_mode: "all".into(),
                    ..Default::default()
                },
            },
        )
        .await
        .expect("post-cycle pop");
    assert!(
        empty.empty,
        "the Streams cycle committed the full leased batch"
    );

    let state = facade
        .api(
            ctx(),
            call(
                "POST",
                "/streams/v1/state/get",
                serde_json::json!({"query_id":qid,"partition_id":pid,"keys":["count"]}),
            ),
        )
        .await
        .expect("stream state");
    assert_eq!(state.status, 200, "{}", state.body);
    assert_eq!(parse(&state.body)["rows"][0]["value"]["n"], 1);

    let raft_status = facade
        .api(ctx(), call("GET", "/api/v1/raft/status", Value::Null))
        .await
        .expect("raft status");
    assert_eq!(raft_status.status, 200, "{}", raft_status.body);
    // `role` is the membership role, `state` the Raft state (WP-4.8).
    assert_eq!(parse(&raft_status.body)["role"], "voter");
    assert_eq!(parse(&raft_status.body)["state"], "leader");
    // The machine under the node, for the Overview's broker strip.
    let host = &parse(&raft_status.body)["host"];
    assert!(host["cpus"].as_u64().is_some_and(|n| n >= 1), "{host}");
    assert!(host["rssBytes"].as_u64().is_some_and(|n| n > 0), "{host}");
    assert!(
        host["memLimitBytes"].as_u64().is_some_and(|n| n > 0),
        "{host}"
    );
    // Tests run with the gate off; the directory is whichever facade of this
    // test binary opened first, which another test may already have removed.
    if let Some(pct) = host["disk"]["usedPct"].as_f64() {
        assert!((0.0..=100.0).contains(&pct), "{host}");
        assert_eq!(host["disk"]["gate"], false, "{host}");
        assert_eq!(host["disk"]["writesRefused"], false, "{host}");
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The two lean reads — the queue list with `?stats=lanes` and a queue's
/// per-partition `sizes` — answer the same numbers the full renders do, from an
/// index walk and one counter per partition instead of every partition's
/// cursors.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_lean_queue_reads_answer_what_the_full_ones_do() {
    let dir = scratch("lean-reads");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let items: Vec<Value> = (0..10)
        .map(|p| serde_json::json!({"queue":"wide","partition":p.to_string(),"payload":{"n":p}}))
        .chain(std::iter::once(
            serde_json::json!({"queue":"narrow","partition":"a","payload":{"x":"yyyyyyyy"}}),
        ))
        .collect();
    facade
        .push(
            ctx(),
            PushReq {
                raw: serde_json::to_vec(&serde_json::json!({ "items": items })).unwrap(),
            },
        )
        .await
        .expect("push");
    let get = |path: &str, query: Option<&str>| ApiReq {
        method: "GET".into(),
        path: path.into(),
        query: query.map(str::to_string),
        body: Vec::new(),
    };

    let full = facade
        .api(ctx(), get("/api/v1/resources/queues", None))
        .await
        .expect("full list");
    let lean = facade
        .api(ctx(), get("/api/v1/resources/queues", Some("stats=lanes")))
        .await
        .expect("lean list");
    assert_eq!(lean.status, 200, "{}", lean.body);
    let shape = |body: &str| {
        let mut v: Vec<(String, i64, String)> = parse(body)["queues"]
            .as_array()
            .unwrap()
            .iter()
            .map(|q| {
                (
                    q["name"].as_str().unwrap().to_string(),
                    q["partitions"].as_i64().unwrap(),
                    q["id"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        v.sort();
        v
    };
    assert_eq!(shape(&lean.body), shape(&full.body));
    assert_eq!(
        shape(&lean.body)
            .iter()
            .map(|(n, p, _)| (n.as_str(), *p))
            .collect::<Vec<_>>(),
        [("narrow", 1), ("wide", 10)]
    );
    let lean = parse(&lean.body);
    assert_eq!(lean["stats"], "lanes");
    assert!(
        lean.get("kvRows").is_none(),
        "the lean list scanned the KV rows"
    );
    assert!(lean["queues"][0].get("retainedBytes").is_none());

    let sizes = facade
        .api(ctx(), get("/api/v1/resources/queues/wide/sizes", None))
        .await
        .expect("sizes");
    assert_eq!(sizes.status, 200, "{}", sizes.body);
    let detail = facade
        .api(ctx(), get("/api/v1/resources/queues/wide", None))
        .await
        .expect("detail");
    let from_detail: std::collections::BTreeMap<String, i64> = parse(&detail.body)["partitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["name"].as_str().unwrap().to_string(),
                p["retainedBytes"].as_i64().unwrap(),
            )
        })
        .collect();
    let from_sizes: std::collections::BTreeMap<String, i64> = parse(&sizes.body)["partitions"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_i64().unwrap()))
        .collect();
    assert_eq!(from_sizes.len(), 10);
    assert_eq!(from_sizes, from_detail);

    let missing = facade
        .api(ctx(), get("/api/v1/resources/queues/nope/sizes", None))
        .await
        .expect("sizes of nothing");
    assert_eq!(missing.status, 404);

    // A single node is a cluster of one, heard from now, and says so.
    let members = facade
        .api(ctx(), get("/api/v1/raft/liveness", None))
        .await
        .expect("members");
    assert_eq!(members.status, 200, "{}", members.body);
    let members = parse(&members.body);
    assert_eq!(members["viewAgeMs"], 0, "{members}");
    assert_eq!(members["members"].as_array().unwrap().len(), 1, "{members}");
    assert_eq!(members["members"][0]["lastAckMs"], 0, "{members}");
    assert_eq!(members["members"][0]["local"], true, "{members}");
    assert_eq!(members["leaderId"], members["nodeId"], "{members}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `/resources/partitions` ranks the tenant's partitions by pending, counts
/// pending as the queue detail does, and carries a lag only while there is
/// something to consume.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_partition_read_ranks_by_pending_and_lags_only_the_unconsumed() {
    let dir = scratch("partitions-read");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    // wide/0 holds 1, wide/1 holds 2, wide/2 holds 3; narrow/a holds 1.
    let items: Vec<Value> = (0..3)
        .flat_map(|p| {
            (0..=p).map(move |n| {
                serde_json::json!({"queue":"wide","partition":p.to_string(),"payload":{"n":n}})
            })
        })
        .chain(std::iter::once(
            serde_json::json!({"queue":"narrow","partition":"a","payload":{}}),
        ))
        .collect();
    facade
        .push(
            ctx(),
            PushReq {
                raw: serde_json::to_vec(&serde_json::json!({ "items": items })).unwrap(),
            },
        )
        .await
        .expect("push");
    let get = |query: Option<&str>| ApiReq {
        method: "GET".into(),
        path: "/api/v1/resources/partitions".into(),
        query: query.map(str::to_string),
        body: Vec::new(),
    };
    let rows = |body: &str| -> Vec<(String, String, i64, Value)> {
        parse(body)["partitions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p["queue"].as_str().unwrap().to_string(),
                    p["partition"].as_str().unwrap().to_string(),
                    p["pending"].as_i64().unwrap(),
                    p["lagSeconds"].clone(),
                )
            })
            .collect()
    };

    let all = facade.api(ctx(), get(None)).await.expect("all partitions");
    assert_eq!(all.status, 200, "{}", all.body);
    let body = parse(&all.body);
    assert_eq!(body["walked"], 4, "{body}");
    assert_eq!(body["truncated"], false, "{body}");
    let all = rows(&all.body);
    assert_eq!(
        all.iter()
            .map(|(q, p, n, _)| (q.as_str(), p.as_str(), *n))
            .take(2)
            .collect::<Vec<_>>(),
        [("wide", "2", 3), ("wide", "1", 2)]
    );
    assert_eq!(all.len(), 4);
    assert!(
        all.iter().all(|r| r.3.as_i64().is_some_and(|s| s >= 0)),
        "every partition holds a message, so every one has a lag: {all:?}"
    );

    // The same pending the queue detail shows.
    let detail = facade
        .api(
            ctx(),
            ApiReq {
                method: "GET".into(),
                path: "/api/v1/resources/queues/wide".into(),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("detail");
    let from_detail: std::collections::BTreeMap<String, i64> = parse(&detail.body)["partitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["name"].as_str().unwrap().to_string(),
                p["messages"]["pending"].as_i64().unwrap(),
            )
        })
        .collect();
    let wide = facade
        .api(ctx(), get(Some("queue=wide&limit=2")))
        .await
        .expect("one queue");
    assert_eq!(wide.status, 200, "{}", wide.body);
    assert_eq!(parse(&wide.body)["walked"], 3);
    let wide = rows(&wide.body);
    assert_eq!(wide.len(), 2, "limit=2: {wide:?}");
    for (_, p, n, _) in &wide {
        assert_eq!(from_detail.get(p), Some(n), "partition {p}");
    }

    // Consumed: nothing pending, no lag.
    facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "narrow".into(),
                group: None,
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    let narrow = facade
        .api(ctx(), get(Some("queue=narrow")))
        .await
        .expect("narrow");
    assert_eq!(
        rows(&narrow.body),
        [("narrow".to_string(), "a".to_string(), 0, Value::Null)]
    );

    let missing = facade
        .api(ctx(), get(Some("queue=nope")))
        .await
        .expect("no such queue");
    assert_eq!(missing.status, 404);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn raft_push_stamps_authenticated_subject_and_round_trips_encrypted_payload() {
    let dir = scratch("encrypted-producer");
    let mut facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    facade.set_encryption_for_test(crate::encryption::Encryption::for_test([7; 32]));
    let configured = facade
        .api(
            ctx(),
            ApiReq {
                method: "POST".into(),
                path: "/api/v1/configure".into(),
                query: None,
                body: serde_json::to_vec(&serde_json::json!({
                    "queue":"secret",
                    "options":{"encryptionEnabled":true}
                }))
                .unwrap(),
            },
        )
        .await
        .expect("configure encrypted queue");
    assert_eq!(configured.status, 200, "{}", configured.body);

    facade
        .push(
            ctx().with_producer_sub(Some("alice-producer".into())),
            PushReq {
                raw: br#"{"items":[{"queue":"secret","payload":{"secret":42},"transactionId":"enc-1","producerSub":"attacker"}]}"#
                    .to_vec(),
            },
        )
        .await
        .expect("encrypted push");
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "secret".into(),
                group: None,
                batch: 1,
                auto_ack: true,
                wait: false,
                timeout_ms: 1_000,
                options: Default::default(),
            },
        )
        .await
        .expect("encrypted pop");
    let pop = parse(&popped.body);
    assert_eq!(pop["messages"][0]["data"]["secret"], 42, "{pop}");
    assert_eq!(
        pop["messages"][0]["producerSub"], "alice-producer",
        "body spoofing never wins: {pop}"
    );

    let pid = pop["partitionId"].as_str().expect("partition id");
    let detail = facade
        .api(
            ctx(),
            ApiReq {
                method: "GET".into(),
                path: format!("/api/v1/messages/{pid}/enc-1"),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("encrypted message detail");
    let detail = parse(&detail.body);
    assert_eq!(detail["data"]["secret"], 42, "{detail}");
    assert_eq!(detail["producerSub"], "alice-producer", "{detail}");
    assert_eq!(detail["isEncrypted"], true, "{detail}");

    let listed = facade
        .api(
            ctx(),
            ApiReq {
                method: "GET".into(),
                path: "/api/v1/messages".into(),
                query: Some("queue=secret&limit=1&offset=0".into()),
                body: Vec::new(),
            },
        )
        .await
        .expect("encrypted message list");
    assert_eq!(listed.status, 200);
    let listed = parse(&listed.body);
    assert_eq!(listed["messages"].as_array().map(Vec::len), Some(1));
    assert_eq!(listed["messages"][0]["data"]["secret"], 42, "{listed}");
    assert_eq!(listed["messages"][0]["producerSub"], "alice-producer");
    assert_eq!(listed["messages"][0]["isEncrypted"], true);
    assert_eq!(
        listed["pagination"],
        serde_json::json!({"limit": 1, "offset": 0})
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The message routes take the ids off the path as the wire carries them: a
/// transaction id like channel-go's `metric-sample|<uuid>` arrives encoded
/// (`%7C`), and one with a `/` or a `%` must still name its message.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_message_detail_decodes_the_ids_in_its_path() {
    let dir = scratch("msg-detail-encoded");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let txn = "metric-sample|a/b%c d";
    facade
        .push(
            ctx(),
            PushReq {
                raw: format!(
                    r#"{{"items":[{{"queue":"ids","payload":{{"n":1}},"transactionId":"{txn}"}}]}}"#
                )
                .into_bytes(),
            },
        )
        .await
        .expect("push");
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "ids".into(),
                group: None,
                batch: 1,
                auto_ack: false,
                wait: false,
                timeout_ms: 1_000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    let pid = parse(&popped.body)["partitionId"]
        .as_str()
        .expect("partition id")
        .to_string();
    let get = |path: String| {
        let facade = &facade;
        async move {
            facade
                .api(
                    ctx(),
                    ApiReq {
                        method: "GET".into(),
                        path,
                        query: None,
                        body: Vec::new(),
                    },
                )
                .await
                .expect("message detail")
        }
    };
    let enc = crate::handlers::raft::percent_encode;
    let found = get(format!("/api/v1/messages/{}/{}", enc(&pid), enc(txn))).await;
    assert_eq!(found.status, 200, "{}", found.body);
    assert_eq!(parse(&found.body)["data"]["n"], 1, "{}", found.body);
    let missing = get(format!(
        "/api/v1/messages/{pid}/{}",
        enc("metric-sample|nope")
    ))
    .await;
    assert_eq!(missing.status, 404, "{}", missing.body);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A bound of the message list that is no time is refused: ignored, the page was
/// the last hour's, whatever was asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_message_list_bound_that_is_no_time_is_refused() {
    let dir = scratch("list-bounds");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    for (query, want) in [
        ("from=yesterday", 400),
        ("to=1790238300000", 400),
        ("from=2026-09-24&to=2026-09-24T08:25", 200),
        ("from=&to=", 200),
    ] {
        let req = ApiReq {
            method: "GET".into(),
            path: "/api/v1/messages".into(),
            query: Some(query.into()),
            body: Vec::new(),
        };
        let out = facade.api(ctx(), req).await.expect("message list");
        assert_eq!(out.status, want, "{query}: {}", out.body);
    }
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// PERF-1 (O18): the queen_raft_* timing surface is reachable and non-zero after
// a real push/pop/ack cycle, and the Prometheus exporter renders the families.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn timing_histograms_are_reachable_and_nonzero() {
    use crate::rsm::planner::CommandKind;
    use crate::rsm::timing;

    let dir = scratch("timing");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    // -- push three messages (payload bytes → qlog write/fsync) ----------------
    let push = facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"t","payload":{"n":1},"transactionId":"a1"},
                    {"queue":"t","payload":{"n":2},"transactionId":"a2"},
                    {"queue":"t","payload":{"n":3},"transactionId":"a3"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    assert_eq!(parse(&push.body).as_array().map(|a| a.len()), Some(3));

    // -- pop them (pop payload read off the files) ----------------------------
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "t".into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    assert!(!popped.empty, "the pop claims the backlog");
    let pop = parse(&popped.body);
    let pid = pop["partitionId"].as_str().unwrap().to_string();
    let lease = pop["leaseId"].as_str().unwrap().to_string();

    // -- ack them (advances the cursor; exercises the ack planner) ------------
    let ack_body = format!(
        r#"{{"consumerGroup":"__QUEUE_MODE__","acknowledgments":[
            {{"transactionId":"a1","partitionId":"{pid}","status":"completed","leaseId":"{lease}"}},
            {{"transactionId":"a2","partitionId":"{pid}","status":"completed","leaseId":"{lease}"}},
            {{"transactionId":"a3","partitionId":"{pid}","status":"completed","leaseId":"{lease}"}}
        ]}}"#
    );
    facade
        .ack(
            ctx(),
            AckReq {
                queue: Some("t".into()),
                group: "__QUEUE_MODE__".into(),
                raw: ack_body.into_bytes(),
            },
        )
        .await
        .expect("ack");

    // Give the store-commit cadence (~4 ms) a moment so store_commit fires.
    tokio::time::sleep(Duration::from_millis(30)).await;

    let m = timing::metrics();
    // Every stage the cycle drives must have recorded at least once.
    let checks: [(&str, u64); 11] = [
        ("plan", m.plan.snapshot().count),
        ("drain_commands", m.drain_commands.snapshot().count),
        ("drain_messages", m.drain_messages.snapshot().count),
        (
            "arrival_to_proposed",
            m.arrival_to_proposed.snapshot().count,
        ),
        ("propose_roundtrip", m.propose_roundtrip.snapshot().count),
        (
            "proposed_to_committed",
            m.proposed_to_committed.snapshot().count,
        ),
        ("log_fsync", m.log_fsync.snapshot().count),
        ("group_entries", m.group_entries.snapshot().count),
        ("apply_entry", m.apply_entry.snapshot().count),
        (
            "apply_channel_depth",
            m.apply_channel_depth.snapshot().count,
        ),
        ("pop_read", m.pop_read.snapshot().count),
    ];
    for (name, count) in checks {
        assert!(count > 0, "histogram {name} was never recorded (count 0)");
    }
    // The push planner counter moved.
    assert!(
        m.kinds.planned(CommandKind::Push) > 0,
        "the push planner counter is zero",
    );

    // The exporter renders the families with precomputed quantiles.
    let mut body = String::new();
    timing::render_prometheus(&mut body);
    for needle in [
        "queen_raft_apply_entry_seconds",
        "queen_raft_plan_seconds",
        "queen_raft_pop_read_seconds",
        "queen_raft_planner_commands_total{kind=\"push\"}",
        "queen_raft_apply_stats{field=\"entries\"}",
        "quantile=\"0.99\"",
    ] {
        assert!(body.contains(needle), "exporter missing {needle}\n{body}");
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// PERF-1 overhead microbench (#[ignore]; run explicitly). Mirrors the FULL
// per-cycle + per-entry instrumentation the leader pipeline does for one entry
// (the A20k shape: ~10 messages/entry, taken as 10 one-message commands and 10
// segment appends), in a tight loop, so the added cost can be priced with
// QUEEN_RAFT_METRICS on vs off — the "A20k with and without" delta, isolated
// from the fsync/network the real smoke is bound by. Run:
//   cargo test -p queen-engine --release --lib \
//     rsm::tests::facade::perf1_instrumentation_overhead -- --ignored --nocapture
// ONCE with QUEEN_RAFT_METRICS unset (on) and ONCE =0 (off); the lever's cost is
// the ON-minus-OFF delta in per_entry_ns.
//
// The refutation of the first version: it fed every `record_dur` a CONSTANT
// `Duration` and took no clock inside the measured loop, so it priced the
// histogram writes but NOT the ~dozens of `Instant::now()`/`elapsed()` per entry
// the real path takes to PRODUCE those durations — and, with the fix, those
// clock reads are exactly what the knob now ablates. So every stamp here goes
// through `timing::stamp()` (a real clock read when on, `None` when off) and its
// `elapsed()`, at the same call COUNT per entry as production: one per command
// at facade INGRESS (the `Submission::new` arrival stamp — the second refutation
// caught this one missing: it is per-command, not per-entry, and on the off path
// production used to pay it too, so both axes were wrong) and one per planned
// command (O18), one per segment append, plus plan / arrival→proposed / apply
// (×2 via the injected clock) / log-fsync / proposed→committed / propose-
// roundtrip. The recorded VALUES are meaningless (near-zero elapseds); only the
// CPU of the stamp+record calls is under test, which is the whole point.
#[test]
#[ignore]
fn perf1_instrumentation_overhead() {
    use crate::rsm::planner::CommandKind;
    use crate::rsm::timing;
    use std::time::Instant;

    let m = timing::metrics();
    const CMDS_PER_ENTRY: u64 = 10; // 1-message pushes, the A20k shape
    const MSGS_PER_ENTRY: u64 = 10; // one segment append per message
    const ITERS: u64 = 2_000_000; // "entries"

    // Warm the LazyLock and buckets before timing.
    for _ in 0..1000 {
        if let Some(s) = timing::stamp() {
            m.plan.record_dur(s.elapsed());
        }
    }

    let t0 = Instant::now();
    for i in 0..ITERS {
        // per command at facade ingress: the arrival stamp `Submission::new`
        // takes and stores in `received_at` (PERF-1 refutation). It is the
        // highest-frequency timing read — ONE per command, not per entry — and,
        // now gated through `timing::stamp()`, it is what the knob ablates on the
        // hot ingress path. Its `elapsed()` is charged later at propose
        // (arrival→proposed). `black_box` keeps the read from being elided.
        for _ in 0..CMDS_PER_ENTRY {
            std::hint::black_box(timing::stamp());
        }
        // per command: the O18 per-kind planning stamp + counter.
        for _ in 0..CMDS_PER_ENTRY {
            if let Some(s) = timing::stamp() {
                m.kinds.record(CommandKind::Push, s.elapsed(), false);
            }
        }
        // per cycle: drain sizes (no clock), plan duration, arrival→proposed
        // (one clock read at propose, one sample per proposed command).
        m.drain_commands.record(CMDS_PER_ENTRY);
        m.drain_messages.record(CMDS_PER_ENTRY);
        if let Some(s) = timing::stamp() {
            m.plan.record_dur(s.elapsed());
        }
        if let Some(now) = timing::stamp() {
            for _ in 0..CMDS_PER_ENTRY {
                m.arrival_to_proposed.record_dur(now.elapsed());
            }
        }
        // per entry: the writer group, the apply.
        timing::apply_channel_send();
        timing::apply_channel_recv();
        // apply reads the injected clock twice (t0, then total) — modelled here
        // with two `stamp`s so the ablation prices both.
        if let (Some(t0e), Some(_probe)) = (timing::stamp(), timing::stamp()) {
            m.apply_entry.record_dur(t0e.elapsed());
        }
        if let Some(s) = timing::stamp() {
            m.log_fsync.record_dur(s.elapsed());
        }
        m.group_entries.record(1);
        m.group_bytes.record(4096 * MSGS_PER_ENTRY);
        if let Some(s) = timing::stamp() {
            m.proposed_to_committed.record_dur(s.elapsed());
        }
        if let Some(s) = timing::stamp() {
            m.propose_roundtrip.record_dur(s.elapsed());
        }
        std::hint::black_box(i);
    }
    let el = t0.elapsed();
    let per_entry_ns = el.as_nanos() as f64 / ITERS as f64;
    // At A20k (~10 messages/entry) the leader plans ~2000 entries/s.
    let cpu_per_s_at_a20k_us = per_entry_ns * 2000.0 / 1000.0;
    println!(
        "PERF1_OVERHEAD metrics_enabled={} iters={ITERS} elapsed={:?} per_entry_ns={:.1} \
         cmds/entry={CMDS_PER_ENTRY} msgs/entry={MSGS_PER_ENTRY} \
         => instrumentation_cpu_at_A20k={:.1}us/s ({:.4}% of one core). \
         Cost of the lever = this ns/entry with QUEEN_RAFT_METRICS on MINUS off.",
        timing::enabled(),
        el,
        per_entry_ns,
        cpu_per_s_at_a20k_us,
        cpu_per_s_at_a20k_us / 1_000_000.0 * 100.0,
    );
}

async fn pop_q(facade: &RaftFacade, q: &str) -> Value {
    let p = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: q.into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    if p.empty {
        serde_json::json!({"messages": []})
    } else {
        parse(&p.body)
    }
}

async fn txn(facade: &RaftFacade, body: Value) -> Value {
    let out = facade
        .transaction(
            ctx(),
            crate::rsm::facade::TxnReq {
                raw: body.to_string().into_bytes(),
            },
        )
        .await
        .expect("transaction");
    parse(&out.body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_transaction_acks_the_input_and_pushes_the_output_all_or_nothing() {
    // Phase B: consume-transform-produce in ONE bundle — one command, one entry.
    let dir = scratch("txn");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"inq","payload":{"n":1},"transactionId":"t1"},
                    {"queue":"inq","payload":{"n":2},"transactionId":"t2"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let pop = pop_q(&facade, "inq").await;
    assert_eq!(
        pop["messages"].as_array().map(|m| m.len()),
        Some(2),
        "{pop}"
    );
    let pid = pop["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease = pop["leaseId"].as_str().expect("leaseId").to_string();

    // ---- commit: ack both inputs, push one output -------------------------------
    let ok = txn(
        &facade,
        serde_json::json!({
            "operations": [
                {"type": "ack", "transactionId": "t1", "partitionId": pid, "leaseId": lease},
                {"type": "ack", "transactionId": "t2", "partitionId": pid, "leaseId": lease},
                {"type": "push", "items": [{"queue": "outq", "payload": {"sum": 3}, "transactionId": "o1"}]}
            ]
        }),
    )
    .await;
    assert_eq!(ok["success"], true, "{ok}");
    let res = ok["results"].as_array().expect("results");
    assert_eq!(res.len(), 3, "{ok}");
    assert_eq!(res[0]["type"], "ack");
    assert_eq!(res[2]["type"], "push");
    assert_eq!(res[2]["success"], true, "{ok}");
    let out = pop_q(&facade, "outq").await;
    let outm = out["messages"].as_array().expect("messages");
    assert_eq!(outm.len(), 1, "the output is poppable: {out}");
    assert_eq!(outm[0]["data"]["sum"], 3);
    assert_eq!(
        pop_q(&facade, "inq").await["messages"]
            .as_array()
            .map(|m| m.len()),
        Some(0),
        "the inputs were consumed by the same bundle"
    );

    // ---- rollback on a DUPLICATE push: the bundle's ack must NOT apply ---------
    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[{"queue":"inq","payload":{"n":3},"transactionId":"t3"}]}"#
                    .to_vec(),
            },
        )
        .await
        .expect("push t3");
    let pop3 = pop_q(&facade, "inq").await;
    let pid3 = pop3["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease3 = pop3["leaseId"].as_str().expect("leaseId").to_string();
    let dup = txn(
        &facade,
        serde_json::json!({
            "operations": [
                {"type": "ack", "transactionId": "t3", "partitionId": pid3, "leaseId": lease3},
                {"type": "push", "items": [{"queue": "outq", "payload": {"again": true}, "transactionId": "o1"}]}
            ]
        }),
    )
    .await;
    assert_eq!(
        dup["success"], false,
        "a duplicate push rolls the bundle back: {dup}"
    );
    assert_eq!(dup["reason"], "duplicate", "{dup}");
    // The ack of t3 did not happen: the same ack in a clean bundle still succeeds.
    let retry = txn(
        &facade,
        serde_json::json!({
            "operations": [
                {"type": "ack", "transactionId": "t3", "partitionId": pid3, "leaseId": lease3}
            ]
        }),
    )
    .await;
    assert_eq!(
        retry["success"], true,
        "the rolled-back ack is still owed: {retry}"
    );

    // ---- rollback on a REJECTED ack: the bundle's push must NOT appear ---------
    let bad = txn(
        &facade,
        serde_json::json!({
            "operations": [
                {"type": "push", "items": [{"queue": "outq", "payload": {"ghost": true}, "transactionId": "o2"}]},
                {"type": "ack", "transactionId": "t1", "partitionId": pid, "leaseId": "not-my-lease"}
            ]
        }),
    )
    .await;
    assert_eq!(
        bad["success"], false,
        "a rejected ack rolls the bundle back: {bad}"
    );
    assert_eq!(
        pop_q(&facade, "outq").await["messages"]
            .as_array()
            .map(|m| m.len()),
        Some(0),
        "the rolled-back push never reached the output queue"
    );
    facade.shutdown().await;
}

/// A transaction's reply lost after it committed (the leader restarted,
/// changed, or the forward stream broke): the retry — the same request id —
/// is answered from the record the committed entry left (I6). The engine that
/// served the first attempt is gone, and preparing the retry again would find
/// its ack applied (the lease released) and roll it back: a transaction that
/// committed, reported rolled back (Jepsen W5: a phantom output).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_retried_transaction_that_committed_is_answered_from_its_record() {
    let dir = scratch("txn-retry");
    let body;
    let rid;
    {
        let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
        facade
            .push(
                ctx(),
                PushReq {
                    raw: br#"{"items":[{"queue":"inq","payload":{"n":1},"transactionId":"t1"}]}"#
                        .to_vec(),
                },
            )
            .await
            .expect("push");
        let pop = pop_q(&facade, "inq").await;
        let pid = pop["partitionId"]
            .as_str()
            .expect("partitionId")
            .to_string();
        let lease = pop["leaseId"].as_str().expect("leaseId").to_string();
        body = serde_json::json!({
            "operations": [
                {"type": "ack", "transactionId": "t1", "partitionId": pid, "leaseId": lease},
                {"type": "push", "items": [{"queue": "outq", "payload": {"n": 1}, "transactionId": "o-first"}]}
            ]
        });
        let c = ctx();
        rid = c.request_id;
        let out = facade
            .transaction(
                c,
                crate::rsm::facade::TxnReq {
                    raw: body.to_string().into_bytes(),
                },
            )
            .await
            .expect("transaction");
        assert_eq!(parse(&out.body)["success"], true, "{}", out.body);
        facade.shutdown().await;
    }
    // A new engine (the restart): the retry of the same command.
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("reopen facade");
    let mut c = ctx();
    c.request_id = rid;
    let out = facade
        .transaction(
            c,
            crate::rsm::facade::TxnReq {
                raw: body.to_string().into_bytes(),
            },
        )
        .await
        .expect("retried transaction");
    let v = parse(&out.body);
    assert_eq!(
        v["success"], true,
        "the committed bundle, not a rollback: {v}"
    );
    let outm = pop_q(&facade, "outq").await;
    assert_eq!(
        outm["messages"].as_array().map(|m| m.len()),
        Some(1),
        "the output was pushed once: {outm}"
    );
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_transaction_carries_a_kv_rider_all_or_nothing() {
    // Phase B4: the `kv` rider rides the SAME entry as the bundle's messages.
    let dir = scratch("txn-kv");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    // ---- commit: a push and a KV put in one bundle ------------------------------
    let ok = txn(
        &facade,
        serde_json::json!({
            "operations": [{"type": "push", "items": [{"queue": "kvq", "payload": {"a": 1}, "transactionId": "k1"}]}],
            "kv": [{"op": "put", "ns": "st", "key": "cursor", "value": {"at": 1}, "ttlSeconds": 600}]
        }),
    )
    .await;
    assert_eq!(ok["success"], true, "{ok}");
    let res = ok["results"].as_array().expect("results");
    assert_eq!(res.len(), 2, "{ok}");
    assert_eq!(res[0]["type"], "push");
    assert_eq!(res[1]["type"], "kv", "{ok}");
    assert_eq!(
        res[1]["index"], 1,
        "riders take the flat ordinals after the operations"
    );
    assert_eq!(res[1]["opIndex"], 0);
    let got = txn(
        &facade,
        serde_json::json!({"kv": [{"op": "get", "ns": "st", "key": "cursor"}]}),
    )
    .await;
    assert_eq!(got["success"], true, "{got}");
    assert_eq!(got["results"][0]["found"], true, "{got}");
    assert_eq!(
        got["results"][0]["value"],
        serde_json::json!({"at": 1}),
        "{got}"
    );

    // ---- rollback: a REQUIRED CAS that loses aborts the whole bundle ------------
    let lost = txn(
        &facade,
        serde_json::json!({
            "operations": [{"type": "push", "items": [{"queue": "kvq2", "payload": {"b": 1}, "transactionId": "k2"}]}],
            "kv": [{"op": "put", "ns": "st", "key": "cursor", "value": {"at": 2}, "ttlSeconds": 600,
                    "expect": 999999, "required": true}]
        }),
    )
    .await;
    assert_eq!(lost["success"], false, "{lost}");
    assert_eq!(lost["reason"], "kv_precondition", "{lost}");
    assert_eq!(
        lost["failedIndex"], 1,
        "the failed op in the FLAT space: {lost}"
    );
    assert_eq!(
        pop_q(&facade, "kvq2").await["messages"]
            .as_array()
            .map(|m| m.len()),
        Some(0),
        "the rolled-back bundle's push never landed"
    );
    let still = txn(
        &facade,
        serde_json::json!({"kv": [{"op": "get", "ns": "st", "key": "cursor"}]}),
    )
    .await;
    assert_eq!(
        still["results"][0]["value"],
        serde_json::json!({"at": 1}),
        "{still}"
    );
    facade.shutdown().await;
}

/// A step guarded by a lock: the bundle's push and its state write commit
/// only while the lock's row is still at the version the holder was handed.
/// The guard is a `check` — it does not write the row, so the holder's token
/// stays the one acquire gave it — and a holder that was replaced commits
/// nothing: no message, no state.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_transaction_commits_only_while_its_check_holds() {
    let dir = scratch("txn-check");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    // A node alone raises the cluster version to its own on its first tick.
    let end = std::time::Instant::now() + Duration::from_secs(10);
    while !facade.cluster_allows(crate::rsm::effect::VERSION_5) {
        assert!(
            std::time::Instant::now() < end,
            "the cluster version never reached 5"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let taken = txn(
        &facade,
        serde_json::json!({"kv": [{"op": "putIfAbsent", "ns": "locks", "key": "job",
                                   "value": {"owner": "a"}, "ttlSeconds": 600}]}),
    )
    .await;
    assert_eq!(taken["results"][0]["applied"], true, "{taken}");
    let token = taken["results"][0]["version"].as_u64().expect("a version");
    let step = |token: u64, n: u64, id: &str| {
        serde_json::json!({
            "operations": [{"type": "push", "items": [
                {"queue": "guarded", "payload": {"n": n}, "transactionId": id}]}],
            "kv": [
                {"op": "check", "ns": "locks", "key": "job", "expect": token, "required": true},
                {"op": "put", "ns": "work", "key": "state", "value": {"n": n}, "forever": true}
            ]
        })
    };

    let ok = txn(&facade, step(token, 1, "g1")).await;
    assert_eq!(ok["success"], true, "{ok}");
    let res = ok["results"].as_array().expect("results");
    assert_eq!(res.len(), 3, "{ok}");
    assert_eq!(res[1]["type"], "kv");
    assert_eq!(res[1]["op"], "check");
    assert_eq!(res[1]["applied"], true, "{ok}");
    assert_eq!(res[1]["version"].as_u64(), Some(token));
    assert!(
        res[1].get("value").is_none(),
        "a held check hands back no value: {ok}"
    );
    assert_eq!(res[2]["applied"], true, "{ok}");

    // The lock changes hands: the row is rewritten, so its version moves.
    let other = txn(
        &facade,
        serde_json::json!({"kv": [{"op": "put", "ns": "locks", "key": "job",
                                   "value": {"owner": "b"}, "ttlSeconds": 600, "expect": token}]}),
    )
    .await;
    let token_b = other["results"][0]["version"].as_u64().expect("a version");
    assert!(token_b > token, "a later write on the key: {other}");

    let stale = txn(&facade, step(token, 2, "g2")).await;
    assert_eq!(stale["success"], false, "{stale}");
    assert_eq!(stale["reason"], "kv_precondition", "{stale}");
    assert_eq!(
        stale["failedIndex"], 1,
        "the check, in the flat space: {stale}"
    );
    assert_eq!(stale["kvReason"], "version", "{stale}");
    assert_eq!(stale["version"].as_u64(), Some(token_b), "{stale}");
    assert_eq!(stale["value"], serde_json::json!({"owner": "b"}), "{stale}");

    let msgs = pop_q(&facade, "guarded").await;
    assert_eq!(
        msgs["messages"].as_array().map(|m| m.len()),
        Some(1),
        "only the real holder's message: {msgs}"
    );
    let state = txn(
        &facade,
        serde_json::json!({"kv": [{"op": "get", "ns": "work", "key": "state"}]}),
    )
    .await;
    assert_eq!(
        state["results"][0]["value"],
        serde_json::json!({"n": 1}),
        "{state}"
    );
    // The new holder's step commits with its own token.
    let ok_b = txn(&facade, step(token_b, 3, "g3")).await;
    assert_eq!(ok_b["success"], true, "{ok_b}");
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_transaction_schedules_a_timer_that_fires_only_if_it_commits() {
    // Phase B4: the `timers` rider rides the transaction's one entry.
    let dir = scratch("txn-timer");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    // ---- commit: a push and a timer schedule in one bundle ----------------------
    let ok = txn(
        &facade,
        serde_json::json!({
            "operations": [{"type": "push", "items": [{"queue": "tq-in", "payload": {"a": 1}, "transactionId": "x1"}]}],
            "timers": [{"op": "schedule", "queue": "tq", "timerKey": "t1", "delayMs": 50,
                        "txn": "tt1", "payload": "eyJ0IjoxfQ=="}]
        }),
    )
    .await;
    assert_eq!(ok["success"], true, "{ok}");
    assert_eq!(ok["results"][1]["type"], "timer", "{ok}");
    assert_eq!(ok["results"][1]["index"], 1, "{ok}");
    let mut fired = serde_json::json!({"messages": []});
    for _ in 0..150 {
        fired = pop_q(&facade, "tq").await;
        if fired["messages"].as_array().is_some_and(|m| !m.is_empty()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        fired["messages"].as_array().map(|m| m.len()),
        Some(1),
        "the committed timer fired: {fired}"
    );
    assert_eq!(fired["messages"][0]["data"]["t"], 1, "{fired}");

    // ---- rollback: a timer in a bundle whose ack is rejected never fires --------
    let bad = txn(
        &facade,
        serde_json::json!({
            "operations": [{"type": "ack", "transactionId": "nope", "partitionId": "1", "leaseId": "x"}],
            "timers": [{"op": "schedule", "queue": "tq2", "timerKey": "t2", "delayMs": 10,
                        "txn": "tt2", "payload": "eyJ0IjoxfQ=="}]
        }),
    )
    .await;
    assert_eq!(bad["success"], false, "{bad}");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        pop_q(&facade, "tq2").await["messages"]
            .as_array()
            .map(|m| m.len()),
        Some(0),
        "the rolled-back timer never fires"
    );
    facade.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_autopilot_pop_fills_its_batch_from_several_sparse_partitions() {
    let dir = scratch("autopilot");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    // Eight sparse partitions, three messages each.
    for p in 0..8 {
        let items: Vec<String> = (0..3)
            .map(|i| {
                format!(
                    r#"{{"queue":"ap","partition":"p{p}","payload":{{"n":{i}}},"transactionId":"ap-{p}-{i}"}}"#
                )
            })
            .collect();
        facade
            .push(
                ctx(),
                PushReq {
                    raw: format!(r#"{{"items":[{}]}}"#, items.join(",")).into_bytes(),
                },
            )
            .await
            .expect("push");
    }
    let pop = |auto: bool| {
        let facade = &facade;
        async move {
            let out = facade
                .pop_wildcard(
                    ctx(),
                    PopReq {
                        queue: "ap".into(),
                        group: Some("apg".into()),
                        batch: 200,
                        auto_ack: false,
                        wait: false,
                        timeout_ms: 2_000,
                        options: crate::rsm::facade::PopOptions {
                            subscription_mode: "all".into(),
                            max_parts: 1,
                            auto_parts: auto,
                            auto_batch: auto,
                            ..Default::default()
                        },
                    },
                )
                .await
                .expect("pop");
            parse(&out.body)
        }
    };

    // A pop that did not opt in: one partition, no echo.
    let manual = pop(false).await;
    assert_eq!(manual["messages"].as_array().map(Vec::len), Some(3));
    assert!(
        manual.get("autopilot").is_none(),
        "no echo without the opt-in"
    );

    // Opted in: seven partitions are ready and one pop is live, so the width
    // covers all of them and one pop collects 7 x 3 messages. A cold lane's
    // batch is the minimum, 100.
    let auto = pop(true).await;
    assert_eq!(auto["autopilot"]["partitions"], 7, "{auto}");
    assert_eq!(auto["autopilot"]["batch"], 100, "{auto}");
    let msgs = auto["messages"].as_array().expect("messages");
    assert_eq!(msgs.len(), 21, "{auto}");
    let lease = auto["leaseId"].as_str().expect("lease").to_string();

    // Its ack is a drain sample for the lane's next batch.
    let acks: Vec<String> = msgs
        .iter()
        .map(|m| {
            format!(
                r#"{{"transactionId":"{}","partitionId":"{}","status":"completed","leaseId":"{lease}"}}"#,
                m["transactionId"].as_str().expect("txn"),
                m["partitionId"].as_str().expect("pid"),
            )
        })
        .collect();
    let acked = facade
        .ack(
            ctx(),
            AckReq {
                queue: Some("ap".into()),
                group: "apg".into(),
                raw: format!(r#"{{"acknowledgments":[{}]}}"#, acks.join(",")).into_bytes(),
            },
        )
        .await
        .expect("ack");
    let res = parse(&acked.body);
    assert!(
        res.as_array()
            .is_some_and(|a| a.iter().all(|r| r["success"] == true)),
        "{res}"
    );
    // Nothing is ready now: the width falls back to one, the batch keeps a
    // sample (at least the minimum).
    let after = pop(true).await;
    assert_eq!(
        after["messages"].as_array().map(Vec::len),
        Some(0),
        "{after}"
    );
    assert!(
        after["autopilot"]["batch"].as_u64().unwrap_or(0) >= 100,
        "{after}"
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// PLAN_CONFLATION §3.1/§3.3 on the raft engine: every answer to a group whose
/// effective policy conflates says so (`"conflation":true`), empty ones included,
/// and a request that named another value is told the stored one won
/// (`"conflationConflict":true`). The SDKs stop a consumer that asked for
/// conflation and got an answer without the key (client-go `checkConflationEcho`).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_conflating_group_echoes_its_policy_on_every_answer() {
    let dir = scratch("conflation-echo");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"cfl","partition":"p1","payload":{"n":1},"transactionId":"c1"},
                    {"queue":"cfl","partition":"p1","payload":{"n":2},"transactionId":"c2"},
                    {"queue":"cfl","partition":"p1","payload":{"n":3},"transactionId":"c3"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let pop = |group: Option<&str>, requested: Option<bool>| {
        let facade = &facade;
        let group = group.map(str::to_string);
        async move {
            facade
                .pop_wildcard(
                    ctx(),
                    PopReq {
                        queue: "cfl".into(),
                        options: conflate_like_the_receiver(&group, requested),
                        group,
                        batch: 10,
                        auto_ack: false,
                        wait: false,
                        timeout_ms: 1_000,
                    },
                )
                .await
                .expect("pop")
        }
    };

    // The registrar: a conflating pop of a new group gets the newest frame only.
    let first = pop(Some("g-cfl"), Some(true)).await;
    let body = parse(&first.body);
    let msgs = body["messages"].as_array().expect("messages");
    assert_eq!(msgs.len(), 1, "last value only: {body}");
    assert_eq!(msgs[0]["data"]["n"], 3, "{body}");
    assert_eq!(body["conflation"], true, "{body}");
    assert!(body.get("conflationConflict").is_none(), "{body}");
    assert!(first.conflation && !first.conflation_conflict);

    // Empty (the partition is leased): the STORED policy still answers, so the
    // receiver sends a 200 with this body, not a bodiless 204.
    let empty = pop(Some("g-cfl"), Some(true)).await;
    assert!(empty.empty, "{}", empty.body);
    assert_eq!(parse(&empty.body)["conflation"], true, "{}", empty.body);
    assert!(empty.conflation && !empty.conflation_conflict);

    // A request that names the other value: the stored policy wins, and says so.
    let disagree = pop(Some("g-cfl"), Some(false)).await;
    let body = parse(&disagree.body);
    assert_eq!(body["conflation"], true, "{body}");
    assert_eq!(body["conflationConflict"], true, "{body}");
    assert!(disagree.conflation && disagree.conflation_conflict);

    // A request that names nothing is told the policy, and is not a conflict.
    let silent = pop(Some("g-cfl"), None).await;
    let body = parse(&silent.body);
    assert_eq!(body["conflation"], true, "{body}");
    assert!(body.get("conflationConflict").is_none(), "{body}");

    // A plain group: neither key, full or empty (the receiver's 204 stays).
    let plain = pop(Some("g-plain"), None).await;
    let body = parse(&plain.body);
    assert_eq!(body["messages"].as_array().map(Vec::len), Some(3), "{body}");
    assert!(body.get("conflation").is_none(), "{body}");
    assert!(!plain.conflation && !plain.conflation_conflict);
    let plain_empty = pop(Some("g-plain"), Some(false)).await;
    assert!(plain_empty.empty && !plain_empty.conflation && !plain_empty.conflation_conflict);
    assert!(
        !plain_empty.body.contains("conflation"),
        "{}",
        plain_empty.body
    );

    // Queue mode has no group to hang a policy on: never a key, never a conflict.
    let queue_mode = pop(None, Some(false)).await;
    assert!(!queue_mode.conflation && !queue_mode.conflation_conflict);
    assert!(
        !queue_mode.body.contains("conflation"),
        "{}",
        queue_mode.body
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The receiver's `PopOptions` for a wildcard pop (data.rs `handle_pop`): the
/// conflating width is the batch, the requested value rides along verbatim.
fn conflate_like_the_receiver(
    group: &Option<String>,
    requested: Option<bool>,
) -> crate::rsm::facade::PopOptions {
    let conflate = requested == Some(true) && group.is_some();
    crate::rsm::facade::PopOptions {
        subscription_mode: "all".into(),
        max_parts: if conflate { 10 } else { 1 },
        conflate,
        conflate_requested: requested,
        ..Default::default()
    }
}

/// The per-queue counters behind queue-ops, for one queue of the default
/// tenant: (pushed, acked, failed acks).
fn counted(q: &str) -> (u64, u64, u64) {
    let snap = crate::metrics::global()
        .expect("process metrics")
        .per_queue
        .snapshot();
    let c = snap
        .get(&crate::handlers::tenant_queue_key(
            crate::config::DEFAULT_TENANT,
            q,
        ))
        .copied()
        .unwrap_or_default();
    (c.push_messages, c.ack_success, c.ack_failed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_transaction_and_a_stream_cycle_count_what_they_store_and_settle() {
    // The dashboard's push − ack only balances when every way a message enters
    // or leaves a queue is counted on it: stage showed pops never acked on a
    // stream's source and acks never pushed on a transaction's target.
    if crate::metrics::global().is_none() {
        crate::metrics::install_global(std::sync::Arc::new(crate::metrics::Metrics::new()));
    }
    let dir = scratch("counted");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let call = |method: &str, path: &str, body: Value| ApiReq {
        method: method.to_string(),
        path: path.to_string(),
        query: None,
        body: serde_json::to_vec(&body).unwrap(),
    };
    let push = |raw: &'static [u8]| facade.push(ctx(), PushReq { raw: raw.to_vec() });

    // A push stores three; a retry of one of them stores nothing.
    push(
        br#"{"items":[
            {"queue":"counted-in","payload":{"n":1},"transactionId":"ci1"},
            {"queue":"counted-in","payload":{"n":2},"transactionId":"ci2"},
            {"queue":"counted-in","payload":{"n":3},"transactionId":"ci3"}
        ]}"#,
    )
    .await
    .expect("push");
    let again =
        push(br#"{"items":[{"queue":"counted-in","payload":{"n":1},"transactionId":"ci1"}]}"#)
            .await
            .expect("push again");
    assert_eq!(
        parse(&again.body)[0]["status"],
        "duplicate",
        "{}",
        again.body
    );
    assert_eq!(
        counted("counted-in").0,
        3,
        "a duplicate adds no message to the queue"
    );

    // One transaction acks the three and forwards two.
    let pop = pop_q(&facade, "counted-in").await;
    let pid = pop["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease = pop["leaseId"].as_str().expect("leaseId").to_string();
    let done = txn(
        &facade,
        serde_json::json!({"operations": [
            {"type": "ack", "transactionId": "ci1", "partitionId": pid, "leaseId": lease},
            {"type": "ack", "transactionId": "ci2", "partitionId": pid, "leaseId": lease},
            {"type": "ack", "transactionId": "ci3", "partitionId": pid, "leaseId": lease},
            {"type": "push", "items": [
                {"queue": "counted-mid", "payload": {"m": 1}, "transactionId": "cm1"},
                {"queue": "counted-mid", "payload": {"m": 2}, "transactionId": "cm2"}
            ]}
        ]}),
    )
    .await;
    assert_eq!(done["success"], true, "{done}");
    assert_eq!(counted("counted-in"), (3, 3, 0), "the transaction's acks");
    assert_eq!(counted("counted-mid").0, 2, "the transaction's pushes");

    // A stream cycle settles those two and emits one.
    let registered = facade
        .api(
            ctx(),
            call(
                "POST",
                "/streams/v1/queries",
                serde_json::json!({
                    "name": "counted-stream",
                    "source_queue": "counted-mid",
                    "sink_queue": "counted-out",
                    "config_hash": "counted-1"
                }),
            ),
        )
        .await
        .expect("register stream");
    assert_eq!(registered.status, 200, "{}", registered.body);
    let qid = parse(&registered.body)["query_id"]
        .as_str()
        .expect("query id")
        .to_string();
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "counted-mid".into(),
                group: Some("counted-group".into()),
                batch: 2,
                auto_ack: false,
                wait: false,
                timeout_ms: 1_000,
                options: crate::rsm::facade::PopOptions {
                    subscription_mode: "all".into(),
                    ..Default::default()
                },
            },
        )
        .await
        .expect("stream pop");
    let pop = parse(&popped.body);
    assert_eq!(pop["messages"].as_array().map(Vec::len), Some(2), "{pop}");
    let cycle = facade
        .api(
            ctx(),
            call(
                "POST",
                "/streams/v1/cycle",
                serde_json::json!({
                    "query_id": qid,
                    "partition_id": pop["partitionId"],
                    "consumer_group": "counted-group",
                    "state_ops": [],
                    "push_items": [{"queue": "counted-out", "payload": {"sum": 3}}],
                    "ack": {"leaseId": pop["leaseId"], "status": "completed", "count": 2},
                    "release_lease": true
                }),
            ),
        )
        .await
        .expect("stream cycle");
    assert_eq!(parse(&cycle.body)["success"], true, "{}", cycle.body);
    assert_eq!(counted("counted-mid"), (2, 2, 0), "the cycle's acks");
    assert_eq!(counted("counted-out").0, 1, "the cycle's sink push");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The group list and the lagging list walk a queue's partitions a page at a
/// time (`LAG_PAGE`, 4 in tests) and hold no list of them all: over several
/// pages, and on a page's edge, every partition is still counted once, and a
/// short lagging list is the start of the long one.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_group_lists_count_every_partition_of_every_page() {
    let dir = scratch("grouppages");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    // A queue whose last page is full, and one whose last page is not.
    for (queue, parts) in [("pages-8", 8u64), ("pages-11", 11)] {
        for round in 0..2 {
            for p in 0..parts {
                let item = serde_json::json!({"items":[{
                    "queue": queue, "partition": format!("p{p}"),
                    "payload": round, "transactionId": format!("{p}-{round}"),
                }]});
                let raw = item.to_string().into_bytes();
                facade.push(ctx(), PushReq { raw }).await.expect("push");
                // One stamp a partition: the lagging list has an order.
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            if round == 1 {
                continue;
            }
            // The group reads every partition once, then falls behind on each.
            let mut got = 0;
            for _ in 0..200 {
                let popped = facade
                    .pop_wildcard(
                        ctx(),
                        PopReq {
                            queue: queue.into(),
                            group: Some("g".into()),
                            batch: 10,
                            auto_ack: true,
                            wait: false,
                            timeout_ms: 1_000,
                            options: crate::rsm::facade::PopOptions {
                                subscription_mode: "all".into(),
                                ..Default::default()
                            },
                        },
                    )
                    .await
                    .expect("pop");
                got += parse(&popped.body)["messages"]
                    .as_array()
                    .map_or(0, Vec::len) as u64;
                if got == parts {
                    break;
                }
            }
            assert_eq!(got, parts, "{queue}: every first message read");
        }
    }
    let get = |path: &'static str, query: Option<String>| {
        facade.api(
            ctx(),
            ApiReq {
                method: "GET".into(),
                path: path.into(),
                query,
                body: Vec::new(),
            },
        )
    };
    let list = parse(
        &get("/api/v1/consumer-groups", None)
            .await
            .expect("groups")
            .body,
    );
    for (queue, parts) in [("pages-8", 8u64), ("pages-11", 11)] {
        let row = list
            .as_array()
            .and_then(|a| {
                a.iter()
                    .find(|r| r["queueName"] == queue && r["name"] == "g")
            })
            .unwrap_or_else(|| panic!("{queue} in {list}"));
        assert_eq!(
            (&row["members"], &row["partitionsWithLag"], &row["totalLag"]),
            (&parts.into(), &parts.into(), &parts.into()),
            "{row}"
        );
    }
    let lagging = |limit: usize| {
        get(
            "/api/v1/consumer-groups/lagging",
            Some(format!("minLagSeconds=-1&limit={limit}")),
        )
    };
    let names = |body: &str| -> Vec<(String, String)> {
        let rows = parse(body);
        let of = |r: &Value, k: &str| r[k].as_str().unwrap_or_default().to_string();
        rows.as_array()
            .expect("rows")
            .iter()
            .map(|r| (of(r, "queue_name"), of(r, "partition_name")))
            .collect()
    };
    let all = names(&lagging(1000).await.expect("lagging").body);
    let once: std::collections::BTreeSet<_> = all.iter().collect();
    assert_eq!((all.len(), once.len()), (19, 19), "{all:?}");
    let few = names(&lagging(3).await.expect("lagging").body);
    assert_eq!(few.len(), 3, "{few:?}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A short lagging list holds the most lagging partitions, also when the walk
/// meets them last: the rows held are cut on the way (`lagging_partitions`).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_short_lagging_list_holds_the_most_lagging_partitions() {
    let dir = scratch("grouporder");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let push = |parts: std::ops::Range<u64>, round: u64| {
        let items: Vec<Value> = parts
            .map(|p| {
                serde_json::json!({"queue": "order-q", "partition": format!("p{p}"),
                    "payload": round, "transactionId": format!("{p}-{round}")})
            })
            .collect();
        let raw = serde_json::json!({ "items": items })
            .to_string()
            .into_bytes();
        facade.push(ctx(), PushReq { raw })
    };
    push(0..12, 0).await.expect("push");
    let mut got = 0;
    for _ in 0..200 {
        let popped = facade
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "order-q".into(),
                    group: Some("g".into()),
                    batch: 10,
                    auto_ack: true,
                    wait: false,
                    timeout_ms: 1_000,
                    options: crate::rsm::facade::PopOptions {
                        subscription_mode: "all".into(),
                        ..Default::default()
                    },
                },
            )
            .await
            .expect("pop");
        got += parse(&popped.body)["messages"]
            .as_array()
            .map_or(0, Vec::len);
        if got == 12 {
            break;
        }
    }
    assert_eq!(got, 12, "every first message read");
    // The partitions made last wait longest. Lags are whole seconds.
    for parts in [8..12, 4..8, 0..4] {
        push(parts, 1).await.expect("push");
        tokio::time::sleep(std::time::Duration::from_millis(1_200)).await;
    }
    for limit in [1usize, 3, 4, 5, 8, 11, 12, 1000] {
        let out = facade
            .api(
                ctx(),
                ApiReq {
                    method: "GET".into(),
                    path: "/api/v1/consumer-groups/lagging".into(),
                    query: Some(format!("minLagSeconds=-1&limit={limit}")),
                    body: Vec::new(),
                },
            )
            .await
            .expect("lagging");
        let rows = parse(&out.body);
        let rows = rows.as_array().expect("rows");
        assert_eq!(rows.len(), limit.min(12), "limit {limit}: {rows:?}");
        // The batch each row was pushed in: 0 the oldest.
        let batch = |r: &Value| match r["partition_name"].as_str().expect("name")[1..]
            .parse::<u64>()
            .expect("number")
        {
            8.. => 0,
            4..=7 => 1,
            _ => 2,
        };
        let batches: Vec<i32> = rows.iter().map(batch).collect();
        let want: Vec<i32> = [0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2][..rows.len()].to_vec();
        assert_eq!(batches, want, "limit {limit}: {rows:?}");
    }
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A list made of every sub-cluster's part has a time, and its walk ends then:
/// each of them, not only the call that waits for it. Until 2026-12-28 the walk
/// went on after its caller had left. Any other call of them goes to its end,
/// or, for the dashboard's reads, to `QUEEN_LIST_READ_TIMEOUT_MS`.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_walk_of_a_list_ends_at_its_time() {
    let dir = scratch("walksend");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let raw = br#"{"items":[{"queue":"orders","payload":1,"transactionId":"order-1"}]}"#.to_vec();
    facade.push(ctx(), PushReq { raw }).await.expect("push");
    for path in [
        "/api/v1/messages",
        "/api/v1/dlq",
        "/api/v1/traces/1/order-1",
        "/api/v1/traces/names",
        "/api/v1/resources/queues",
        "/api/v1/resources/queues?stats=cached",
        "/api/v1/resources/queues?stats=lanes",
        "/api/v1/resources/partitions",
        "/api/v1/resources/overview",
        "/api/v1/resources/namespaces",
        "/api/v1/resources/tasks",
        "/api/v1/consumer-groups",
        "/api/v1/consumer-groups/audit",
        "/api/v1/consumer-groups/lagging",
        "/api/v1/status",
        "/api/v1/status/queues",
        "/api/v1/status/analytics",
        "/api/v1/analytics/partition-liveness",
        "/api/v1/analytics/queue-lag",
        "/api/v1/analytics/queue-ops",
        "/api/v1/analytics/workload",
        "/api/v1/analytics/retention",
        "/api/v1/analytics/system-metrics",
        "/api/v1/analytics/worker-metrics",
        "/api/v1/analytics/queue-parked-replicas",
        "/streams/v1/queries",
    ] {
        let (route, query) = path.split_once('?').unwrap_or((path, ""));
        // Its time is over before it begins.
        let call = |part_of_list: bool| {
            let over = ReqCtx {
                deadline: Deadline::after(Duration::ZERO),
                part_of_list,
                ..ctx()
            };
            let req = ApiReq {
                method: "GET".into(),
                path: route.into(),
                query: Some(query.into()),
                body: Vec::new(),
            };
            facade.api(over, req)
        };
        let out = call(true).await;
        assert!(matches!(out, Err(RsmError::Timeout)), "{path}: {out:?}");
        let out = call(false).await.unwrap_or_else(|e| panic!("{path}: {e}"));
        assert!(matches!(out.status, 200 | 404), "{path}: {out:?}");
    }
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A week of one node's rows, a flush a minute, in the process's dashboard
/// store, once: the hostname that no other row has, and how many hours have
/// one. Call it after a facade was opened.
///
/// Other tests of the process read the last hour of that store, and the sums of
/// all its counters. So the rows end [`WEEK_END_S`] ago, and count only what is
/// in no such sum. A read of the week ends there too: the process has rows of
/// its own after that.
pub(super) fn a_week_of_node_rows() -> (&'static str, usize) {
    use crate::rsm::dashboard::model::{trunc_us, SystemRow, WorkerRow, US_PER_MIN};
    use crate::rsm::dashboard::store::{global, Flush};
    const HOST: &str = "a-week-of-rows";
    static HOURS: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let hours = *HOURS.get_or_init(|| {
        let store = global().expect("the facade opened it");
        let now = crate::util::now_epoch_ms() * 1_000;
        // The store keeps 168 hours, by the clock.
        let minutes = (WEEK_END_S / 60..167 * 60).rev();
        let stamps: Vec<i64> = minutes.map(|m| now - m * US_PER_MIN).collect();
        let gauge = |v: f64| serde_json::json!({"avg": v, "min": v, "max": v, "last": v});
        for (i, some) in stamps.chunks(1_000).enumerate() {
            let mut f = Flush::default();
            for (j, at) in some.iter().enumerate() {
                let v = (1_000 * i + j) as f64 + 0.123_456;
                let family = |names: &[&str]| -> Value {
                    names.iter().map(|n| (n.to_string(), gauge(v))).collect()
                };
                let metrics = serde_json::json!({
                    "cpu": family(&["user_us", "system_us"]),
                    "memory": family(&["rss_bytes", "virtual_bytes"]),
                    "registries": family(&["response"]),
                    "raft": family(&["inflight", "applied_lag", "log_bytes", "log_files",
                                     "map_used_pct"]),
                    "disk": family(&["read_bytes_per_sec", "written_bytes_per_sec",
                                     "used_bytes", "total_bytes"]),
                    "network": family(&["received_bytes_per_sec", "sent_bytes_per_sec"]),
                    "work": family(&["commits_per_sec", "commands_per_sec",
                                     "transactions_per_sec"]),
                });
                f.system.push(SystemRow {
                    at_us: *at,
                    hostname: HOST.into(),
                    port: 6632,
                    worker_id: "worker-0".into(),
                    sample_count: 60,
                    metrics_json: metrics.to_string(),
                });
                f.worker.push(WorkerRow {
                    at_us: *at,
                    hostname: HOST.into(),
                    lag_count: 7,
                    ..Default::default()
                });
            }
            store.append(f);
        }
        let mut hours: Vec<i64> = stamps
            .iter()
            .map(|t| trunc_us(*t, 60 * US_PER_MIN))
            .collect();
        hours.dedup();
        hours.len()
    });
    (HOST, hours)
}

/// The minutes of the next half hour in which `queues` of `tenant` are busy, in
/// the process's dashboard store: a queue has the rows of the minutes since it
/// was made.
pub(super) fn busy_minutes(tenant: &str, queues: &[String]) {
    use crate::rsm::dashboard::model::{trunc_us, ParkedRow, QueueRow, US_PER_MIN};
    use crate::rsm::dashboard::store::{global, Flush};
    let store = global().expect("the facade opened it");
    let now = trunc_us(crate::util::now_epoch_ms() * 1_000, US_PER_MIN);
    for m in 1..=30 {
        let bucket_us = now + m * US_PER_MIN;
        let queue = |q: &String| QueueRow {
            bucket_us,
            tenant: tenant.into(),
            queue: q.clone(),
            pop_messages: 60,
            push_messages: 120,
            avg_lag_ms: 5,
            max_lag_ms: 50,
            lag_count: 60,
            ..Default::default()
        };
        let parked = |q: &String| ParkedRow {
            bucket_us,
            tenant: tenant.into(),
            queue: q.clone(),
            hostname: "a-node".into(),
            parked_count: 2,
            ..Default::default()
        };
        store.append(Flush {
            queue: queues.iter().map(queue).collect(),
            parked: queues.iter().map(parked).collect(),
            ..Default::default()
        });
    }
}

/// Make `queues` of `tenant`, all at once. Each opens its queue log, and on a
/// slow disk they do not all open in the time that one entry has: what is then
/// told to come back is sent again.
pub(super) async fn make_queues(facade: &RaftFacade, tenant: &str, queues: &[String]) {
    let made = queues.iter().map(|q| {
        let req = ApiReq {
            method: "POST".into(),
            path: "/api/v1/configure".into(),
            query: None,
            body: serde_json::json!({ "queue": q }).to_string().into_bytes(),
        };
        let ctx = ReqCtx::new(tenant, Deadline::after(Duration::from_secs(30)));
        super::retry::api_until_answered(facade, ctx, req)
    });
    for out in futures_util::future::join_all(made).await {
        assert_eq!(out.expect("configure").status, 200);
    }
}

/// `from` and `to` of a query, this many seconds from now.
pub(super) fn window(from_s: i64, to_s: i64) -> String {
    let at = |s: i64| {
        crate::rsm::dashboard::model::iso_us((crate::util::now_epoch_ms() + s * 1_000) * 1_000)
    };
    format!("from={}&to={}", at(from_s), at(to_s))
}

const WEEK_S: i64 = 7 * 24 * 3_600;

/// How long ago the rows of [`a_week_of_node_rows`] end.
pub(super) const WEEK_END_S: i64 = 2 * 3_600;

/// What a dashboard read holds is paid from the answers budget until its answer
/// is sent. Until 2026-12-30 nothing was: seven days of three nodes took 1.3 GB
/// (a broker of 1 GiB was killed).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_dashboard_read_pays_for_what_it_holds() {
    let dir = scratch("dashpays");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let (host, hours) = a_week_of_node_rows();
    const TENANT: &str = "dash-pays";
    let call = || ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(30)));
    let queues: Vec<String> = (0..40).map(|i| format!("orders-{i}")).collect();
    make_queues(&facade, TENANT, &queues).await;
    busy_minutes(TENANT, &queues);
    for (path, query, points) in [
        (
            "/api/v1/analytics/system-metrics",
            format!("{}&hostname={host}", window(-WEEK_S, -WEEK_END_S)),
            hours,
        ),
        ("/api/v1/analytics/queue-ops", window(0, 3_600), 30 * 40),
        ("/api/v1/status", window(-WEEK_S, -WEEK_END_S), hours),
    ] {
        let budget = crate::membudget::ByteBudget::new("t", 32 << 20);
        let paid = ReqCtx {
            answers: Some(crate::rsm::facade::pop_stream::Budget(budget.clone())),
            ..call()
        };
        let req = ApiReq {
            method: "GET".into(),
            path: path.into(),
            query: Some(query),
            body: Vec::new(),
        };
        let out = facade.api(paid, req).await.expect(path);
        assert_eq!(out.status, 200, "{path}: {}", out.body);
        let v = parse(&out.body);
        assert_eq!(v["nodesMissing"], serde_json::json!([]), "{path}");
        let found = match v["series"].as_array() {
            Some(series) => series.len(),
            None => v["pointCount"].as_u64().expect("a count") as usize,
        };
        assert_eq!(found, points, "{path}");
        assert!(out.permit.is_some(), "{path}");
        let held = budget.stats().held_bytes;
        assert!(held >= out.body.len() as u64, "{path}: {held}");
        assert!(held <= out.body.len() as u64 + 1_024, "{path}: {held}");
        drop(out);
        assert_eq!(budget.stats().held_bytes, 0, "{path}");
    }
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A view asks for the rows it shows and for no others: a minute in which
/// another tenant was busy, or in which there is much of another kind, costs it
/// nothing. Until 2026-12-30 every view got every row there was.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_view_pays_for_no_row_that_it_does_not_show() {
    use crate::rsm::dashboard::model::{trunc_us, ParkedRow, QueueRow, US_PER_MIN};
    use crate::rsm::dashboard::store::{global, Flush};
    let dir = scratch("dashasks");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    const TENANT: &str = "dash-asks";
    const OTHER: &str = "dash-asks-other";
    make_queues(&facade, TENANT, &["one".to_string()]).await;
    // Two minutes hours ahead, which no other test looks at. The rows of one
    // of them need more room than a read of a small budget may have.
    const LONG_POLLS_S: i64 = 5 * 3_600;
    const PUSHES_S: i64 = 7 * 3_600;
    let now = trunc_us(crate::util::now_epoch_ms() * 1_000, US_PER_MIN);
    let name = |i: usize| match i {
        0 => "one".to_string(),
        _ => format!("q{i}"),
    };
    let pushes = |tenant: &str, at_s: i64| -> Vec<QueueRow> {
        let row = |i| QueueRow {
            bucket_us: now + at_s * 1_000_000,
            tenant: tenant.into(),
            queue: name(i),
            push_messages: 1,
            ..Default::default()
        };
        (0..4_000).map(row).collect()
    };
    let long_polls = |tenant: &str, at_s: i64| -> Vec<ParkedRow> {
        let row = |i| ParkedRow {
            bucket_us: now + at_s * 1_000_000,
            tenant: tenant.into(),
            queue: name(i),
            hostname: "a-node".into(),
            parked_count: 1,
            ..Default::default()
        };
        (0..4_000).map(row).collect()
    };
    let store = global().expect("the facade opened it");
    store.append(Flush {
        queue: pushes(OTHER, LONG_POLLS_S),
        parked: long_polls(TENANT, LONG_POLLS_S),
        ..Default::default()
    });
    store.append(Flush {
        queue: pushes(TENANT, PUSHES_S),
        parked: long_polls(OTHER, PUSHES_S),
        ..Default::default()
    });
    let ask = |view: &str, at_s: i64, filter: &str| {
        let budget = crate::membudget::ByteBudget::new("t", 4 << 20);
        let paid = ReqCtx {
            answers: Some(crate::rsm::facade::pop_stream::Budget(budget)),
            ..ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(30)))
        };
        let req = ApiReq {
            method: "GET".into(),
            path: format!("/api/v1/{view}"),
            query: Some(format!("{}{filter}", window(at_s - 1_800, at_s + 1_800))),
            body: Vec::new(),
        };
        facade.api(paid, req)
    };
    for (view, at_s, filter) in [
        ("status", LONG_POLLS_S, ""),
        ("status", PUSHES_S, ""),
        ("status", PUSHES_S, "&queue=one"),
        ("analytics/system-metrics", LONG_POLLS_S, ""),
        ("analytics/system-metrics", PUSHES_S, ""),
        ("analytics/queue-ops", LONG_POLLS_S, ""),
        ("analytics/queue-ops", PUSHES_S, "&queue=one"),
        ("analytics/queue-lag", LONG_POLLS_S, ""),
        ("analytics/queue-lag", PUSHES_S, "&queue=one"),
        ("analytics/workload", LONG_POLLS_S, ""),
        ("analytics/queue-parked-replicas", PUSHES_S, ""),
        (
            "analytics/queue-parked-replicas",
            LONG_POLLS_S,
            "&queue=one",
        ),
    ] {
        let what = format!("{view}, {at_s} s ahead{filter}");
        let out = ask(view, at_s, filter).await;
        let out = out.unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(out.status, 200, "{what}: {}", out.body);
    }
    // What a view shows it has to read: the status of a namespace its tenant's
    // queues, the workers' view the queues of every tenant.
    for (view, at_s, filter) in [
        ("status", PUSHES_S, "&namespace=orders"),
        ("analytics/queue-ops", PUSHES_S, ""),
        ("analytics/queue-lag", PUSHES_S, ""),
        ("analytics/workload", PUSHES_S, ""),
        ("analytics/queue-parked-replicas", LONG_POLLS_S, ""),
        ("analytics/worker-metrics", LONG_POLLS_S, ""),
    ] {
        match ask(view, at_s, filter).await {
            Err(RsmError::Rejected { code, .. }) => assert_eq!(code, "read_too_large", "{view}"),
            other => panic!("{view}, {at_s} s ahead{filter}: {other:?}"),
        }
    }
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_dashboard_read_that_needs_too_much_says_what_to_do() {
    use crate::membudget::ByteBudget;
    let dir = scratch("dashlarge");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let (host, _) = a_week_of_node_rows();
    const WEEK: (i64, i64) = (-WEEK_S, -WEEK_END_S);
    const QUARTER: (i64, i64) = (-WEEK_S / 2 - 900, -WEEK_S / 2);
    let ask = |view: &str, budget: &ByteBudget, of: (i64, i64), part_of_list: bool| {
        let paid = ReqCtx {
            answers: Some(crate::rsm::facade::pop_stream::Budget(budget.clone())),
            part_of_list,
            ..ReqCtx::new("dash-large", Deadline::after(Duration::from_secs(30)))
        };
        let req = ApiReq {
            method: "GET".into(),
            path: format!("/api/v1/analytics/{view}"),
            query: Some(format!("{}&hostname={host}", window(of.0, of.1))),
            body: Vec::new(),
        };
        facade.api(paid, req)
    };
    let call = |budget: &ByteBudget, of: (i64, i64)| ask("system-metrics", budget, of, false);
    // One read may hold half of this: less than the text of a week's points,
    // and enough for a quarter of an hour's.
    let small = ByteBudget::new("t", 1 << 20);
    match call(&small, WEEK).await {
        Err(RsmError::Rejected { code, message }) => {
            assert_eq!(code, "read_too_large");
            for part in [
                "one read may hold 0.5 MB",
                "shorter time",
                "QUEEN_ANSWER_BUDGET_MB",
            ] {
                assert!(message.contains(part), "`{part}` is missing: {message}");
            }
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(small.stats().held_bytes, 0);
    let short = call(&small, QUARTER).await.expect("a quarter of an hour");
    assert_eq!(short.status, 200, "{}", short.body);
    assert!(parse(&short.body)["pointCount"].as_u64() >= Some(14));

    // The others hold too much for it to begin: it waits, and then says so.
    let full = ByteBudget::new("t", 32 << 20);
    let others = full.try_acquire(29 << 20).expect("room");
    let began = std::time::Instant::now();
    let got = call(&full, QUARTER).await;
    assert!(matches!(got, Err(RsmError::Overloaded { .. })), "{got:?}");
    let waited = began.elapsed();
    assert!(waited >= Duration::from_millis(1_900), "{waited:?}");
    assert_eq!(full.stats().held_bytes, others.bytes());
    // The part of a sub-cluster says so at once: the node that asked for it
    // holds room for the other parts.
    let views = ["system-metrics", "retention"];
    for view in views {
        let began = std::time::Instant::now();
        let got = ask(view, &full, QUARTER, true).await;
        assert!(matches!(got, Err(RsmError::Overloaded { .. })), "{got:?}");
        assert!(
            began.elapsed() < waited / 2,
            "{view}: {:?}",
            began.elapsed()
        );
    }
    drop(others);
    // It is copied into the frame that carries it, and has room for both.
    for view in views {
        let part = ask(view, &full, QUARTER, true).await.expect("a part");
        let (held, len) = (full.stats().held_bytes, part.body.len() as u64);
        let twice = 2 * len..2 * len + 2_048;
        assert!(twice.contains(&held), "{view}: {held}, {len}");
        drop(part);
        assert_eq!(full.stats().held_bytes, 0, "{view}");
    }
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The Prometheus group lag gauges (queen-mq/queen#146): a group counts on
/// every partition of the queue, by its subscription; where it has a cursor the
/// figures are the consumer-groups list's; a walk past its budget answers
/// nothing rather than a part.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_group_lag_sample_counts_every_partition_by_its_subscription() {
    let dir = scratch("grouplag");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let push = |items: &'static [u8]| {
        facade.push(
            ctx(),
            PushReq {
                raw: items.to_vec(),
            },
        )
    };
    push(
        br#"{"items":[
        {"queue":"lag-q","partition":"a","payload":1,"transactionId":"l1"},
        {"queue":"lag-q","partition":"a","payload":2,"transactionId":"l2"},
        {"queue":"lag-q","partition":"a","payload":3,"transactionId":"l3"},
        {"queue":"lag-q","partition":"b","payload":4,"transactionId":"l4"},
        {"queue":"lag-q","partition":"b","payload":5,"transactionId":"l5"}
    ]}"#,
    )
    .await
    .expect("push");
    let pop = |group: &'static str, mode: &'static str| {
        facade.pop_wildcard(
            ctx(),
            PopReq {
                queue: "lag-q".into(),
                group: Some(group.into()),
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 1_000,
                options: crate::rsm::facade::PopOptions {
                    subscription_mode: mode.into(),
                    ..Default::default()
                },
            },
        )
    };
    // g1 (from the start) takes one partition's batch and commits it; g2
    // subscribes now ("new") and finds nothing.
    let popped = pop("g1", "all").await.expect("pop g1");
    let first = parse(&popped.body);
    let taken = first["messages"].as_array().map(Vec::len).unwrap_or(0) as u64;
    let read = first["partition"].as_str().unwrap_or_default().to_string();
    assert!(
        taken == 3 || taken == 2,
        "one partition's batch: {}",
        popped.body
    );
    let other = if read == "a" { "b" } else { "a" };
    let other_count: u64 = if other == "a" { 3 } else { 2 };
    let none = pop("g2", "new").await.expect("pop g2");
    assert_eq!(
        parse(&none.body)["messages"]
            .as_array()
            .map(Vec::len)
            .unwrap_or(0),
        0,
        "{}",
        none.body
    );
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    // One message after g2 subscribed, on the partition g1 has not read.
    if other == "b" {
        push(br#"{"items":[{"queue":"lag-q","partition":"b","payload":6,"transactionId":"l6"}]}"#)
            .await
            .expect("push 6");
    } else {
        push(br#"{"items":[{"queue":"lag-q","partition":"a","payload":6,"transactionId":"l6"}]}"#)
            .await
            .expect("push 6");
    }

    let (read, walked) = facade.group_lags_for_test(1_000);
    let read = read.expect("within the budget");
    let sample = &read.groups;
    let of = |g: &str| {
        sample
            .iter()
            .find(|l| {
                l.tenant == crate::config::DEFAULT_TENANT && l.queue == "lag-q" && l.group == g
            })
            .cloned()
            .unwrap_or_else(|| panic!("{g} in {sample:?}"))
    };
    // g1: nothing left where it read; everything on the partition it has not.
    let g1 = of("g1");
    assert_eq!(
        (g1.pending, g1.partitions_behind),
        (other_count + 1, 1),
        "{sample:?}"
    );
    assert!(g1.lag_seconds >= 0, "{sample:?}");
    // g2: only what came after it subscribed, on a partition that straddles it.
    let g2 = of("g2");
    assert_eq!((g2.pending, g2.partitions_behind), (1, 1), "{sample:?}");
    assert_eq!(walked, 4, "two partitions, two groups each");

    // Where g1 has a cursor, the consumer-groups list says the same.
    let list = facade
        .api(
            ctx(),
            ApiReq {
                method: "GET".into(),
                path: "/api/v1/consumer-groups".into(),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("groups");
    let rows = parse(&list.body);
    let listed = rows
        .as_array()
        .and_then(|a| {
            a.iter()
                .find(|r| r["name"] == "g1" && r["queueName"] == "lag-q")
        })
        .cloned()
        .unwrap_or_else(|| panic!("g1 in {}", list.body));
    assert_eq!(
        listed["totalLag"].as_i64(),
        Some(0),
        "the list counts only where g1 read: {listed}"
    );
    // A group's partitions are the list's members: g1 has a cursor where it
    // read and none on the other partition; g2 has read nothing.
    assert_eq!(g1.partitions, 1, "{sample:?}");
    assert_eq!(listed["members"].as_u64(), Some(g1.partitions), "{listed}");
    let g2_members = rows
        .as_array()
        .and_then(|a| {
            a.iter()
                .find(|r| r["name"] == "g2" && r["queueName"] == "lag-q")
        })
        .and_then(|r| r["members"].as_u64())
        .unwrap_or(0);
    assert_eq!((g2.partitions, g2_members), (0, 0), "{}", list.body);

    // The queue's partitions, as the queue list counts them.
    let queues = facade
        .api(
            ctx(),
            ApiReq {
                method: "GET".into(),
                path: "/api/v1/resources/queues".into(),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("queues");
    let listed_parts = parse(&queues.body)["queues"]
        .as_array()
        .and_then(|a| a.iter().find(|q| q["name"] == "lag-q"))
        .and_then(|q| q["partitions"].as_u64())
        .unwrap_or_else(|| panic!("lag-q in {}", queues.body));
    let counted = read
        .queues
        .iter()
        .find(|q| q.tenant == crate::config::DEFAULT_TENANT && q.queue == "lag-q")
        .map(|q| q.partitions)
        .unwrap_or_else(|| panic!("lag-q in {:?}", read.queues));
    assert_eq!((counted, listed_parts), (2, 2), "{:?}", read.queues);

    // Past the budget: no figures at all, and how far the walk got.
    let (cut, at) = facade.group_lags_for_test(1);
    assert!(cut.is_none(), "a cut walk answers nothing: {cut:?}");
    assert!(at > 1, "pairs walked before the cut: {at}");

    // Phase 5: what the export falls back to then — each group's pending
    // counter — says what the walk says, one read per group.
    let counted = facade.group_pending_counters_for_test();
    let count_of = |g: &str| {
        counted
            .iter()
            .find(|l| {
                l.tenant == crate::config::DEFAULT_TENANT && l.queue == "lag-q" && l.group == g
            })
            .map(|l| l.pending)
            .unwrap_or_else(|| panic!("{g} in {counted:?}"))
    };
    assert_eq!(
        (count_of("g1"), count_of("g2")),
        (g1.pending, g2.pending),
        "the counters against the walk: {counted:?}"
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn the_backlog_sample_is_what_the_overview_reports() {
    let dir = scratch("backlog");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    // A queue that exists and holds nothing.
    let made = facade
        .api(
            ctx(),
            ApiReq {
                method: "POST".into(),
                path: "/api/v1/configure".into(),
                query: None,
                body: br#"{"queue":"backlog-empty","options":{}}"#.to_vec(),
            },
        )
        .await
        .expect("configure");
    assert_eq!(made.status, 200, "{}", made.body);
    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"backlog-q","payload":1,"transactionId":"b1"},
                    {"queue":"backlog-q","payload":2,"transactionId":"b2"},
                    {"queue":"backlog-q","payload":3,"transactionId":"b3"},
                    {"queue":"backlog-q","payload":4,"transactionId":"b4"},
                    {"queue":"backlog-q","payload":5,"transactionId":"b5"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let popped = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "backlog-q".into(),
                group: None,
                batch: 2,
                auto_ack: false,
                wait: false,
                timeout_ms: 1_000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop two");
    assert_eq!(
        parse(&popped.body)["messages"].as_array().map(Vec::len),
        Some(2)
    );

    let overview = facade
        .api(
            ctx(),
            ApiReq {
                method: "GET".into(),
                path: "/api/v1/resources/overview".into(),
                query: None,
                body: Vec::new(),
            },
        )
        .await
        .expect("overview");
    let messages = parse(&overview.body)["messages"].clone();
    let sample = facade.backlogs();
    let of = |q: &str| {
        sample
            .iter()
            .find(|(t, name, _, _)| t == crate::config::DEFAULT_TENANT && name == q)
            .map(|r| (r.2, r.3))
    };
    assert_eq!(
        of(""),
        Some((3, 2)),
        "the tenant: three wait, two are leased: {sample:?}"
    );
    assert_eq!(
        (
            messages["pending"].as_i64(),
            messages["processing"].as_i64()
        ),
        (Some(3), Some(2)),
        "the chart's right edge is the overview's number: {messages}"
    );
    assert_eq!(
        of("backlog-q"),
        Some((3, 2)),
        "the queue's own reading: {sample:?}"
    );
    assert_eq!(
        of("backlog-empty"),
        None,
        "an empty queue writes no row: {sample:?}"
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// The bodies made of client-built frames: the framed push and the binary
// transaction
// ---------------------------------------------------------------------------

/// One group of a framed body, as a client writes it: the messages in the
/// storage layout (`crate::frames`), compressed once. Returns the group's bytes
/// and the message ids the "client" minted.
fn frames_group_raw(
    queue: &str,
    partition: &str,
    msgs: &[(&str, &[u8])],
) -> (Vec<u8>, Vec<String>) {
    let mut raw = Vec::new();
    let mut ids = Vec::new();
    for (txn, payload) in msgs {
        let id = crate::util::uuidv7_bytes();
        ids.push(crate::frames::uuid_bytes_to_string(&id));
        raw.extend_from_slice(&crate::frames::pack_frames(&[crate::frames::FrameIn {
            message_id: id,
            txn,
            trace_id: None,
            producer_sub: None,
            payload,
            encrypted: false,
            headers: None,
            link: None,
        }]));
    }
    (group_of(queue, partition, msgs.len(), &raw), ids)
}

fn group_of(queue: &str, partition: &str, count: usize, raw: &[u8]) -> Vec<u8> {
    let z = zstd::bulk::compress(raw, 1).expect("zstd");
    let mut g = Vec::new();
    g.extend_from_slice(&(queue.len() as u16).to_le_bytes());
    g.extend_from_slice(queue.as_bytes());
    g.extend_from_slice(&(partition.len() as u16).to_le_bytes());
    g.extend_from_slice(partition.as_bytes());
    g.extend_from_slice(&(count as u32).to_le_bytes());
    g.extend_from_slice(&(z.len() as u32).to_le_bytes());
    g.extend_from_slice(&z);
    g
}

fn frames_group(queue: &str, partition: &str, msgs: &[(&str, Value)]) -> (Vec<u8>, Vec<String>) {
    let payloads: Vec<String> = msgs.iter().map(|(_, v)| v.to_string()).collect();
    let refs: Vec<(&str, &[u8])> = msgs
        .iter()
        .zip(&payloads)
        .map(|((t, _), p)| (*t, p.as_bytes()))
        .collect();
    frames_group_raw(queue, partition, &refs)
}

/// `"QTB1" | flags | u32 len, head | u32 groups | the groups`.
fn txn_binary(flags: u8, head: &Value, groups: &[Vec<u8>]) -> Vec<u8> {
    let head = head.to_string();
    let mut b = b"QTB1".to_vec();
    b.push(flags);
    b.extend_from_slice(&(head.len() as u32).to_le_bytes());
    b.extend_from_slice(head.as_bytes());
    b.extend_from_slice(&(groups.len() as u32).to_le_bytes());
    for g in groups {
        b.extend_from_slice(g);
    }
    b
}

async fn txn_raw(facade: &RaftFacade, raw: Vec<u8>) -> (u16, Value) {
    let out = facade
        .transaction(ctx(), crate::rsm::facade::TxnReq { raw })
        .await
        .expect("transaction");
    (out.status, parse(&out.body))
}

fn popped(pop: &Value) -> Vec<Value> {
    pop["messages"].as_array().cloned().unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_binary_transaction_acks_and_pushes_what_the_json_one_does() {
    let dir = scratch("txn-bin");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"bin-in","payload":{"n":1},"transactionId":"t1"},
                    {"queue":"bin-in","payload":{"n":2},"transactionId":"t2"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let pop = pop_q(&facade, "bin-in").await;
    assert_eq!(popped(&pop).len(), 2, "{pop}");
    let pid = pop["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease = pop["leaseId"].as_str().expect("leaseId").to_string();

    // The acks in the head, the pushes as two groups of client-built frames.
    let (g1, ids1) = frames_group(
        "bin-out",
        "Default",
        &[
            ("o1", serde_json::json!({"sum": 3})),
            ("o2", serde_json::json!({"text": "a \"quoted\"\nline"})),
            ("o3", serde_json::json!([1, 2, 3])),
        ],
    );
    let (g2, ids2) = frames_group("bin-out", "other", &[("o4", serde_json::json!(4))]);
    let head = serde_json::json!({"operations": [
        {"type": "ack", "transactionId": "t1", "partitionId": pid, "leaseId": lease},
        {"type": "ack", "transactionId": "t2", "partitionId": pid, "leaseId": lease},
    ]});
    let (status, ok) = txn_raw(&facade, txn_binary(0, &head, &[g1, g2])).await;
    assert_eq!(status, 200, "{ok}");
    assert_eq!(ok["success"], true, "{ok}");
    // The head's operations first, then the groups' messages, in order.
    let res = ok["results"].as_array().expect("results");
    assert_eq!(res.len(), 6, "{ok}");
    assert_eq!(res[0]["type"], "ack");
    assert_eq!(res[1]["type"], "ack");
    let ids: Vec<&String> = ids1.iter().chain(&ids2).collect();
    for (k, txn) in ["o1", "o2", "o3", "o4"].into_iter().enumerate() {
        let r = &res[2 + k];
        assert_eq!(r["type"], "push", "{ok}");
        assert_eq!(r["index"], 2 + k, "{ok}");
        assert_eq!(r["success"], true, "{ok}");
        assert_eq!(r["transactionId"], txn, "{ok}");
        assert_eq!(
            r["messageId"],
            ids[k].as_str(),
            "the id is the client's: {ok}"
        );
    }

    // The inputs are consumed and the outputs are there, payloads untouched.
    assert_eq!(popped(&pop_q(&facade, "bin-in").await).len(), 0);
    let mut got: Vec<(String, Value)> = Vec::new();
    for _ in 0..2 {
        for m in popped(&pop_q(&facade, "bin-out").await) {
            got.push((
                m["transactionId"].as_str().unwrap_or_default().to_string(),
                m["data"].clone(),
            ));
        }
    }
    got.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        got,
        vec![
            ("o1".to_string(), serde_json::json!({"sum": 3})),
            (
                "o2".to_string(),
                serde_json::json!({"text": "a \"quoted\"\nline"})
            ),
            ("o3".to_string(), serde_json::json!([1, 2, 3])),
            ("o4".to_string(), serde_json::json!(4)),
        ]
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_binary_transaction_is_all_or_nothing() {
    let dir = scratch("txn-bin-rollback");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    // An ack of a message nobody holds: the bundle is refused and stores nothing.
    let (g, _) = frames_group("bin-rb", "Default", &[("r1", serde_json::json!({"n": 1}))]);
    let head = serde_json::json!({"operations": [
        {"type": "ack", "transactionId": "nobody", "partitionId": "424242", "leaseId": "no-lease"},
    ]});
    let (status, no) = txn_raw(&facade, txn_binary(0, &head, &[g.clone()])).await;
    assert_eq!(status, 200, "{no}");
    assert_eq!(no["success"], false, "{no}");
    assert_eq!(
        popped(&pop_q(&facade, "bin-rb").await).len(),
        0,
        "nothing was stored"
    );

    // The same group alone commits; sent again, the transaction id is a duplicate
    // and the bundle as a whole is refused.
    let (status, ok) = txn_raw(&facade, txn_binary(0, &serde_json::json!({}), &[g.clone()])).await;
    assert_eq!((status, ok["success"].as_bool()), (200, Some(true)), "{ok}");
    assert_eq!(popped(&pop_q(&facade, "bin-rb").await).len(), 1);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_binary_transaction_answers_with_counts_when_asked() {
    let dir = scratch("txn-bin-short");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    // Two messages, the second with the first one's transaction id: within one
    // bundle the second collapses into the first, as in the JSON body.
    let (g, _) = frames_group(
        "bin-short",
        "Default",
        &[
            ("s1", serde_json::json!({"n": 1})),
            ("s2", serde_json::json!({"n": 2})),
            ("s1", serde_json::json!({"n": 3})),
        ],
    );
    let head = serde_json::json!({
        "kv": [{"op": "put", "ns": "st", "key": "cursor", "value": {"at": 2}, "ttlSeconds": 600}]
    });
    let (status, ok) = txn_raw(&facade, txn_binary(2, &head, &[g])).await;
    assert_eq!(status, 200, "{ok}");
    assert_eq!(ok["success"], true, "{ok}");
    assert_eq!(ok["pushed"], 2, "{ok}");
    assert_eq!(ok["duplicate"], 1, "{ok}");
    assert_eq!(ok["acked"], 0, "{ok}");
    // Only the rider's result is rendered, at its flat index: after the three pushes.
    let res = ok["results"].as_array().expect("results");
    assert_eq!(res.len(), 1, "{ok}");
    assert_eq!(res[0]["type"], "kv", "{ok}");
    assert_eq!(res[0]["index"], 3, "{ok}");
    assert_eq!(popped(&pop_q(&facade, "bin-short").await).len(), 2);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_binary_transaction_that_is_not_well_formed_is_refused_whole() {
    let dir = scratch("txn-bin-bad");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let (good, _) = frames_group("bin-bad", "Default", &[("b1", serde_json::json!(1))]);
    let head = serde_json::json!({});

    let mut cases: Vec<(&str, Vec<u8>)> = Vec::new();
    cases.push(("unknown flags", txn_binary(1, &head, &[good.clone()])));
    let mut cut = txn_binary(0, &head, &[good.clone()]);
    cut.truncate(cut.len() - 3);
    cases.push(("truncated", cut));
    let mut more = txn_binary(0, &head, &[good.clone()]);
    more.push(0);
    cases.push(("bytes after the last group", more));
    let (not_json, _) = frames_group_raw("bin-bad", "Default", &[("b2", b"not json")]);
    cases.push((
        "a payload that is not JSON",
        txn_binary(0, &head, &[not_json]),
    ));
    // A frame whose id is not a version-7 UUID.
    let mut raw = crate::frames::pack_frames(&[crate::frames::FrameIn {
        message_id: crate::util::uuidv7_bytes(),
        txn: "b3",
        trace_id: None,
        producer_sub: None,
        payload: b"1",
        encrypted: false,
        headers: None,
        link: None,
    }]);
    raw[4 + 1 + 6] = 0x40; // the version nibble
    cases.push((
        "an id that is not version 7",
        txn_binary(0, &head, &[group_of("bin-bad", "Default", 1, &raw)]),
    ));
    // A count that does not match the frames.
    let one = crate::frames::pack_frames(&[crate::frames::FrameIn {
        message_id: crate::util::uuidv7_bytes(),
        txn: "b4",
        trace_id: None,
        producer_sub: None,
        payload: b"1",
        encrypted: false,
        headers: None,
        link: None,
    }]);
    cases.push((
        "more frames announced than sent",
        txn_binary(0, &head, &[group_of("bin-bad", "Default", 2, &one)]),
    ));
    for (what, raw) in cases {
        let (status, body) = txn_raw(&facade, raw).await;
        assert_eq!(status, 400, "{what}: {body}");
        assert_eq!(body["success"], false, "{what}: {body}");
        assert_eq!(body["reason"], "bad_request", "{what}: {body}");
    }
    assert_eq!(
        popped(&pop_q(&facade, "bin-bad").await).len(),
        0,
        "nothing was stored"
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_framed_push_stores_the_clients_messages() {
    let dir = scratch("push-frames");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let (g, ids) = frames_group(
        "framed",
        "Default",
        &[
            ("f1", serde_json::json!({"n": 1})),
            ("f2", serde_json::json!({"n": 2})),
        ],
    );
    // "QPB1" | flags (8 = client-built frames) | u32 groups | the groups
    let mut raw = b"QPB1".to_vec();
    raw.push(8);
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.extend_from_slice(&g);
    let out = facade.push(ctx(), PushReq { raw }).await.expect("push");
    let res = parse(&out.body);
    assert_eq!(res[0]["status"], "queued", "{}", out.body);
    assert_eq!(res[1]["status"], "queued", "{}", out.body);
    let msgs = popped(&pop_q(&facade, "framed").await);
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0]["transactionId"], "f1");
    assert_eq!(msgs[0]["data"]["n"], 1);
    assert_eq!(msgs[1]["data"]["n"], 2);
    assert_eq!(
        msgs[0]["id"],
        ids[0].as_str(),
        "the id is the client's: {}",
        msgs[0]
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A framed body compressed again as a whole (flags 1 and 8) hides its groups,
/// and the size each one declares, inside the outer frame: it is refused, and
/// nothing is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_framed_push_compressed_again_as_a_whole_is_refused() {
    let dir = scratch("push-frames-twice");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let (g, _) = frames_group(
        "framed-twice",
        "Default",
        &[("f1", serde_json::json!({"n": 1}))],
    );
    let mut groups = 1u32.to_le_bytes().to_vec();
    groups.extend_from_slice(&g);
    // "QPB1" | flags (1 = one zstd frame, 8 = client-built frames) | u32 raw_len | the frame
    let mut raw = b"QPB1".to_vec();
    raw.push(1 | 8);
    raw.extend_from_slice(&(groups.len() as u32).to_le_bytes());
    raw.extend_from_slice(&zstd::bulk::compress(&groups, 1).expect("zstd"));
    let err = facade
        .push(ctx(), PushReq { raw })
        .await
        .expect_err("flags 1 and 8 together must be refused");
    let shown = format!("{err:?}");
    assert!(
        shown.contains("bad_body") && shown.contains("flags 1 and 8 together"),
        "{shown}"
    );
    assert_eq!(
        popped(&pop_q(&facade, "framed-twice").await).len(),
        0,
        "nothing was stored"
    );

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A binary push whose count of groups is smaller than what follows is
/// refused in every form, and nothing of it is stored. Until 2026-12-22 the
/// groups past the count were dropped and the push was answered as a success.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_binary_push_with_more_groups_than_it_counts_is_refused() {
    let dir = scratch("push-more-groups");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    // u16 len, queue | u16 len, partition | u32 n | n x (u32 len, payload)
    let plain = |queue: &str| {
        let mut g = Vec::new();
        for name in [queue, "Default"] {
            g.extend_from_slice(&(name.len() as u16).to_le_bytes());
            g.extend_from_slice(name.as_bytes());
        }
        g.extend_from_slice(&1u32.to_le_bytes());
        g.extend_from_slice(&1u32.to_le_bytes());
        g.extend_from_slice(b"7");
        g
    };
    let framed = |queue: &str| frames_group(queue, "Default", &[("f1", serde_json::json!(7))]).0;
    let two = |group: &dyn Fn(&str) -> Vec<u8>| {
        let mut body = 1u32.to_le_bytes().to_vec();
        body.extend_from_slice(&group("counted"));
        body.extend_from_slice(&group("dropped"));
        body
    };
    let mut zstd_body = (two(&plain).len() as u32).to_le_bytes().to_vec();
    zstd_body.extend_from_slice(&zstd::bulk::compress(&two(&plain), 1).expect("zstd"));
    for (what, flags, body) in [
        ("plain", 0u8, two(&plain)),
        ("one zstd frame", 1, zstd_body),
        ("client-built frames", 8, two(&framed)),
    ] {
        let mut raw = b"QPB1".to_vec();
        raw.push(flags);
        raw.extend_from_slice(&body);
        let shown = match facade.push(ctx(), PushReq { raw }).await {
            Ok(out) => panic!("{what}: answered {}", out.body),
            Err(e) => format!("{e:?}"),
        };
        assert!(
            shown.contains("bad_body") && shown.contains("bytes after the last group"),
            "{what}: {shown}"
        );
    }
    for queue in ["counted", "dropped"] {
        assert_eq!(popped(&pop_q(&facade, queue).await).len(), 0, "{queue}");
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// A broker with an encryption key: the client's frames are kept, and answered
// as they are, for every queue that does not encrypt
// ---------------------------------------------------------------------------

/// One group of a framed body, compressed as the broker never does (level 19,
/// with a checksum), so a stored record shows whose bytes it holds. Each
/// message is `{"txn": <txn>, "pad": <600 x>}`, over the codec's 512-byte
/// floor alone. Returns the group and its zstd frame.
fn client_group(queue: &str, txns: &[&str]) -> (Vec<u8>, Vec<u8>) {
    let mut raw = Vec::new();
    for txn in txns {
        let payload = serde_json::json!({"txn": txn, "pad": "x".repeat(600)}).to_string();
        raw.extend_from_slice(&crate::frames::pack_frames(&[crate::frames::FrameIn {
            message_id: crate::util::uuidv7_bytes(),
            txn,
            trace_id: None,
            producer_sub: None,
            payload: payload.as_bytes(),
            encrypted: false,
            headers: None,
            link: None,
        }]));
    }
    let mut c = zstd::bulk::Compressor::new(19).expect("zstd");
    c.set_parameter(zstd::zstd_safe::CParameter::ChecksumFlag(true))
        .expect("checksum");
    let z = c.compress(&raw).expect("zstd");
    let mut g = Vec::new();
    g.extend_from_slice(&(queue.len() as u16).to_le_bytes());
    g.extend_from_slice(queue.as_bytes());
    g.extend_from_slice(&7u16.to_le_bytes());
    g.extend_from_slice(b"Default");
    g.extend_from_slice(&(txns.len() as u32).to_le_bytes());
    g.extend_from_slice(&(z.len() as u32).to_le_bytes());
    g.extend_from_slice(&z);
    (g, z)
}

async fn keyed_facade(tag: &str) -> (RaftFacade, PathBuf) {
    let dir = scratch(tag);
    let mut facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    facade.set_encryption_for_test(crate::encryption::Encryption::for_test([7; 32]));
    (facade, dir)
}

async fn set_queue_encryption(facade: &RaftFacade, queue: &str, on: bool) {
    let out = facade
        .api(
            ctx(),
            ApiReq {
                method: "POST".into(),
                path: "/api/v1/configure".into(),
                query: None,
                body: serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "options": {"encryptionEnabled": on}
                }))
                .unwrap(),
            },
        )
        .await
        .expect("configure");
    assert_eq!(out.status, 200, "{}", out.body);
}

/// `"QPB1" | flags 8 (client-built frames) | u32 groups | the groups`.
async fn push_framed(facade: &RaftFacade, groups: &[&[u8]]) {
    let mut raw = b"QPB1".to_vec();
    raw.push(8);
    raw.extend_from_slice(&(groups.len() as u32).to_le_bytes());
    for g in groups {
        raw.extend_from_slice(g);
    }
    let out = facade.push(ctx(), PushReq { raw }).await.expect("push");
    for r in parse(&out.body).as_array().expect("one result per message") {
        assert_eq!(r["status"], "queued", "{}", out.body);
    }
}

/// A pop that asks for the stored records (`frames=true`), auto-acked.
async fn pop_framed(facade: &RaftFacade, queue: &str) -> crate::rsm::facade::PopOut {
    let mut c = ctx();
    c.pop_frames = true;
    facade
        .pop_wildcard(
            c,
            PopReq {
                queue: queue.into(),
                group: None,
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop")
}

/// Each record of a framed pop answer (`render_pop_frames`' layout, after the
/// route's first line): its codec byte and its bytes.
fn framed_records(b: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let u16_at = |p: &mut usize| {
        let v = u16::from_le_bytes([b[*p], b[*p + 1]]) as usize;
        *p += 2;
        v
    };
    let u32_at = |p: &mut usize| {
        let v = u32::from_le_bytes([b[*p], b[*p + 1], b[*p + 2], b[*p + 3]]) as usize;
        *p += 4;
        v
    };
    // The answer's first line: "QPF1", the version, the JSON keys.
    assert_eq!(&b[..5], b"QPF1\x01");
    let mut p = 5usize;
    let keys = u32_at(&mut p);
    p += keys;
    for _ in 0..3 {
        // queue, leaseId, consumerGroup
        let n = u16_at(&mut p);
        p += n;
    }
    let mut out = Vec::new();
    for _ in 0..u32_at(&mut p) {
        p += 8; // partitionId
        let n = u16_at(&mut p);
        p += n + 8 + 8 + 4; // partition, start, end, deliveryAttempt
        for _ in 0..u32_at(&mut p) {
            p += 8 + 8 + 4; // base_offset, created_at_us, count
            let codec = b[p];
            p += 1;
            let len = u32_at(&mut p);
            out.push((codec, b[p..p + len].to_vec()));
            p += len;
        }
    }
    assert_eq!(p, b.len(), "the whole answer read");
    out
}

/// The transaction ids and the `txn` each payload carries, of a JSON pop answer.
fn txns_and_data(out: &crate::rsm::facade::PopOut) -> Vec<(String, String)> {
    popped(&parse(&out.body))
        .iter()
        .map(|m| {
            (
                m["transactionId"].as_str().unwrap_or_default().to_string(),
                m["data"]["txn"].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

fn pairs(txns: &[&str]) -> Vec<(String, String)> {
    txns.iter()
        .map(|t| (t.to_string(), t.to_string()))
        .collect()
}

/// A facade whose cluster reads catalogue version 8 (headers need it).
async fn open_v8(tag: &str) -> (RaftFacade, PathBuf) {
    let dir = scratch(tag);
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    for _ in 0..400 {
        if facade.cluster_allows(crate::rsm::effect::VERSION_8) {
            return (facade, dir);
        }
        // Any write runs a cycle, and the cycle raises the version.
        let _ = facade
            .push(
                ctx(),
                PushReq {
                    raw: br#"{"items":[{"queue":"warmup","payload":{}}]}"#.to_vec(),
                },
            )
            .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the cluster version never reached 8");
}

/// [`client_group`] whose messages each carry one header.
fn client_group_with_headers(queue: &str, txns: &[&str]) -> (Vec<u8>, Vec<u8>) {
    let block = crate::frames::encode_headers([("kind", "order.paid")]);
    let mut raw = Vec::new();
    for txn in txns {
        let payload = serde_json::json!({"txn": txn, "pad": "x".repeat(600)}).to_string();
        raw.extend_from_slice(&crate::frames::pack_frames(&[crate::frames::FrameIn {
            message_id: crate::util::uuidv7_bytes(),
            txn,
            trace_id: None,
            producer_sub: None,
            payload: payload.as_bytes(),
            encrypted: false,
            headers: Some(&block),
            link: None,
        }]));
    }
    let z = zstd::bulk::compress(&raw, 3).expect("zstd");
    let mut g = Vec::new();
    g.extend_from_slice(&(queue.len() as u16).to_le_bytes());
    g.extend_from_slice(queue.as_bytes());
    g.extend_from_slice(&7u16.to_le_bytes());
    g.extend_from_slice(b"Default");
    g.extend_from_slice(&(txns.len() as u32).to_le_bytes());
    g.extend_from_slice(&(z.len() as u32).to_le_bytes());
    g.extend_from_slice(&z);
    (g, z)
}

/// A framed pop hands stored records out as they are, and a record whose
/// frames carry headers is not one it may hand out: the answer is JSON, with
/// the headers. The record here is the client's own zstd frame, which the
/// broker keeps: it knows from the record's mark, without opening it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_record_the_client_compressed_with_headers_pops_as_json_when_frames_are_asked() {
    let (facade, dir) = open_v8("frames-headers-client").await;
    let (g, _z) = client_group_with_headers("hdr-client", &["h1", "h2"]);
    push_framed(&facade, &[&g]).await;
    let out = pop_framed(&facade, "hdr-client").await;
    assert!(
        out.frames.is_none(),
        "a record with headers is not handed out as stored"
    );
    let msgs = popped(&parse(&out.body));
    assert_eq!(msgs.len(), 2, "{}", out.body);
    for m in &msgs {
        assert_eq!(m["headers"]["kind"], "order.paid", "{}", out.body);
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same for a record the broker compressed itself (a JSON push).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_record_the_broker_compressed_with_headers_pops_as_json_when_frames_are_asked() {
    let (facade, dir) = open_v8("frames-headers-json").await;
    let pad = "x".repeat(600);
    let body = serde_json::json!({"items": [
        {"queue": "hdr-json", "payload": {"pad": pad}, "transactionId": "j1",
         "headers": {"kind": "order.paid"}},
        {"queue": "hdr-json", "payload": {"pad": pad}, "transactionId": "j2",
         "headers": {"kind": "order.paid"}},
    ]});
    let pushed = facade
        .push(
            ctx(),
            PushReq {
                raw: serde_json::to_vec(&body).unwrap(),
            },
        )
        .await
        .expect("push");
    for r in parse(&pushed.body)
        .as_array()
        .expect("one result per message")
    {
        assert_eq!(r["status"], "queued", "{}", pushed.body);
    }
    let out = pop_framed(&facade, "hdr-json").await;
    assert!(
        out.frames.is_none(),
        "a record with headers is not handed out as stored"
    );
    let msgs = popped(&parse(&out.body));
    assert_eq!(msgs.len(), 2, "{}", out.body);
    for m in &msgs {
        assert_eq!(m["headers"]["kind"], "order.paid", "{}", out.body);
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A plain compressed record goes out as stored: the client's own bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_plain_record_the_client_compressed_pops_framed() {
    let dir = scratch("frames-plain-nokey");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let (g, z) = client_group("plain-nokey", &["p1", "p2"]);
    push_framed(&facade, &[&g]).await;
    let out = pop_framed(&facade, "plain-nokey").await;
    let records = framed_records(out.frames.as_deref().expect("a framed answer"));
    assert_eq!(records, vec![(1, z)], "one record: the client's zstd frame");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The framed pop does not open a compressed record to look for a link or
/// headers: the record's mark answers. Only a flag the mark does not answer
/// for (an encrypted message) is read from the frames.
#[test]
fn a_compressed_record_is_not_opened_to_look_for_a_link_or_headers() {
    use crate::frames::{FLAG_ENCRYPTED, FLAG_HEADERS, FLAG_LINK};
    use crate::rsm::facade::real::stored_holds;
    // Not zstd at all: whoever opens it fails, and a failure counts as "holds
    // it". So `false` here means nobody opened it.
    let rec = crate::rsm::qlog::StoredRecord {
        seq: 1,
        pid: 1,
        base_offset: 0,
        count: 1,
        created_at_us: 1,
        zstd: true,
        payload: b"these bytes are not a zstd frame, at all".to_vec(),
    };
    assert!(!stored_holds(&rec, FLAG_LINK | FLAG_HEADERS));
    assert!(stored_holds(&rec, FLAG_ENCRYPTED));
    assert!(stored_holds(
        &rec,
        FLAG_ENCRYPTED | FLAG_LINK | FLAG_HEADERS
    ));
}

/// The key encrypts only the queues that ask for it: a framed push to any
/// other queue is stored as the client compressed it, and a framed pop answers
/// those bytes as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn with_a_key_a_plain_queue_keeps_the_clients_bytes_and_pops_framed() {
    let (facade, dir) = keyed_facade("key-plain").await;
    let (g, z) = client_group("plain-frames", &["p1", "p2"]);
    push_framed(&facade, &[&g]).await;
    let out = pop_framed(&facade, "plain-frames").await;
    let records = framed_records(out.frames.as_deref().expect("a framed answer"));
    assert_eq!(records, vec![(1, z)], "one record: the client's zstd frame");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A queue that encrypts packs the frames again around the encrypted payloads,
/// and a framed pop of it answers JSON, decrypted.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn with_a_key_an_encrypted_queue_pops_json_decrypted_when_frames_are_asked() {
    let (facade, dir) = keyed_facade("key-secret").await;
    set_queue_encryption(&facade, "secret-frames", true).await;
    let (g, _) = client_group("secret-frames", &["s1", "s2"]);
    push_framed(&facade, &[&g]).await;
    let out = pop_framed(&facade, "secret-frames").await;
    assert!(
        out.frames.is_none(),
        "an encrypted message goes out as JSON"
    );
    assert_eq!(txns_and_data(&out), pairs(&["s1", "s2"]), "{}", out.body);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Switching a queue's encryption off leaves its older messages encrypted on
/// disk: an answer that holds one is JSON, decrypted. Once they are consumed,
/// the queue's answers are framed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_queue_whose_encryption_was_switched_off_pops_its_older_messages_as_json() {
    let (facade, dir) = keyed_facade("key-was-secret").await;
    set_queue_encryption(&facade, "was-secret", true).await;
    let (old, _) = client_group("was-secret", &["old"]);
    push_framed(&facade, &[&old]).await;
    set_queue_encryption(&facade, "was-secret", false).await;
    let (new, _) = client_group("was-secret", &["new"]);
    push_framed(&facade, &[&new]).await;

    let out = pop_framed(&facade, "was-secret").await;
    assert!(out.frames.is_none(), "the older message is still encrypted");
    assert_eq!(txns_and_data(&out), pairs(&["old", "new"]), "{}", out.body);

    let (newer, z) = client_group("was-secret", &["newer"]);
    push_framed(&facade, &[&newer]).await;
    let out = pop_framed(&facade, "was-secret").await;
    let records = framed_records(out.frames.as_deref().expect("a framed answer"));
    assert_eq!(records, vec![(1, z)]);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A binary transaction that pushes to an encrypted and a plain queue keeps
/// the client's bytes for the plain queue's group only.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn with_a_key_a_binary_transaction_keeps_the_clients_bytes_for_its_plain_queue() {
    let (facade, dir) = keyed_facade("key-txn").await;
    set_queue_encryption(&facade, "txn-secret", true).await;
    let (secret, _) = client_group("txn-secret", &["s1"]);
    let (plain, z) = client_group("txn-plain", &["p1"]);
    let (status, ok) = txn_raw(
        &facade,
        txn_binary(0, &serde_json::json!({}), &[secret, plain]),
    )
    .await;
    assert_eq!(status, 200, "{ok}");
    assert_eq!(ok["success"], true, "{ok}");

    let out = pop_framed(&facade, "txn-plain").await;
    let records = framed_records(out.frames.as_deref().expect("a framed answer"));
    assert_eq!(records, vec![(1, z)], "the client's zstd frame");
    let out = pop_framed(&facade, "txn-secret").await;
    assert!(
        out.frames.is_none(),
        "an encrypted message goes out as JSON"
    );
    assert_eq!(txns_and_data(&out), pairs(&["s1"]), "{}", out.body);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// One `POST` through the facade: the status and parsed body of an answer, or
/// the code of a rejection (which the HTTP layer renders as a 4xx).
async fn post_api(facade: &RaftFacade, path: &str, body: Value) -> Result<(u16, Value), String> {
    let req = ApiReq {
        method: "POST".to_string(),
        path: path.to_string(),
        query: None,
        body: serde_json::to_vec(&body).unwrap(),
    };
    match facade.api(ctx(), req).await {
        Ok(out) => Ok((out.status, parse(&out.body))),
        Err(crate::rsm::facade::RsmError::Rejected { code, .. }) => Err(code),
        Err(e) => panic!("{path}: {e}"),
    }
}

/// Every page of `POST /streams/v1/state/partitions`, following `next`.
async fn state_partitions_walk(
    facade: &RaftFacade,
    qid: &str,
    limit: Option<u64>,
    untouched_for_ms: Option<i64>,
) -> Vec<Vec<(String, String)>> {
    let mut pages = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let mut body = serde_json::json!({"query_id": qid});
        if let Some(n) = limit {
            body["limit"] = n.into();
        }
        if let Some(ms) = untouched_for_ms {
            body["untouched_for_ms"] = ms.into();
        }
        if let Some(a) = &after {
            body["after"] = a.clone().into();
        }
        let (status, page) = post_api(facade, "/streams/v1/state/partitions", body)
            .await
            .expect("listing");
        assert_eq!(status, 200, "{page}");
        let rows: Vec<(String, String)> = page["partitions"]
            .as_array()
            .expect("partitions")
            .iter()
            .map(|p| {
                assert_eq!(p["queue"], "sp-src", "{p}");
                assert!(p["updated_at"].is_string(), "{p}");
                (
                    p["partition_id"]
                        .as_str()
                        .expect("partition_id")
                        .to_string(),
                    p["partition"].as_str().expect("partition").to_string(),
                )
            })
            .collect();
        pages.push(rows);
        match page["next"].as_str() {
            Some(n) => after = Some(n.to_string()),
            None => return pages,
        }
        assert!(pages.len() < 50, "the walk does not end: {pages:?}");
    }
}

/// `POST /streams/v1/state/partitions` lists the partitions holding a query's
/// state, pages in partition id order (under test a call reads 2 rows before
/// it stops at a partition boundary, so the walks cross pages), and keeps only
/// the partitions whose newest row is old enough when asked to.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stream_state_partitions_lists_pages_and_filters_by_age() {
    let dir = scratch("state-partitions");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");

    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"sp-src","partition":"a","payload":{"n":1}},
                    {"queue":"sp-src","partition":"b","payload":{"n":2}},
                    {"queue":"sp-src","partition":"c","payload":{"n":3}},
                    {"queue":"sp-src","partition":"d","payload":{"n":4}}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let mut pids = std::collections::BTreeMap::new();
    for _ in 0..4 {
        let popped = facade
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "sp-src".into(),
                    group: Some("sp-group".into()),
                    batch: 1,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 1_000,
                    options: crate::rsm::facade::PopOptions {
                        subscription_mode: "all".into(),
                        ..Default::default()
                    },
                },
            )
            .await
            .expect("pop");
        let pop = parse(&popped.body);
        let name = pop["messages"][0]["partition"]
            .as_str()
            .expect("partition")
            .to_string();
        let pid = pop["partitionId"]
            .as_str()
            .expect("partitionId")
            .to_string();
        pids.insert(name, pid);
    }
    assert_eq!(pids.len(), 4, "{pids:?}");
    let pid = |name: &str| pids[name].clone();

    let (status, registered) = post_api(
        &facade,
        "/streams/v1/queries",
        serde_json::json!({"name":"sp","source_queue":"sp-src","config_hash":"sp-1"}),
    )
    .await
    .expect("register");
    assert_eq!(status, 200, "{registered}");
    let qid = registered["query_id"]
        .as_str()
        .expect("query id")
        .to_string();

    // State on a (one row), b (two rows) and d (one row); none on c. No ack:
    // a flush's shape.
    let write = |partition: String, ops: Value| {
        let qid = qid.clone();
        let facade = &facade;
        async move {
            let (status, out) = post_api(
                facade,
                "/streams/v1/cycle",
                serde_json::json!({"query_id": qid, "partition_id": partition,
                    "consumer_group": "sp-group", "state_ops": ops, "push_items": []}),
            )
            .await
            .expect("cycle");
            assert_eq!(status, 200, "{out}");
            assert_eq!(out["success"], true, "{out}");
        }
    };
    write(
        pid("a"),
        serde_json::json!([{"type":"upsert","key":"k1","value":{"n":1}}]),
    )
    .await;
    write(
        pid("b"),
        serde_json::json!([
            {"type":"upsert","key":"k1","value":{"n":1}},
            {"type":"upsert","key":"k2","value":{"n":2}}
        ]),
    )
    .await;
    write(
        pid("d"),
        serde_json::json!([{"type":"upsert","key":"k1","value":{"n":4}}]),
    )
    .await;

    let sorted = |mut v: Vec<(String, String)>| {
        v.sort();
        v
    };
    let a = (pid("a"), "a".to_string());
    let b = (pid("b"), "b".to_string());
    let d = (pid("d"), "d".to_string());

    // All of it, whatever the page size; never a partition twice. Unlimited,
    // the 2-row scan budget still stops the first page after b (4 rows in).
    for limit in [None, Some(1), Some(2), Some(3)] {
        let pages = state_partitions_walk(&facade, &qid, limit, None).await;
        if let Some(n) = limit {
            assert!(pages.iter().all(|p| p.len() <= n as usize), "{pages:?}");
        } else {
            assert_eq!(pages.len(), 2, "the scan budget pages: {pages:?}");
        }
        assert_eq!(
            sorted(pages.concat()),
            sorted(vec![a.clone(), b.clone(), d.clone()]),
            "limit {limit:?}: {pages:?}"
        );
    }

    // Age: a is written again, b is left alone.
    tokio::time::sleep(Duration::from_millis(300)).await;
    write(
        pid("a"),
        serde_json::json!([{"type":"upsert","key":"k1","value":{"n":2}}]),
    )
    .await;
    let pages = state_partitions_walk(&facade, &qid, None, Some(200)).await;
    assert_eq!(
        sorted(pages.concat()),
        sorted(vec![b.clone(), d.clone()]),
        "a was just written: {pages:?}"
    );
    let pages = state_partitions_walk(&facade, &qid, None, Some(60_000)).await;
    assert!(
        pages.concat().is_empty(),
        "nothing is untouched for a minute: {pages:?}"
    );

    // Deleting its rows drops b.
    write(
        pid("b"),
        serde_json::json!([{"type":"delete","key":"k1"},{"type":"delete","key":"k2"}]),
    )
    .await;
    let pages = state_partitions_walk(&facade, &qid, None, None).await;
    assert_eq!(
        sorted(pages.concat()),
        sorted(vec![a.clone(), d.clone()]),
        "{pages:?}"
    );

    // Past the last partition: an empty page.
    let (status, page) = post_api(
        &facade,
        "/streams/v1/state/partitions",
        serde_json::json!({"query_id": qid, "after": u64::MAX.to_string()}),
    )
    .await
    .expect("past the end");
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["partitions"], serde_json::json!([]), "{page}");
    assert!(page["next"].is_null(), "{page}");

    // Refusals.
    let unknown = post_api(
        &facade,
        "/streams/v1/state/partitions",
        serde_json::json!({"query_id": "00000000-0000-7000-8000-000000000000"}),
    )
    .await
    .expect("unknown query answers");
    assert_eq!(unknown.0, 404, "{}", unknown.1);
    for bad in [
        serde_json::json!({}),
        serde_json::json!({"query_id": qid, "after": "x"}),
        serde_json::json!({"query_id": qid, "limit": 0}),
        serde_json::json!({"query_id": qid, "untouched_for_ms": -1}),
    ] {
        let refused = post_api(&facade, "/streams/v1/state/partitions", bad.clone()).await;
        assert_eq!(refused, Err("bad_request".to_string()), "{bad}");
    }

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `POST /streams/v1/claim` (issue #153): an idle partition is leased with an
/// empty batch; a partition someone holds is `busy`, one with messages waiting
/// is `backlog`, an unknown one `missing`. A cycle that acks the claim with
/// `count: 0` closes the window under the lease, keeps the cursor and releases
/// the lease; the same cycle sent again, or one with another lease, is refused
/// whole and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stream_claim_leases_idle_partitions_and_fences_cycles() {
    let dir = scratch("stream-claim");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let push = |raw: &'static [u8]| {
        let facade = &facade;
        async move {
            facade
                .push(ctx(), PushReq { raw: raw.to_vec() })
                .await
                .expect("push");
        }
    };
    push(
        br#"{"items":[
        {"queue":"cl-src","partition":"a","payload":{"n":1}},
        {"queue":"cl-src","partition":"b","payload":{"n":2}},
        {"queue":"cl-src","partition":"c","payload":{"n":3}}
    ]}"#,
    )
    .await;

    let (status, registered) = post_api(
        &facade,
        "/streams/v1/queries",
        serde_json::json!({"name":"cl","source_queue":"cl-src","config_hash":"cl-1"}),
    )
    .await
    .expect("register");
    assert_eq!(status, 200, "{registered}");
    let qid = registered["query_id"]
        .as_str()
        .expect("query id")
        .to_string();

    // One pop per partition, as the stream's group (its default name).
    let mut popped = std::collections::BTreeMap::new();
    for _ in 0..3 {
        let out = facade
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "cl-src".into(),
                    group: Some("streams.cl".into()),
                    batch: 1,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 1_000,
                    options: crate::rsm::facade::PopOptions {
                        subscription_mode: "all".into(),
                        ..Default::default()
                    },
                },
            )
            .await
            .expect("pop");
        let pop = parse(&out.body);
        let name = pop["messages"][0]["partition"]
            .as_str()
            .expect("partition")
            .to_string();
        let pid = pop["partitionId"]
            .as_str()
            .expect("partitionId")
            .to_string();
        let lease = pop["leaseId"].as_str().expect("leaseId").to_string();
        popped.insert(name, (pid, lease));
    }
    let pid = |name: &str| popped[name].0.clone();
    let lease = |name: &str| popped[name].1.clone();

    let cycle = |body: Value| {
        let facade = &facade;
        async move {
            let (status, out) = post_api(facade, "/streams/v1/cycle", body)
                .await
                .expect("cycle");
            assert_eq!(status, 200, "{out}");
            out
        }
    };
    let ack = |lease: String, count: i64| serde_json::json!({"transactionId": "", "leaseId": lease, "status": "completed", "count": count});
    // a: consumed, with an open window. c: consumed, then a new message
    // waits. b: still leased by its pop.
    let out = cycle(
        serde_json::json!({"query_id": qid, "partition_id": pid("a"),
        "consumer_group": "streams.cl", "release_lease": true, "ack": ack(lease("a"), 1),
        "state_ops": [{"type":"upsert","key":"w1","value":{"windowEnd": 1}}]}),
    )
    .await;
    assert_eq!(out["success"], true, "{out}");
    let out = cycle(
        serde_json::json!({"query_id": qid, "partition_id": pid("c"),
        "consumer_group": "streams.cl", "release_lease": true, "ack": ack(lease("c"), 1)}),
    )
    .await;
    assert_eq!(out["success"], true, "{out}");
    push(br#"{"items":[{"queue":"cl-src","partition":"c","payload":{"n":4}}]}"#).await;

    let claim = |pids: Vec<String>, lease_seconds: i64| {
        let facade = &facade;
        let qid = qid.clone();
        async move {
            let (status, out) = post_api(
                facade,
                "/streams/v1/claim",
                serde_json::json!({"query_id": qid, "partition_ids": pids,
                    "lease_seconds": lease_seconds}),
            )
            .await
            .expect("claim");
            assert_eq!(status, 200, "{out}");
            assert_eq!(out["success"], true, "{out}");
            out
        }
    };
    let statuses = |out: &Value| -> Vec<(String, String)> {
        out["partitions"]
            .as_array()
            .expect("partitions")
            .iter()
            .map(|p| {
                (
                    p["partition"].as_str().unwrap_or("").to_string(),
                    p["status"].as_str().expect("status").to_string(),
                )
            })
            .collect()
    };

    let out = claim(vec![pid("a"), pid("b"), pid("c"), "999999".into()], 30).await;
    assert_eq!(
        statuses(&out),
        vec![
            ("a".to_string(), "claimed".to_string()),
            ("b".to_string(), "busy".to_string()),
            ("c".to_string(), "backlog".to_string()),
            ("".to_string(), "missing".to_string()),
        ],
        "{out}"
    );
    let now_ms = out["now_ms"].as_i64().expect("now_ms");
    assert!(now_ms > 1_700_000_000_000, "{out}");
    let claimed = out["lease_id"].as_str().expect("lease_id").to_string();
    assert_eq!(
        out["partitions"][0]["lease_expires_at"].is_string(),
        true,
        "{out}"
    );

    // Claimed once is busy for everyone else, this caller included.
    let out = claim(vec![pid("a")], 30).await;
    assert_eq!(
        statuses(&out),
        vec![("a".to_string(), "busy".to_string())],
        "{out}"
    );

    let state_rows = |partition: String| {
        let facade = &facade;
        let qid = qid.clone();
        async move {
            let (status, out) = post_api(
                facade,
                "/streams/v1/state/get",
                serde_json::json!({"query_id": qid, "partition_id": partition}),
            )
            .await
            .expect("state get");
            assert_eq!(status, 200, "{out}");
            out["rows"].as_array().expect("rows").len()
        }
    };
    let close = |lease: String| {
        serde_json::json!({"query_id": qid, "partition_id": pid("a"),
            "consumer_group": "streams.cl", "release_lease": true, "ack": ack(lease, 0),
            "state_ops": [{"type":"delete","key":"w1"}],
            "push_items": [{"queue":"cl-sink","partition":"a","payload":{"closed":"w1"}}]})
    };

    // Another lease (b's, a pop's) cannot close a's window.
    let out = cycle(close(lease("b"))).await;
    assert_eq!(out["success"], false, "{out}");
    assert_eq!(out["reason"], "bad_lease", "{out}");
    assert_eq!(state_rows(pid("a")).await, 1);

    // The claim's lease closes it: state gone, result pushed, cursor kept.
    let out = cycle(close(claimed.clone())).await;
    assert_eq!(out["success"], true, "{out}");
    assert_eq!(out["ack_result"]["count"], 0, "{out}");
    assert_eq!(out["ack_result"]["lease_released"], true, "{out}");
    assert_eq!(state_rows(pid("a")).await, 0);

    // The same close again (an SDK retry after a lost answer) is refused:
    // the first one released the lease. Nothing is pushed twice.
    let out = cycle(close(claimed.clone())).await;
    assert_eq!(out["success"], false, "{out}");
    assert_eq!(out["reason"], "bad_lease", "{out}");
    let sink = facade
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "cl-sink".into(),
                group: Some("check".into()),
                batch: 10,
                auto_ack: true,
                wait: false,
                timeout_ms: 1_000,
                options: crate::rsm::facade::PopOptions {
                    subscription_mode: "all".into(),
                    ..Default::default()
                },
            },
        )
        .await
        .expect("sink pop");
    let sink = parse(&sink.body);
    assert_eq!(sink["messages"].as_array().map(Vec::len), Some(1), "{sink}");

    // Released: claimable again. The cursor did not move, so a's next message
    // is backlog for the group, not skipped.
    let out = claim(vec![pid("a")], 1).await;
    assert_eq!(
        statuses(&out),
        vec![("a".to_string(), "claimed".to_string())],
        "{out}"
    );
    // A lease that ran out holds nothing.
    tokio::time::sleep(std::time::Duration::from_millis(1_300)).await;
    let out = claim(vec![pid("a")], 30).await;
    assert_eq!(
        statuses(&out),
        vec![("a".to_string(), "claimed".to_string())],
        "{out}"
    );
    let expired = cycle(close(claimed.clone())).await;
    assert_eq!(expired["success"], false, "{expired}");
    let renewed = out["lease_id"].as_str().expect("lease_id").to_string();
    let out = cycle(
        serde_json::json!({"query_id": qid, "partition_id": pid("a"),
        "consumer_group": "streams.cl", "release_lease": true, "ack": ack(renewed, 0)}),
    )
    .await;
    assert_eq!(out["success"], true, "{out}");
    push(br#"{"items":[{"queue":"cl-src","partition":"a","payload":{"n":5}}]}"#).await;
    let out = claim(vec![pid("a")], 30).await;
    assert_eq!(
        statuses(&out),
        vec![("a".to_string(), "backlog".to_string())],
        "{out}"
    );

    // A partition the group never read holds no lease: a cycle that names one
    // there is refused instead of committing its state with no lease (it used
    // to skip the ack and commit the rest).
    push(br#"{"items":[{"queue":"cl-src","partition":"d","payload":{"n":6}}]}"#).await;
    // d's id, from a separate group's pops (one partition per pop).
    let mut d_pid = None;
    for _ in 0..8 {
        let pop = facade
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "cl-src".into(),
                    group: Some("finder".into()),
                    batch: 10,
                    auto_ack: true,
                    wait: false,
                    timeout_ms: 1_000,
                    options: crate::rsm::facade::PopOptions {
                        subscription_mode: "all".into(),
                        ..Default::default()
                    },
                },
            )
            .await
            .expect("finder pop");
        let pop = parse(&pop.body);
        if pop["messages"][0]["partition"] == "d" {
            d_pid = pop["partitionId"].as_str().map(str::to_string);
            break;
        }
    }
    let d_pid = d_pid.expect("d's id");
    let out = cycle(serde_json::json!({"query_id": qid, "partition_id": d_pid,
        "consumer_group": "streams.cl", "release_lease": true, "ack": ack("not-a-lease".into(), 1),
        "state_ops": [{"type":"upsert","key":"w9","value":{"n":1}}]}))
    .await;
    assert_eq!(out["success"], false, "{out}");
    assert_eq!(out["reason"], "bad_lease", "{out}");
    assert_eq!(state_rows(d_pid).await, 0);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `GET /streams/v1/queries` lists the tenant's streams by name, each with its
/// source, sink and what its state holds: partitions, windows (rows whose
/// document has a `windowEnd`), and the windows past their end by five
/// minutes that never closed. Under test one call reads 5 state rows in all,
/// so the second query's counts come back as a floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stream_queries_list_counts_windows_and_overdue() {
    let dir = scratch("streams-list");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let call = |method: &str, path: &str, body: Value| ApiReq {
        method: method.to_string(),
        path: path.to_string(),
        query: None,
        body: if body.is_null() {
            Vec::new()
        } else {
            serde_json::to_vec(&body).unwrap()
        },
    };

    // Nothing registered: an empty list, not an error.
    let empty = facade
        .api(ctx(), call("GET", "/streams/v1/queries", Value::Null))
        .await
        .expect("list");
    assert_eq!(empty.status, 200, "{}", empty.body);
    let empty = parse(&empty.body);
    assert_eq!(empty["queries"], serde_json::json!([]), "{empty}");
    assert_eq!(empty["overdue_after_ms"], 300_000, "{empty}");

    facade
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"sl-src","partition":"a","payload":{"n":1}},
                    {"queue":"sl-src","partition":"b","payload":{"n":2}}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push");
    let mut pids = Vec::new();
    for _ in 0..2 {
        let popped = facade
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "sl-src".into(),
                    group: Some("streams.totals".into()),
                    batch: 1,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 1_000,
                    options: crate::rsm::facade::PopOptions {
                        subscription_mode: "all".into(),
                        ..Default::default()
                    },
                },
            )
            .await
            .expect("pop");
        let pop = parse(&popped.body);
        pids.push(
            pop["partitionId"]
                .as_str()
                .expect("partitionId")
                .to_string(),
        );
    }

    let register = |name: &'static str, sink: Option<&'static str>| {
        let facade = &facade;
        async move {
            let mut body =
                serde_json::json!({"name": name, "source_queue": "sl-src", "config_hash": "h1"});
            if let Some(s) = sink {
                body["sink_queue"] = s.into();
            }
            let (status, out) = post_api(facade, "/streams/v1/queries", body)
                .await
                .expect("register");
            assert_eq!(status, 200, "{out}");
            out["query_id"].as_str().expect("query id").to_string()
        }
    };
    let totals = register("totals", Some("sl-out")).await;
    let audit = register("audit", None).await;

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let write = |qid: String, partition: String, ops: Value| {
        let facade = &facade;
        async move {
            let (status, out) = post_api(
                facade,
                "/streams/v1/cycle",
                serde_json::json!({"query_id": qid, "partition_id": partition,
                    "consumer_group": "streams.totals", "state_ops": ops, "push_items": []}),
            )
            .await
            .expect("cycle");
            assert_eq!(status, 200, "{out}");
        }
    };
    // "audit" (listed first, by name): one window ended an hour ago (overdue)
    // and one ends in a minute, on partition a; a plain row on b.
    write(
        audit.clone(),
        pids[0].clone(),
        serde_json::json!([
            {"type":"upsert","key":"w-old","value":{"windowEnd": now_ms - 3_600_000}},
            {"type":"upsert","key":"w-new","value":{"windowEnd": now_ms + 60_000}}
        ]),
    )
    .await;
    write(
        audit.clone(),
        pids[1].clone(),
        serde_json::json!([{"type":"upsert","key":"seen","value":{"n":1}}]),
    )
    .await;
    // "totals": three windows on a, which the 5-row budget cuts after two.
    write(
        totals.clone(),
        pids[0].clone(),
        serde_json::json!([
            {"type":"upsert","key":"w1","value":{"windowEnd": now_ms + 1}},
            {"type":"upsert","key":"w2","value":{"windowEnd": now_ms + 2}},
            {"type":"upsert","key":"w3","value":{"windowEnd": now_ms + 3}}
        ]),
    )
    .await;

    let listed = facade
        .api(ctx(), call("GET", "/streams/v1/queries", Value::Null))
        .await
        .expect("list");
    assert_eq!(listed.status, 200, "{}", listed.body);
    let listed = parse(&listed.body);
    let q = listed["queries"].as_array().expect("queries");
    assert_eq!(q.len(), 2, "{listed}");

    assert_eq!(q[0]["name"], "audit", "{listed}");
    assert_eq!(q[0]["query_id"], audit.as_str(), "{listed}");
    assert_eq!(q[0]["source_queue"], "sl-src", "{listed}");
    assert_eq!(q[0]["sink_queue"], Value::Null, "{listed}");
    assert_eq!(q[0]["config_hash"], "h1", "{listed}");
    assert!(
        q[0]["created_at"].is_string() && q[0]["updated_at"].is_string(),
        "{listed}"
    );
    let s = &q[0]["state"];
    assert_eq!(s["partitions"], 2, "{listed}");
    assert_eq!(s["rows"], 3, "{listed}");
    assert_eq!(s["windows"], 2, "{listed}");
    assert_eq!(s["overdue"], 1, "{listed}");
    assert!(s["oldest_overdue_end"].is_string(), "{listed}");
    assert!(s["newest_write"].is_string(), "{listed}");
    assert_eq!(s["exact"], true, "{listed}");

    assert_eq!(q[1]["name"], "totals", "{listed}");
    assert_eq!(q[1]["sink_queue"], "sl-out", "{listed}");
    let s = &q[1]["state"];
    assert_eq!(s["rows"], 2, "the budget of 5 left 2 rows for it: {listed}");
    assert_eq!(s["windows"], 2, "{listed}");
    assert_eq!(s["overdue"], 0, "{listed}");
    assert_eq!(s["oldest_overdue_end"], Value::Null, "{listed}");
    assert_eq!(s["exact"], false, "{listed}");

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `queen_process_transactions_total{outcome}` is read off the answer, never
/// its body: a commit, a rollback verdict (HTTP 200, `success:false`) and a
/// body the wire refuses (HTTP 400) each say which they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_transaction_answer_says_whether_it_committed() {
    use crate::metrics::TxnOutcome;
    use crate::rsm::facade::{TxnOut, TxnReq};
    let dir = scratch("txn-outcome");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    let send = |body: Value| TxnReq {
        raw: body.to_string().into_bytes(),
    };

    let ok = facade
        .transaction(
            ctx(),
            send(serde_json::json!({
                "operations": [{"type": "push", "items": [
                    {"queue": "outcome-q", "payload": {"a": 1}, "transactionId": "outcome-1"}
                ]}]
            })),
        )
        .await;
    let body = parse(&ok.as_ref().expect("commit").body);
    assert_eq!(body["success"], true, "{body}");
    assert_eq!(TxnOut::outcome_of(&ok), TxnOutcome::Committed, "{body}");

    let lost = facade
        .transaction(
            ctx(),
            send(serde_json::json!({
                "operations": [{"type": "push", "items": [
                    {"queue": "outcome-q", "payload": {"a": 2}, "transactionId": "outcome-2"}
                ]}],
                "kv": [{"op": "put", "ns": "outcome", "key": "k", "value": 1, "ttlSeconds": 600,
                        "expect": 999999, "required": true}]
            })),
        )
        .await;
    let body = parse(&lost.as_ref().expect("rollback verdict").body);
    assert_eq!(body["reason"], "kv_precondition", "{body}");
    assert_eq!(lost.as_ref().map(|o| o.status).ok(), Some(200));
    assert_eq!(TxnOut::outcome_of(&lost), TxnOutcome::RolledBack, "{body}");

    let refused = facade
        .transaction(
            ctx(),
            send(serde_json::json!({"operations": [{"type": "kv"}]})),
        )
        .await;
    let out = refused.as_ref().expect("refused body");
    assert_eq!(out.status, 400, "{}", out.body);
    assert_eq!(TxnOut::outcome_of(&refused), TxnOutcome::Refused);

    let gone: Result<TxnOut, ()> = Err(());
    assert_eq!(TxnOut::outcome_of(&gone), TxnOutcome::Error);

    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 2.12 (fix C): a queue or group name whose store key cannot fit is a
/// client's mistake, answered `413 name_too_long` (naming the field and the
/// room names have, as a pop of such a name always was) BEFORE any store
/// read. Measured on 2.11: a push or a
/// transaction to a 70 KB queue name, on a node that encrypts, answered
/// `500 internal` ("queue encryption read: store: queues key of 70040 B
/// exceeds the 511 B limit"), and a transaction's ack of a 70 KB group `500`
/// ("ack resolve read: ... cursors key"). Names at the limit still work.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_name_too_long_for_the_store_answers_413_before_any_read() {
    let dir = scratch("name-too-long");
    let mut facade = RaftFacade::open(&build_ctx(&dir)).expect("open facade");
    facade.set_encryption_for_test(crate::encryption::Encryption::for_test([7; 32]));
    let too_long = |e: crate::rsm::facade::RsmError, field: &str| {
        let text = e.to_string();
        assert!(
            matches!(&e, crate::rsm::facade::RsmError::NameTooLong { .. }),
            "{e:?}"
        );
        assert_eq!(e.code(), "name_too_long");
        assert_eq!(
            crate::handlers::raft::err_response(e).status(),
            axum::http::StatusCode::PAYLOAD_TOO_LARGE
        );
        assert!(text.contains(field), "{text}");
        assert!(
            text.contains(&crate::rsm::facade::NAME_BUDGET_BYTES.to_string()),
            "{text}"
        );
    };
    let push = |queue: &str| PushReq {
        raw: serde_json::to_vec(&serde_json::json!({
            "items":[{"queue":queue,"partition":"p","payload":{"n":1}}]
        }))
        .unwrap(),
    };
    let txn = |op: Value| crate::rsm::facade::TxnReq {
        raw: serde_json::to_vec(&serde_json::json!({ "operations": [op] })).unwrap(),
    };
    for long in ["q".repeat(70_000), "q".repeat(600), "é".repeat(300)] {
        // Push.
        let e = facade.push(ctx(), push(&long)).await.expect_err("refused");
        too_long(e, "queue");
        // Transaction: a push operation, and an ack of a group.
        let e = facade
            .transaction(
                ctx(),
                txn(serde_json::json!({
                    "type":"push","items":[{"queue":long,"partition":"p","payload":{"n":1}}]
                })),
            )
            .await
            .expect_err("refused");
        too_long(e, "queue");
        let e = facade
            .transaction(
                ctx(),
                txn(serde_json::json!({
                    "type":"ack","transactionId":"t","partitionId":"1",
                    "consumerGroup":long,"status":"completed"
                })),
            )
            .await
            .expect_err("refused");
        too_long(e, "group");
        // Ack, the route's group.
        let e = facade
            .ack(
                ctx(),
                crate::rsm::facade::AckReq {
                    queue: None,
                    group: long.clone(),
                    raw: br#"{"transactionId":"t","partitionId":"1","status":"completed"}"#
                        .to_vec(),
                },
            )
            .await
            .expect_err("refused");
        too_long(e, "group");
    }
    // At the limit: the tenant, the queue and the partition fill the room.
    let room = crate::rsm::facade::NAME_BUDGET_BYTES - crate::config::DEFAULT_TENANT.len() - 1;
    let at_limit = "q".repeat(room);
    let out = facade
        .push(ctx(), push(&at_limit))
        .await
        .expect("a name at the limit is pushed");
    assert!(out.body.contains("queued"), "{}", out.body);
    facade.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A facade's shutdown closes its store at once. 2.12's write gate held the
/// store and the trace store (its map-use probe), so every shutdown waited out
/// its 5 s grace before it let go: a test cluster's nodes stopped 5 s apart,
/// and the server's unit suite ran four times longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_shutdown_closes_the_store_without_waiting_out_its_grace() {
    let dir = scratch("shutdown-at-once");
    let facade = RaftFacade::open(&build_ctx(&dir)).expect("open");
    let t0 = std::time::Instant::now();
    facade.shutdown().await;
    let took = t0.elapsed();
    assert!(took < Duration::from_secs(2), "the shutdown took {took:?}");
    // The same directory opens again in this process: the store was closed.
    RaftFacade::open(&build_ctx(&dir))
        .expect("reopen")
        .shutdown()
        .await;
    let _ = std::fs::remove_dir_all(&dir);
}
