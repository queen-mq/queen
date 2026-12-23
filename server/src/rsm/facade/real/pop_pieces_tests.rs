//! 2.12 READS R1: a pop's answer in pieces, against the 2.11 render.
//!
//! `render_pop_body_211` below is the 2.11 render, kept as it was but for its
//! branch that read the old segment files: the answers in pieces must be the
//! same bytes, at every piece size.

use super::*;
use crate::membudget::ByteBudget;
use crate::rsm::facade::pop_stream::{Budget, Sink};
use crate::rsm::facade::{Deadline, PopReq, PushReq, ReqCtx, Rsm, RsmBuildCtx};

/// Render the pop wire body from the resolved partition infos.
#[allow(clippy::too_many_arguments)]
fn render_pop_body_211(
    store: &HeedStore,
    ql: &QLogReader,
    encryption: &crate::encryption::Encryption,
    tenant: &str,
    top_queue: &str,
    group: &str,
    worker: &str,
    auto_ack: bool,
    claims: &[PopClaim],
    infos: &std::collections::HashMap<Pid, PartInfo>,
) -> Result<PopOut, String> {
    let lease_id = if auto_ack || claims.is_empty() {
        ""
    } else {
        worker
    };
    let (first_name, first_pid) = claims
        .first()
        .map(|c| {
            (
                infos.get(&c.pid).map(|i| i.name.as_str()).unwrap_or(""),
                c.pid.to_string(),
            )
        })
        .unwrap_or(("", String::new()));

    // A filtered group's pop reads its hidden queue: the client sees the
    // queue it named.
    let top_queue = crate::rsm::route::shown_name(top_queue);
    let mut retained = crate::rsm::route::link::retained_from(store);
    let mut out = String::with_capacity(256 + top_queue.len());
    out.push_str("{\"success\":true,\"queue\":\"");
    crate::util::json_escape_into(&mut out, top_queue);
    out.push_str("\",\"partition\":\"");
    crate::util::json_escape_into(&mut out, first_name);
    out.push_str("\",\"partitionId\":\"");
    crate::util::json_escape_into(&mut out, &first_pid);
    out.push_str("\",\"leaseId\":\"");
    crate::util::json_escape_into(&mut out, lease_id);
    out.push_str("\",\"consumerGroup\":\"");
    crate::util::json_escape_into(&mut out, group);
    out.push_str("\",\"messages\":[");

    let mut count = 0usize;
    // Dashboard: per queue (messages, Σ lag ms, max lag ms), lag = delivery −
    // creation.
    let now_ms = wall_micros() / 1000;
    let mut per_q: std::collections::HashMap<&str, (u64, u64, u64)> =
        std::collections::HashMap::new();
    // The claim weighs messages by their `txns` rows and stops at
    // `QUEEN_POP_MAX_BYTES`; messages it could not weigh (read from the
    // queue log, older rows) are stopped here, at twice that, so an estimate
    // that came out a little low does not cut a batch. What is not rendered
    // stays under the lease and comes back when it expires, as a message
    // missing on disk does; an ack names only what went out. An auto-ack
    // claim has moved its cursor already: it is rendered whole.
    let backstop = crate::frames::pop_max_bytes().saturating_mul(2);
    'claims: for claim in claims {
        let Some(info) = infos.get(&claim.pid) else {
            continue;
        };
        let attempt = claim.delivery_attempt.max(1);
        let partition_id = claim.pid.to_string();
        // The claimed offsets are all committed (the claim came from a committed
        // plan), and a record is in its queue's log BEFORE the store commit that
        // made it committed, so it is always present — a `None` here is a
        // genuine gap.
        let qid = QLogReader::queue_id_of(tenant, &info.queue);
        let mut off = claim.start_offset;
        // DIAG (render gaps): one bounded wait per claim for a missing record.
        let mut waited = false;
        // The log file the claim's last record was read from: its next one
        // is looked for there first.
        let mut file_hint: Option<u64> = None;
        while off <= claim.end_offset {
            // The payload bytes, from the queue log.
            let popped: Option<(u64, i64, u32, Vec<u8>)> = match ql.read_owned_hinted(
                qid,
                claim.pid,
                off,
                &mut file_hint,
            ) {
                Ok(Some(r)) => Some((r.base_offset, r.created_at_us, r.count, r.payload)),
                Ok(None) if !waited => {
                    waited = true;
                    use crate::rsm::dbgctr::{inc, C};
                    inc(&C.render_gap_claims, 1);
                    let before = ql.describe(qid, claim.pid, off);
                    let mut got = None;
                    for _ in 0..50 {
                        std::thread::sleep(std::time::Duration::from_millis(1));
                        if let Ok(Some(r)) = ql.read_owned(qid, claim.pid, off) {
                            got = Some(r);
                            break;
                        }
                    }
                    static LOGGED: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(0);
                    if LOGGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 40 {
                        // Through the logger, not `eprintln!`: that
                        // macro panics when stderr cannot be written.
                        tracing::warn!(
                            target: "pop",
                            "RENDER_GAP pid={} off={off} claim={}..={} attempt={} recovered={} | {before} || after: {}",
                            claim.pid,
                            claim.start_offset,
                            claim.end_offset,
                            claim.delivery_attempt,
                            got.is_some(),
                            ql.describe(qid, claim.pid, off)
                        );
                    }
                    match got {
                        Some(r) => {
                            inc(&C.render_gap_recovered, 1);
                            Some((r.base_offset, r.created_at_us, r.count, r.payload))
                        }
                        None => None,
                    }
                }
                Ok(None) => None,
                Err(e) => {
                    return Err(format!(
                        "read pop payload (qlog) at pid {} off {off}: {e}",
                        claim.pid
                    ))
                }
            };
            let (base, created_at_us, frame_count, blob) = match popped {
                Some(t) => t,
                // Retention removed it after the claim (gone by policy), or
                // the claim is an auto-ack one: its cursor already moved past
                // the whole claim and no lease brings anything back, so
                // stopping here would lose every message after this one.
                None if off < info.log_start || auto_ack => {
                    crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_gap_offsets, 1);
                    off += 1;
                    continue;
                }
                None => {
                    // A record that must be here is not. Deliver what came
                    // before it and nothing past it: an ack is implicit up to
                    // the highest offset it names, so a later message's ack
                    // would complete this one too — a message its consumer
                    // never saw, lost. Left under the lease, it comes back
                    // when the lease expires (and this line says why).
                    crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_gap_truncated, 1);
                    static TRUNC_LOGGED: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(0);
                    if TRUNC_LOGGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 100 {
                        tracing::warn!(
                            target: "rsm",
                            pid = claim.pid,
                            offset = off,
                            claim_start = claim.start_offset,
                            claim_end = claim.end_offset,
                            log_start = info.log_start,
                            "pop render: a claimed message is not readable here; the delivery stops before it"
                        );
                    }
                    break;
                }
            };
            let seg_created = iso_from_us(created_at_us);
            // A reading queue's links, read through to their messages.
            let blob = crate::rsm::route::link::resolve(ql, blob, &mut retained);
            let frames = unpack_frames_ref(&blob);
            if let Some(frames) = frames {
                for (i, fr) in frames.iter().enumerate() {
                    let msg_off = base + i as u64;
                    if msg_off < off || msg_off < claim.start_offset || msg_off > claim.end_offset {
                        continue;
                    }
                    // A link whose message its source no longer keeps: gone,
                    // as a message past its TTL. The next ack (or the
                    // reader's own retention) moves the cursor past it.
                    if fr.is_link() {
                        continue;
                    }
                    if count > 0 && !auto_ack && out.len() >= backstop {
                        crate::rsm::dbgctr::inc(&crate::rsm::dbgctr::C.render_gap_truncated, 1);
                        break 'claims;
                    }
                    if count > 0 {
                        out.push(',');
                    }
                    out.push_str("{\"id\":\"");
                    crate::frames::uuid_hex_into(&mut out, &fr.message_id);
                    out.push_str("\",\"transactionId\":\"");
                    crate::util::json_escape_into(&mut out, fr.txn);
                    out.push_str("\",\"traceId\":");
                    match &fr.trace_id {
                        Some(t) => {
                            out.push('"');
                            crate::frames::uuid_hex_into(&mut out, t);
                            out.push('"');
                        }
                        None => out.push_str("null"),
                    }
                    out.push_str(",\"data\":");
                    let decrypted = fr
                        .encrypted
                        .then(|| encryption.decrypt_payload_bytes(fr.payload))
                        .flatten();
                    let payload = decrypted.as_deref().unwrap_or(fr.payload);
                    if payload.is_empty() {
                        out.push_str("null");
                    } else {
                        push_utf8(&mut out, payload);
                    }
                    out.push_str(",\"producerSub\":");
                    match &fr.producer_sub {
                        Some(ps) => {
                            out.push('"');
                            crate::util::json_escape_into(&mut out, ps);
                            out.push('"');
                        }
                        None => out.push_str("null"),
                    }
                    if let Some(h) = fr.headers {
                        out.push_str(",\"headers\":");
                        crate::frames::headers_json_into(&mut out, h);
                    }
                    out.push_str(",\"createdAt\":\"");
                    out.push_str(&seg_created);
                    out.push_str("\",\"partitionId\":\"");
                    crate::util::json_escape_into(&mut out, &partition_id);
                    out.push_str("\",\"partition\":\"");
                    crate::util::json_escape_into(&mut out, &info.name);
                    out.push_str("\",\"leaseId\":\"");
                    crate::util::json_escape_into(&mut out, lease_id);
                    out.push_str("\",\"consumerGroup\":\"");
                    crate::util::json_escape_into(&mut out, group);
                    out.push_str("\",\"deliveryAttempt\":");
                    out.push_str(&attempt.to_string());
                    out.push_str(",\"offset\":");
                    out.push_str(&msg_off.to_string());
                    out.push('}');
                    count += 1;
                    let lag_ms = (now_ms - created_at_us / 1000).max(0) as u64;
                    let e = per_q.entry(info.queue.as_str()).or_insert((0, 0, 0));
                    e.0 += 1;
                    e.1 += lag_ms;
                    e.2 = e.2.max(lag_ms);
                }
            }
            // Advance past this whole segment; a claim range is a run of segments.
            off = base + frame_count as u64;
        }
        // silence the unused warning on info.queue (kept for a future
        // per-partition top-level queue on discovery).
        let _ = &info.queue;
    }

    out.push_str("],\"partitionsClaimed\":");
    out.push_str(&claims.len().to_string());
    out.push('}');
    // Dashboard counters (data.rs ≈1247): the pop request and its messages;
    // per queue its messages and lag, or an empty pop; autoAck is an ack.
    if let Some(m) = crate::metrics::global() {
        m.pop.record_request(count);
        if count == 0 && !top_queue.is_empty() {
            m.per_queue.add_pop_empty(tenant, top_queue);
        }
        for (q, (n, sum, max)) in &per_q {
            m.per_queue.add_pop(tenant, q, *n);
            m.per_queue.add_pop_lag(tenant, q, *sum, *max, *n);
            if auto_ack {
                m.per_queue.add_ack(tenant, q, *n, 0);
            }
        }
        if auto_ack && count > 0 {
            m.ack.record_request(count);
            m.ack_success
                .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
        }
    }
    Ok(PopOut {
        body: out,
        empty: count == 0,
        conflation: false,
        conflation_conflict: false,
        filtered: false,
        frames: None,
        permit: None,
        stream: None,
    })
}

static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn open(tag: &str) -> (RaftFacade, std::path::PathBuf) {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-pop-pieces-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let f = RaftFacade::open(&RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    })
    .expect("open facade");
    (f, dir)
}

fn ctx(secs: u64) -> ReqCtx {
    ReqCtx::new(
        crate::config::DEFAULT_TENANT,
        Deadline::after(Duration::from_secs(secs)),
    )
}

/// `n` messages of about `size` bytes each to `queue`/`p1`, some with
/// escapes in their ids and payloads (the estimate's blind spot).
async fn push_n(f: &RaftFacade, queue: &str, n: usize, size: usize) {
    let mut done = 0;
    while done < n {
        let take = (n - done).min(100);
        let mut items = Vec::new();
        for i in done..done + take {
            let pad: String = std::iter::repeat_n('x', size + (i % 7) * 13).collect();
            let txn = if i % 5 == 0 {
                format!("t\\\"{i}\\\"")
            } else {
                format!("t{i}")
            };
            items.push(format!(
                r#"{{"queue":"{queue}","partition":"p1","payload":{{"i":{i},"s":"a\"b\\n{pad}"}},"transactionId":"{txn}"}}"#
            ));
        }
        let raw = format!(r#"{{"items":[{}]}}"#, items.join(",")).into_bytes();
        let out = f.push(ctx(10), PushReq { raw }).await.expect("push");
        assert!(out.body.contains("queued"), "{}", out.body);
        done += take;
    }
}

/// One claim over offsets `0..n` of `queue`/`p1`, and its partition info.
fn claims_of(
    f: &RaftFacade,
    queue: &str,
    n: u64,
) -> (Vec<PopClaim>, std::collections::HashMap<Pid, PartInfo>) {
    let tenant = crate::config::DEFAULT_TENANT;
    let pid = f
        .store
        .read(|r| r.pid_of(tenant, queue, "p1"))
        .expect("read")
        .expect("the partition");
    let claims = vec![PopClaim {
        pid,
        start_offset: 0,
        end_offset: n - 1,
        worker: "w-1".into(),
        lease_expires_at_us: Some(i64::MAX),
        delivery_attempt: 1,
        conflated: false,
    }];
    let mut infos = std::collections::HashMap::new();
    render_part_infos(&f.store, &claims, &mut infos).expect("infos");
    (claims, infos)
}

fn old_answer(
    f: &RaftFacade,
    queue: &str,
    claims: &[PopClaim],
    infos: &std::collections::HashMap<Pid, PartInfo>,
    echo: &PopEcho,
) -> String {
    let mut out = render_pop_body_211(
        &f.store,
        &f.reader,
        &f.encryption,
        crate::config::DEFAULT_TENANT,
        queue,
        "__QUEUE_MODE__",
        "w-1",
        false,
        claims,
        infos,
    )
    .expect("2.11 render")
    .body;
    // The 2.11 echoes, in their order, as `answer_pop` and `pop_wildcard`
    // applied them to the finished body.
    if echo.conflation || echo.conflict {
        out.pop();
        if echo.conflation {
            out.push_str(",\"conflation\":true");
        }
        if echo.conflict {
            out.push_str(",\"conflationConflict\":true");
        }
        out.push('}');
    }
    if let Some(p) = echo.plan {
        super::super::autopilot::echo(&mut out, p);
    }
    if echo.filtered {
        out.pop();
        out.push_str(",\"filtered\":true}");
    }
    out
}

/// The answer through a sink of `piece` bytes, as the route gets it: the
/// whole body, whether it came in one buffer, and the budget's state.
async fn new_answer(
    f: &RaftFacade,
    queue: &str,
    claims: &[PopClaim],
    infos: &std::collections::HashMap<Pid, PartInfo>,
    echo: PopEcho,
    budget: &ByteBudget,
    piece: usize,
) -> (Vec<u8>, bool) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let store = f.store.clone();
    let reader = f.reader.clone();
    let enc = f.encryption.clone();
    let (claims, infos) = (claims.to_vec(), clone_infos(infos));
    let queue = queue.to_string();
    let budget = budget.clone();
    tokio::task::spawn_blocking(move || {
        let mut sink = Sink::pieces(
            budget,
            piece,
            false,
            Deadline::after(Duration::from_secs(10)),
            POP_ANSWER_MARGIN,
            tx,
        );
        sink.flags = echo.flags();
        let res = render_pop_body(
            &store,
            &reader,
            &enc,
            crate::config::DEFAULT_TENANT,
            &queue,
            "__QUEUE_MODE__",
            "w-1",
            false,
            &claims,
            &infos,
            &echo,
            &mut sink,
        );
        let (left, hand_back) = sink.finish(res);
        assert!(left.is_none(), "the head went on its channel");
        assert!(!hand_back);
    });
    let out = rx.await.expect("a head").expect("an answer");
    match out.stream {
        Some(s) => (s.collect().await.expect("a whole stream"), false),
        None => {
            assert!(
                out.permit.is_none()
                    || out.body.len() >= crate::rsm::facade::pop_stream::FREE_BYTES
            );
            (out.body.into_bytes(), true)
        }
    }
}

fn clone_infos(
    infos: &std::collections::HashMap<Pid, PartInfo>,
) -> std::collections::HashMap<Pid, PartInfo> {
    infos
        .iter()
        .map(|(k, i)| {
            (
                *k,
                PartInfo {
                    name: i.name.clone(),
                    queue: i.queue.clone(),
                    log_start: i.log_start,
                },
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pieces_are_the_2_11_bytes_at_every_piece_size() {
    let (f, dir) = open("bytes");
    push_n(&f, "q", 300, 3000).await;
    let (claims, infos) = claims_of(&f, "q", 300);
    let budget = ByteBudget::new("t", 64 << 20);
    let echoes = [
        PopEcho::default(),
        PopEcho {
            conflation: true,
            conflict: true,
            plan: Some(super::super::autopilot::Plan {
                partitions: 2,
                batch: 5,
            }),
            filtered: true,
        },
    ];
    for echo in echoes {
        let want = old_answer(&f, "q", &claims, &infos, &echo);
        assert!(want.len() > 900_000, "a large answer: {}", want.len());
        serde_json::from_str::<serde_json::Value>(&want).expect("2.11's JSON");
        for piece in [1024usize, 64 * 1024, 4 << 20] {
            let (got, whole) = new_answer(&f, "q", &claims, &infos, echo, &budget, piece).await;
            assert_eq!(whole, piece == 4 << 20, "one buffer only when it fits");
            assert!(got == want.as_bytes(), "piece {piece}: the bytes differ");
            assert_eq!(
                budget.stats().held_bytes,
                0,
                "piece {piece}: the budget is back"
            );
        }
    }
    // An empty answer, with and without the echoes.
    for echo in echoes {
        let none: Vec<PopClaim> = Vec::new();
        let want = old_answer(&f, "q", &none, &infos, &echo);
        let (got, whole) = new_answer(&f, "q", &none, &infos, echo, &budget, 1024).await;
        assert!(whole);
        assert_eq!(got, want.as_bytes(), "the empty answer");
    }
    // A small answer: one buffer, not charged.
    let (claims, infos) = claims_of(&f, "q", 2);
    let want = old_answer(&f, "q", &claims, &infos, &PopEcho::default());
    let (got, whole) = new_answer(
        &f,
        "q",
        &claims,
        &infos,
        PopEcho::default(),
        &budget,
        4 << 20,
    )
    .await;
    assert!(whole);
    assert_eq!(got, want.as_bytes());
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_large_pops_against_a_small_budget_all_complete() {
    let (f, dir) = open("small-budget");
    push_n(&f, "q", 300, 3000).await;
    let (claims, infos) = claims_of(&f, "q", 300);
    let want = old_answer(&f, "q", &claims, &infos, &PopEcho::default());
    // Eight answers of ~1 MB each through 256 KiB: they take turns.
    let budget = ByteBudget::new("t", 256 * 1024);
    let f = std::sync::Arc::new(f);
    let mut all = Vec::new();
    for _ in 0..8 {
        let (f, claims, infos, budget) = (
            f.clone(),
            claims.clone(),
            clone_infos(&infos),
            budget.clone(),
        );
        all.push(tokio::spawn(async move {
            new_answer(
                &f,
                "q",
                &claims,
                &infos,
                PopEcho::default(),
                &budget,
                64 * 1024,
            )
            .await
            .0
        }));
    }
    let watch = {
        let budget = budget.clone();
        tokio::spawn(async move {
            let mut most = 0;
            for _ in 0..200 {
                most = most.max(budget.stats().held_bytes);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            most
        })
    };
    for t in all {
        assert!(
            t.await.unwrap() == want.as_bytes(),
            "every pop completes, whole"
        );
    }
    assert!(watch.await.unwrap() <= 256 * 1024, "never past the cap");
    assert_eq!(budget.stats().held_bytes, 0);
    let f = std::sync::Arc::into_inner(f).expect("one owner");
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A first piece that finds no room to grow goes out as it is. Until
/// 2026-12-23 it waited while it held what it had, and the pop was refused
/// after two seconds: five of them could fill the budget and wait for each
/// other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_piece_that_cannot_grow_goes_out_as_it_is() {
    let (f, dir) = open("first-piece");
    push_n(&f, "q", 300, 3000).await;
    let (claims, infos) = claims_of(&f, "q", 300);
    let want = old_answer(&f, "q", &claims, &infos, &PopEcho::default());
    let budget = ByteBudget::new("t", 256 * 1024);
    // Another answer holds the rest, for as long as this one runs.
    let other = budget.try_acquire(192 * 1024).unwrap();
    let echo = PopEcho::default();
    let (got, whole) = new_answer(&f, "q", &claims, &infos, echo, &budget, 128 * 1024).await;
    assert!(got == want.as_bytes(), "the answer, whole");
    assert!(!whole, "in pieces");
    drop(other);
    assert_eq!(budget.stats().held_bytes, 0);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two answers sent whole that both hold room and both need more: one gives
/// back what it holds and waits for twice as much, holding nothing, and the
/// other goes on with it. Until 2026-12-23 each waited for the other's, and
/// both were refused.
#[test]
fn whole_answers_that_cannot_grow_take_turns() {
    const PART: usize = 100 * 1024;
    let budget = ByteBudget::new("t", 256 * 1024);
    let both_hold = std::sync::Arc::new(std::sync::Barrier::new(2));
    let answers: Vec<_> = (0..2)
        .map(|_| {
            let (budget, both_hold) = (budget.clone(), both_hold.clone());
            std::thread::spawn(move || {
                let within = Deadline::after(Duration::from_secs(20));
                let mut sink = Sink::whole(budget, false, within, POP_ANSWER_MARGIN);
                let mut renders = 0;
                loop {
                    renders += 1;
                    let mut out = Vec::new();
                    let mut got = sink.reserve_vec(&mut out, PART);
                    if got.is_ok() {
                        out.resize(PART, 0);
                        if renders == 1 {
                            both_hold.wait();
                        }
                        got = sink.reserve_vec(&mut out, PART);
                    }
                    if !sink.start_over() {
                        return (got, renders);
                    }
                }
            })
        })
        .collect();
    let mut renders = 0;
    for a in answers {
        let (got, n) = a.join().unwrap();
        assert_eq!(got, Ok(()), "neither is refused");
        renders += n;
    }
    assert!(
        (3..=4).contains(&renders),
        "{renders} renders of two answers"
    );
    assert_eq!(budget.stats().held_bytes, 0);
}

/// A pop sent whole, as JSON and as stored records, that finds no room to
/// grow is rendered again once there is room, and is the same answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_answer_without_room_is_rendered_again() {
    const ROOM: usize = 300 * 1024;
    let (f, dir) = open("again");
    // Text that does not compress: stored records travel compressed.
    let mut seed = 1u64;
    let mut noise = || {
        (0..190).fold(String::new(), |mut s, _| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            s.push_str(&format!("{seed:016x}"));
            s
        })
    };
    for frames in [false, true] {
        let q = if frames { "records" } else { "json" };
        for from in [0, 100, 200] {
            let items: Vec<serde_json::Value> = (from..from + 100)
                .map(|i| {
                    serde_json::json!({
                        "queue": q, "partition": "p1", "transactionId": format!("t{i}"),
                        "payload": {"i": i, "s": noise()},
                    })
                })
                .collect();
            let raw = serde_json::json!({ "items": items })
                .to_string()
                .into_bytes();
            f.push(ctx(10), PushReq { raw }).await.expect("push");
        }
        let budget = ByteBudget::new("t", 4 << 20);
        // Another answer leaves room for a part of this one, then goes.
        let other = budget.try_acquire((4 << 20) - ROOM).unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(400)).await;
            drop(other);
        });
        let mut c = ctx(20);
        c.pop_frames = frames;
        c.answers = Some(Budget(budget.clone()));
        let out = f.pop_wildcard(c, pop_req(q, false)).await.expect("a pop");
        if frames {
            let records = out.frames.as_ref().expect("stored records");
            assert!(records.len() > ROOM, "{} bytes", records.len());
        } else {
            assert!(out.body.len() > ROOM, "{} bytes", out.body.len());
            let v: serde_json::Value = serde_json::from_str(&out.body).expect("json");
            let msgs = v["messages"].as_array().unwrap();
            assert_eq!(msgs.len(), 300);
            let in_order = msgs.iter().enumerate().all(|(i, m)| m["data"]["i"] == i);
            assert!(in_order, "each message once, in order");
        }
        drop(out);
        assert_eq!(budget.stats().held_bytes, 0);
    }
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

fn pop_req(queue: &str, auto_ack: bool) -> PopReq {
    PopReq {
        queue: queue.into(),
        group: None,
        batch: 1000,
        auto_ack,
        wait: false,
        timeout_ms: 2000,
        options: Default::default(),
    }
}

/// Pop `queue` until it answers messages (the hand-back is applied in the
/// background), and return them.
async fn pop_back(f: &RaftFacade, queue: &str) -> Vec<serde_json::Value> {
    for _ in 0..200 {
        let out = f
            .pop_wildcard(ctx(5), pop_req(queue, false))
            .await
            .expect("pop");
        if !out.empty {
            let v: serde_json::Value = serde_json::from_str(&out.body).expect("json");
            return v["messages"].as_array().unwrap().clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the messages never came back");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_budget_refuses_the_first_piece_and_hands_the_claims_back() {
    let (f, dir) = open("full");
    push_n(&f, "q", 40, 3000).await;
    let budget = ByteBudget::new("t", 64 * 1024);
    let all = budget.try_acquire(64 * 1024).unwrap();
    let mut c = ctx(4);
    c.pop_pieces = true;
    c.answers = Some(Budget(budget.clone()));
    let t0 = std::time::Instant::now();
    let got = f.pop_wildcard(c, pop_req("q", false)).await;
    assert!(
        matches!(got, Err(RsmError::Overloaded { .. })),
        "429 when the budget stays full: {got:?}"
    );
    assert!(
        t0.elapsed() < Duration::from_millis(1900),
        "answered inside its wait"
    );
    drop(all);
    // Poppable again at once (not after the 60 s lease), first delivery.
    let msgs = pop_back(&f, "q").await;
    assert_eq!(msgs.len(), 40);
    assert!(
        msgs.iter().all(|m| m["deliveryAttempt"] == 1),
        "no attempt was counted"
    );
    assert_eq!(budget.stats().held_bytes, 0);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_auto_ack_pop_is_sent_even_without_room() {
    let (f, dir) = open("autoack");
    push_n(&f, "q", 40, 3000).await;
    let budget = ByteBudget::new("t", 64 * 1024);
    let _all = budget.try_acquire(64 * 1024).unwrap();
    let mut c = ctx(1);
    c.pop_pieces = true;
    c.answers = Some(Budget(budget.clone()));
    let out = f.pop_wildcard(c, pop_req("q", true)).await.expect("sent");
    let body = match out.stream {
        Some(s) => String::from_utf8(s.collect().await.unwrap()).unwrap(),
        None => out.body,
    };
    let v: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(v["messages"].as_array().unwrap().len(), 40, "nothing lost");
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_leaves_mid_answer_frees_the_budget_and_the_claims() {
    let (f, dir) = open("leave");
    push_n(&f, "q", 300, 3000).await;
    let budget = ByteBudget::new("t", 1 << 20);
    let mut c = ctx(5);
    c.pop_pieces = true;
    c.pop_piece_bytes = 32 * 1024;
    c.answers = Some(Budget(budget.clone()));
    let out = f.pop_wildcard(c, pop_req("q", false)).await.expect("pop");
    let mut s = out.stream.expect("streamed");
    use futures_util::StreamExt;
    let first = s.next().await.unwrap().unwrap();
    assert!(!first.is_empty());
    drop(first);
    drop(s);
    let msgs = pop_back(&f, "q").await;
    assert_eq!(msgs.len(), 300, "every claim was handed back");
    assert!(msgs.iter().all(|m| m["deliveryAttempt"] == 1));
    for _ in 0..100 {
        if budget.stats().held_bytes == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(budget.stats().held_bytes, 0);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// R3: 32 fetches waiting for data (each took its slot at the edge, as the
/// HTTP middleware does) leave the slots free for a 33rd large read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_fetches_hold_no_heavy_read_slot() {
    let (f, dir) = open("slots");
    push_n(&f, "w", 1, 10).await;
    let f = std::sync::Arc::new(f);
    // The data-path pool: every one of its slots waits for data.
    let slots = crate::rsm::facade::heavy_slot::data_reads();
    let n = crate::rsm::facade::heavy_slot::data_reads_max();
    let mut waiting = Vec::new();
    for _ in 0..n {
        let edge = slots.clone().acquire_owned().await.unwrap();
        let f = f.clone();
        waiting.push(tokio::spawn(async move {
            crate::rsm::facade::heavy_slot::scoped(edge, None, async move {
                f.fetch_records(
                    ctx(10),
                    vec![crate::rsm::facade::RecordFetch {
                        queue: "w".into(),
                        partition: "p1".into(),
                        offset: 1, // past the end: it waits for data
                        max_bytes: 1 << 20,
                    }],
                    1500,
                    1,
                )
                .await
            })
            .await
        }));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        waiting.iter().all(|t| !t.is_finished()),
        "they wait for data"
    );
    let other = tokio::time::timeout(
        crate::memguard::HEAVY_READ_WAIT,
        slots.clone().acquire_owned(),
    )
    .await;
    assert!(
        other.is_ok(),
        "a 33rd large read gets a slot while they wait"
    );
    drop(other);
    for t in waiting {
        let got = t.await.unwrap().expect("answered at its deadline");
        assert!(got.entries[0].records.is_empty());
    }
    let f = std::sync::Arc::into_inner(f).expect("one owner");
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn api_post(
    f: &RaftFacade,
    c: ReqCtx,
    path: &str,
    body: &str,
) -> Result<crate::rsm::facade::ApiOut, RsmError> {
    f.api(
        c,
        crate::rsm::facade::ApiReq {
            method: "POST".into(),
            path: path.into(),
            query: None,
            body: body.as_bytes().to_vec(),
        },
    )
    .await
}

/// R4: a fetch reserves what it may return before it reads, refuses `429`
/// when the budget stays full, and its answer holds a permit fitted to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_is_paid_from_the_answers_budget() {
    let (f, dir) = open("fetch");
    push_n(&f, "q", 100, 3000).await;
    let body = r#"{"entries":[{"queue":"q","partition":"p1","offset":0,"maxBytes":8388608}],"maxBytes":1073741824}"#;
    let budget = ByteBudget::new("t", 1 << 20);
    // Full: the read stops where the budget stops it (what fits under the
    // free 16 KiB is answered, as a fetch past its ceiling is), after the
    // wait; nothing past it was read.
    let all = budget.try_acquire(1 << 20).unwrap();
    let mut c = ctx(5);
    c.answers = Some(Budget(budget.clone()));
    let t0 = std::time::Instant::now();
    let got = api_post(&f, c.clone(), "/api/v1/fetch", body)
        .await
        .expect("a short answer");
    let short = got.body.matches("\"offset\":").count();
    assert!(short > 0 && short < 10, "{short} records");
    assert!(t0.elapsed() >= Duration::from_millis(1900));
    drop(got);
    drop(all);
    // Room: answered, the permit on the body, back to zero once it is gone.
    let out = api_post(&f, c, "/api/v1/fetch", body).await.expect("fetch");
    assert_eq!(out.status, 200);
    assert_eq!(out.body.matches("\"offset\":").count(), 100, "all of them");
    assert!(out.body.len() > 300_000, "{}", out.body.len());
    let held = budget.stats().held_bytes;
    assert!(held > 0 && held <= 1 << 20, "held {held}");
    assert!(out.permit.is_some());
    drop(out);
    assert_eq!(budget.stats().held_bytes, 0);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 2.12 (speed of medium answers): a fetch allowed far more than it finds
/// pays for what it read, not for its limit: with 124 KiB free in the
/// budget, a fetch of twenty entries allowed 8 MiB each (and `maxBytes` 1
/// GiB, capped at 64 MiB) that finds 2 KB is answered at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_pays_for_what_it_read_not_its_limit() {
    let (f, dir) = open("ceiling");
    push_n(&f, "q", 30, 100).await;
    let entries: Vec<String> = (0..20)
        .map(|o| format!(r#"{{"queue":"q","partition":"p1","offset":{o},"maxBytes":8388608}}"#))
        .collect();
    let body = format!(
        r#"{{"entries":[{}],"maxBytes":1073741824}}"#,
        entries.join(",")
    );
    let budget = ByteBudget::new("t", 1 << 20);
    let mut c = ctx(5);
    c.answers = Some(Budget(budget.clone()));
    let held = budget.try_acquire(900 * 1024).unwrap();
    let t0 = std::time::Instant::now();
    let out = api_post(&f, c, "/api/v1/fetch", &body)
        .await
        .expect("answered");
    assert_eq!(out.status, 200);
    assert!(t0.elapsed() < Duration::from_millis(500), "no wait");
    assert_eq!(budget.stats().waited_total, 0);
    assert_eq!(budget.stats().refused_total, 0);
    drop((out, held));
    assert_eq!(budget.stats().held_bytes, 0);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 2.12 (speed of medium answers): a 50 KB pop answer holds about 64 KiB
/// of the budget while it renders, not a whole 4 MiB piece: with 64 KiB
/// free it is answered at once, in one buffer, without waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_medium_pop_answer_holds_what_its_buffer_needs() {
    let (f, dir) = open("medium");
    push_n(&f, "q", 15, 3000).await;
    let (claims, infos) = claims_of(&f, "q", 15);
    let want = old_answer(&f, "q", &claims, &infos, &PopEcho::default());
    assert!(want.len() > 40_000 && want.len() < 60_000, "{}", want.len());
    let budget = ByteBudget::new("t", 512 * 1024);
    let others = budget.try_acquire(448 * 1024).unwrap();
    let t0 = std::time::Instant::now();
    let (got, whole) = new_answer(
        &f,
        "q",
        &claims,
        &infos,
        PopEcho::default(),
        &budget,
        4 << 20,
    )
    .await;
    assert!(whole, "one buffer");
    assert_eq!(got, want.as_bytes());
    assert!(t0.elapsed() < Duration::from_millis(500), "no wait");
    assert_eq!(budget.stats().waited_total, 0, "it never waited");
    assert_eq!(budget.stats().refused_total, 0);
    drop(others);
    assert_eq!(budget.stats().held_bytes, 0);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A read error in a later piece: the body is cut without its end, every
/// claim is handed back, the budget returns to zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_error_in_a_later_piece_cuts_the_answer() {
    let (f, dir) = open("readerr");
    push_n(&f, "readerr", 300, 3000).await;
    *FAIL_READ_AT.lock().unwrap() = Some(("readerr".into(), 100));
    let budget = ByteBudget::new("t", 1 << 20);
    let mut c = ctx(5);
    c.pop_pieces = true;
    c.pop_piece_bytes = 32 * 1024;
    c.answers = Some(Budget(budget.clone()));
    let out = f
        .pop_wildcard(c, pop_req("readerr", false))
        .await
        .expect("the head");
    let got = out.stream.expect("streamed").collect().await;
    *FAIL_READ_AT.lock().unwrap() = None;
    assert!(got.is_err(), "cut without its end");
    let msgs = pop_back(&f, "readerr").await;
    assert_eq!(msgs.len(), 300, "every claim was handed back");
    assert!(msgs.iter().all(|m| m["deliveryAttempt"] == 1));
    for _ in 0..100 {
        if budget.stats().held_bytes == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(budget.stats().held_bytes, 0);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The Kafka facade's read of `queue`/`p1` from offset 0, paid from `budget`,
/// of at most `max_bytes` (the facade's `QUEEN_KAFKA_FETCH_MAX_BYTES`).
async fn kafka_fetch(
    f: &RaftFacade,
    queue: &str,
    budget: &ByteBudget,
    max_wait_ms: u64,
    max_bytes: usize,
) -> crate::rsm::facade::RecordsHeld {
    let mut c = ctx(10);
    c.answers = Some(Budget(budget.clone()));
    c.fetch_max_bytes = Some(max_bytes);
    f.fetch_records(
        c,
        vec![crate::rsm::facade::RecordFetch {
            queue: queue.into(),
            partition: "p1".into(),
            offset: 0,
            max_bytes: 8 << 20,
        }],
        max_wait_ms,
        1,
    )
    .await
    .expect("a Kafka fetch is answered")
}

fn payload_bytes(read: &crate::rsm::facade::RecordsHeld) -> usize {
    read.entries
        .iter()
        .flat_map(|e| &e.records)
        .map(|r| r.payload.len().max(1))
        .sum()
}

/// 2.12 (fix A, 500 Kafka consumers): a Kafka fetch's answer still holds
/// its bytes in the answers budget after `fetch_records` returned (twice its
/// records: they and their encoded batches exist together), and gives them
/// back when the facade drops it, after its frame was written. Until 2.12
/// the budget was empty as soon as the read returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kafka_fetch_holds_its_bytes_until_its_answer_is_dropped() {
    let (f, dir) = open("kafkahold");
    push_n(&f, "q", 100, 3000).await;
    let budget = ByteBudget::new("t", 4 << 20);
    let read = kafka_fetch(&f, "q", &budget, 0, 50 << 20).await;
    let read_bytes = payload_bytes(&read);
    assert_eq!(read.entries[0].records.len(), 100);
    let held = budget.stats().held_bytes as usize;
    assert!(
        held >= 2 * read_bytes,
        "held {held} B for {read_bytes} B of records"
    );
    assert!(read.no_room.is_none());
    drop(read);
    assert_eq!(budget.stats().held_bytes, 0, "given back with the answer");
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 2.12 (fix A3): no room in the answers budget is not an error for a
/// Kafka client: the fetch waits up to its own `max_wait_ms`, then answers
/// its bounds and no records, saying how long it waited (the facade's
/// `throttle_time_ms`). Until 2.12: `429` after 2 s, which the facade
/// answered as NOT_LEADER_OR_FOLLOWER.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kafka_fetch_with_no_room_answers_empty_after_its_wait() {
    let (f, dir) = open("kafkanoroom");
    // Records over half of `FREE_BYTES`: the first one needs room too (a
    // small answer is never charged, so it is never short of room).
    push_n(&f, "q", 20, 20_000).await;
    let budget = ByteBudget::new("t", 1 << 20);
    let all = budget.try_acquire(1 << 20).unwrap();
    let t0 = std::time::Instant::now();
    let read = kafka_fetch(&f, "q", &budget, 300, 50 << 20).await;
    let took = t0.elapsed();
    assert!(
        took >= Duration::from_millis(290) && took < Duration::from_millis(1500),
        "{took:?}"
    );
    assert_eq!(read.no_room, Some(Duration::from_millis(300)));
    assert!(read.entries[0].records.is_empty());
    assert_eq!(read.entries[0].high_watermark, 20, "its bounds");
    assert!(read.entries[0].error.is_none());
    assert!(read.held.is_none());
    // A wait under 100 ms is 100 ms.
    let read = kafka_fetch(&f, "q", &budget, 0, 50 << 20).await;
    assert_eq!(read.no_room, Some(Duration::from_millis(100)));
    drop(all);
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 2.12 (fix A): N Kafka fetches at once, each answer kept (as answers
/// waiting in slow sockets are) and each allowed less than the budget (the
/// facade's 50 MiB against a 6 GiB node's 737 MiB), never hold more than the budget: what they
/// carry, counted twice (records and encoded copy), fits in it plus one
/// record; the fetches that find no room answer empty. Until 2.12 each read
/// gave its room back when it returned, and the eight answers carried 4.8 MB
/// past a 512 KiB budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_fetches_at_once_never_hold_more_than_the_budget() {
    let (f, dir) = open("kafkamany");
    // Records over half of `FREE_BYTES`, so no answer is small enough to be
    // free of charge.
    push_n(&f, "q", 30, 20_000).await;
    let f = std::sync::Arc::new(f);
    let budget = ByteBudget::new("t", 512 * 1024);
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let (f, b) = (f.clone(), budget.clone());
        tasks.push(tokio::spawn(async move {
            kafka_fetch(&f, "q", &b, 200, 200_000).await
        }));
    }
    let mut kept = Vec::new();
    for t in tasks {
        kept.push(t.await.unwrap());
    }
    let carried: usize = kept.iter().map(payload_bytes).sum();
    let piece = 20_000 + 7 * 13 + 64;
    assert!(
        2 * carried <= 512 * 1024 + 2 * piece,
        "the answers carry {carried} B against a 512 KiB budget"
    );
    assert!(budget.stats().held_bytes <= 512 * 1024);
    assert!(
        kept.iter().any(|r| r.no_room.is_some()),
        "some found no room"
    );
    assert!(kept.iter().any(|r| !r.entries[0].records.is_empty()));
    drop(kept);
    assert_eq!(budget.stats().held_bytes, 0);
    let f = std::sync::Arc::into_inner(f).expect("one owner");
    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
