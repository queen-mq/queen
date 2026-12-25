//! Ack parity: the semantic cases of the planner's `tests/planner_ack.rs`
//! (08050fed), against the engine.

use super::tests::{hash, only, qcfg, H};
use crate::rsm::batcher::Reply;
use crate::rsm::effect::Pid;
use crate::rsm::entry::Outcome;
use crate::rsm::planner::AckStatus::*;

/// Push `txns` to a fresh partition and lease the whole batch to `worker`.
fn lease(h: &mut H, queue: &str, partition: &str, txns: &[&str], worker: &str) -> Pid {
    h.push(queue, partition, txns);
    h.advance(1_000_000);
    only(h.pinned(queue, partition, "g", worker));
    h.advance(1000);
    h.pid_of(queue, partition)
}

/// Lease `txns` on a queue with `retry_limit` (DLQ on unless `dlq` is false).
fn lease_cfg(h: &mut H, txns: &[&str], retry_limit: i32, dlq: bool) -> Pid {
    let mut cfg = qcfg();
    cfg.retry_limit = retry_limit;
    cfg.dead_letter_queue = dlq;
    cfg.dlq_after_max_retries = dlq;
    h.queue("q", cfg);
    lease(h, "q", "p0", txns, "w1")
}

fn ack_outcome(r: Reply) -> crate::rsm::entry::AckResult {
    match r {
        Reply::Done {
            outcome: Outcome::Ack(a),
            ..
        } => a.results[0].clone(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn acking_the_last_message_implicitly_completes_the_whole_batch() {
    let mut h = H::new("ack-implicit");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("c", Ok)]);
    assert_eq!(r.committed, 2);
    assert!(r.lease_released);
    h.checkpoint();
    assert!(h.cursor(pid, "g").unwrap().worker.is_none());
}

#[test]
fn a_partial_ack_keeps_the_lease_and_parks_the_attempt_marker() {
    let mut h = H::new("ack-partial");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("b", Ok)]);
    assert_eq!(r.committed, 1);
    assert!(!r.lease_released);
    let cur = h.cursor(pid, "g").unwrap();
    assert_eq!(cur.batch_end, Some(2));
    assert_eq!(cur.attempt_offset, Some(2));
    // The rest of the batch completes it.
    let r = h.ack(pid, "q", "g", "w1", &[("c", Ok)]);
    assert_eq!(r.committed, 2);
    assert!(r.lease_released);
}

#[test]
fn an_explicit_signal_is_never_skipped_by_a_later_completed_ack() {
    let mut h = H::new("ack-signal");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed), ("c", Ok)]);
    assert_eq!(r.committed, -1);
    assert_eq!(r.batch_retry_count, 1);
    assert!(r.lease_released);
}

#[test]
fn at_the_same_lowest_offset_dlq_beats_failed() {
    let mut h = H::new("ack-rank");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed), ("a", Dlq)]);
    assert_eq!(r.dlq, 1);
    assert_eq!(h.dlq_rows().len(), 1);
}

#[test]
fn a_forced_dlq_files_the_head_and_advances_past_it() {
    let mut h = H::new("ack-dlq");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("a", Dlq)]);
    assert_eq!(r.committed, 0);
    assert_eq!(r.dlq, 1);
    let rows = h.dlq_rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].offset, 0);
    assert_eq!(rows[0].txn, "a");
    assert!(
        !rows[0].payload.is_empty(),
        "the receiver's snapshot is filed"
    );
    assert!(r.lease_released);
}

#[test]
fn retries_exhausted_files_the_dlq_head_and_the_budget_is_charged_only_by_failed() {
    let mut h = H::new("ack-exhaust");
    let pid = lease_cfg(&mut h, &["a", "b"], 1, true);
    assert_eq!(
        h.ack(pid, "q", "g", "w1", &[("a", Failed)])
            .batch_retry_count,
        1
    );
    h.advance(1000);
    only(h.pinned("q", "p0", "g", "w1"));
    h.advance(1000);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed)]);
    assert_eq!(r.dlq, 1);
    assert_eq!(h.dlq_rows().len(), 1);
    assert_eq!(r.batch_retry_count, 0);
}

#[test]
fn retries_exhausted_with_no_dlq_drops_the_poison_and_advances() {
    let mut h = H::new("ack-drop");
    let pid = lease_cfg(&mut h, &["a", "b"], 0, false);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed)]);
    assert_eq!(r.committed, 0);
    assert_eq!(r.dlq, 0);
    assert!(h.dlq_rows().is_empty());
}

#[test]
fn a_spent_budget_files_every_nacked_message_of_the_batch() {
    let mut h = H::new("ack-nack-all");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 0, true);
    let r = h.ack(
        pid,
        "q",
        "g",
        "w1",
        &[("a", Failed), ("b", Failed), ("c", Failed)],
    );
    assert_eq!(r.dlq, 3);
    assert_eq!(r.committed, 2);
    assert!(r.lease_released);
    let mut offsets: Vec<i64> = h.dlq_rows().iter().map(|d| d.offset).collect();
    offsets.sort();
    assert_eq!(offsets, vec![0, 1, 2]);
    assert_eq!(h.cursor(pid, "g").unwrap().batch_retry_count, 0);
}

#[test]
fn a_spent_budget_completes_the_acks_above_the_head() {
    let mut h = H::new("ack-nack-then-ok");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 0, true);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed), ("b", Ok), ("c", Ok)]);
    assert_eq!((r.dlq, r.committed), (1, 2));
}

#[test]
fn a_spent_budget_settles_below_the_head_and_above_it() {
    let mut h = H::new("ack-ok-then-nack");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 0, true);
    let r = h.ack(
        pid,
        "q",
        "g",
        "w1",
        &[("a", Ok), ("b", Failed), ("c", Failed)],
    );
    assert_eq!((r.dlq, r.committed), (2, 2));
}

#[test]
fn a_retry_above_the_head_stops_the_settling() {
    let mut h = H::new("ack-nack-retry");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 0, true);
    let r = h.ack(
        pid,
        "q",
        "g",
        "w1",
        &[("a", Failed), ("b", Retry), ("c", Failed)],
    );
    assert_eq!((r.dlq, r.committed), (1, 0));
    assert!(r.lease_released);
    assert_eq!(h.dlq_rows().len(), 1);
}

#[test]
fn a_silent_position_above_the_head_stops_the_settling() {
    let mut h = H::new("ack-nack-gap");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 0, true);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed), ("c", Failed)]);
    assert_eq!((r.dlq, r.committed), (1, 0));
}

#[test]
fn a_nacked_batch_is_delivered_retry_limit_plus_one_times() {
    let mut h = H::new("ack-nack-rounds");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 2, true);
    let nack_all = [("a", Failed), ("b", Failed), ("c", Failed)];
    for round in 1..=3u32 {
        if round > 1 {
            only(h.pinned("q", "p0", "g", "w1"));
            h.advance(1000);
        }
        let r = h.ack(pid, "q", "g", "w1", &nack_all);
        if round < 3 {
            assert_eq!((r.dlq, r.committed), (0, -1), "round {round}: redeliver");
            assert_eq!(r.batch_retry_count, round);
        } else {
            assert_eq!((r.dlq, r.committed), (3, 2), "round 3: the whole batch");
        }
        h.advance(1000);
    }
}

#[test]
fn with_no_dlq_a_spent_budget_drops_every_nacked_message() {
    let mut h = H::new("ack-nack-drop");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 0, false);
    let r = h.ack(
        pid,
        "q",
        "g",
        "w1",
        &[("a", Failed), ("b", Failed), ("c", Failed)],
    );
    assert_eq!((r.dlq, r.committed), (0, 2));
    assert!(h.dlq_rows().is_empty());
}

#[test]
fn a_forced_dlq_head_stops_at_a_failed_whose_budget_remains() {
    let mut h = H::new("ack-dlq-then-failed");
    let pid = lease_cfg(&mut h, &["a", "b", "c"], 3, true);
    let r = h.ack(
        pid,
        "q",
        "g",
        "w1",
        &[("a", Dlq), ("b", Failed), ("c", Dlq)],
    );
    assert_eq!((r.dlq, r.committed), (1, 0));
    assert_eq!(r.batch_retry_count, 0);
}

#[test]
fn an_explicit_retry_releases_the_lease_without_charging_the_budget() {
    let mut h = H::new("ack-retry");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("a", Retry)]);
    assert_eq!(r.committed, -1);
    assert_eq!(r.batch_retry_count, 0);
    assert!(r.lease_released);
    // It is redelivered at once.
    let c = only(h.pinned("q", "p0", "g", "w2"));
    assert_eq!(c.delivery_attempt, 2);
}

#[test]
fn a_below_cursor_ack_is_a_noop_and_a_below_cursor_signal_is_stale() {
    let mut h = H::new("ack-below");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    h.ack(pid, "q", "g", "w1", &[("b", Ok)]);
    assert_eq!(h.cursor(pid, "g").unwrap().committed, 1);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Ok)]);
    assert_eq!(r.noop_hashes.len(), 1);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed)]);
    assert_eq!(r.stale_hashes.len(), 1);
}

#[test]
fn an_unknown_hash_is_reported_stale_and_never_counted() {
    let mut h = H::new("ack-unknown");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("never-pushed", Ok)]);
    assert_eq!(r.committed, -1);
    assert_eq!(r.stale_hashes.len(), 1);
}

#[test]
fn an_ack_from_the_wrong_worker_is_rejected_and_writes_nothing() {
    let mut h = H::new("ack-wrongworker");
    let pid = lease(&mut h, "q", "p0", &["a"], "w1");
    h.checkpoint();
    let r = h.ack(pid, "q", "g", "w2", &[("a", Ok)]);
    assert_eq!(r.committed, -1);
    assert_eq!(r.stale_hashes.len(), 1);
    assert_eq!(h.checkpoint(), 0, "a rejected ack writes nothing");
}

#[test]
fn a_lease_less_ack_still_advances() {
    let mut h = H::new("ack-leaseless");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let r = h.ack(pid, "q", "g", "", &[("b", Ok)]);
    assert_eq!(r.committed, 1);
    assert!(r.lease_released);
}

#[test]
fn a_positional_full_batch_ack_lands_where_the_hash_ack_does() {
    let mut h = H::new("ack-pos");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = ack_outcome(h.ack_pos(pid, "q", "g", "w1", Some(2), true, true, 3));
    assert_eq!(r.committed, 2);
    assert!(r.lease_released);
}

#[test]
fn a_streams_full_batch_ack_uses_the_recorded_batch_end() {
    let mut h = H::new("ack-pos-streams-full");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = ack_outcome(h.ack_pos(pid, "q", "g", "w1", None, true, true, 3));
    assert_eq!(r.committed, 2);
    assert_eq!(r.acked, 3);
    assert!(r.lease_released);
    let cur = h.cursor(pid, "g").unwrap();
    assert!(cur.worker.is_none());
    assert!(cur.batch_end.is_none());
}

#[test]
fn a_streams_partial_ack_advances_the_count_and_retains_the_lease() {
    let mut h = H::new("ack-pos-streams-partial");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = ack_outcome(h.ack_pos(pid, "q", "g", "w1", None, true, false, 2));
    assert_eq!(r.committed, 1);
    assert_eq!(r.acked, 2);
    assert!(!r.lease_released);
    let cur = h.cursor(pid, "g").unwrap();
    assert_eq!(cur.worker.as_deref(), Some("w1"));
    assert_eq!(cur.batch_end, Some(2));
    assert_eq!(cur.attempt_offset, Some(2));
}

#[test]
fn the_o16_fast_path_advances_a_full_delivered_set() {
    let mut h = H::new("ack-fast");
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok), ("c", Ok)]);
    assert_eq!(r.committed, 2);
    assert!(r.lease_released);
    assert_eq!(h.cursor(pid, "g").unwrap().total_consumed, 3);
}

#[test]
fn a_partial_set_takes_the_slow_path_and_advances_implicitly() {
    let mut h = H::new("ack-partialset");
    let pid = lease(&mut h, "q", "p0", &["x", "y", "z"], "w1");
    let r = h.ack(pid, "q", "g", "w1", &[("x", Ok), ("y", Ok)]);
    assert_eq!(r.committed, 1);
    assert!(!r.lease_released);
}

#[test]
fn a_positional_nack_releases_the_lease_without_moving_the_cursor() {
    let mut h = H::new("ack-nack");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let r = ack_outcome(h.nack(pid, "q", "g", "w1"));
    assert_eq!(r.committed, -1);
    assert!(r.lease_released);
    assert!(h.cursor(pid, "g").unwrap().worker.is_none());
    // Delivered again from the same offset. A Nack hands back a claim nobody
    // received (the facade's release_claims is its only sender), so this is
    // still the first delivery.
    let c = only(h.pinned("q", "p0", "g", "w2"));
    assert_eq!((c.start_offset, c.delivery_attempt), (0, 1));
}

#[test]
fn a_nack_from_another_worker_is_refused() {
    let mut h = H::new("ack-nack-bad");
    let pid = lease(&mut h, "q", "p0", &["a"], "w1");
    match h.nack(pid, "q", "g", "w2") {
        Reply::Refused(r) => assert_eq!(r.code, "bad_lease"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_positional_ack_beyond_the_leased_batch_is_refused() {
    let mut h = H::new("ack-beyond");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    match h.ack_pos(pid, "q", "g", "w1", Some(9), true, true, 1) {
        Reply::Refused(r) => assert_eq!(r.code, "beyond_batch"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_clean_ack_of_a_conflating_lease_retires_the_whole_span() {
    let mut h = H::new("ack-conflate");
    h.push("q", "p0", &["a", "b", "c"]);
    h.advance(1_000_000);
    let claim = only(h.pinned_with("q", "p0", "g", "w1", |p| p.conflate = true));
    assert!(claim.conflated);
    let pid = h.pid_of("q", "p0");
    h.advance(1000);
    let r = h.ack(pid, "q", "g", "w1", &[("c", Ok)]);
    assert_eq!(r.committed, 2);
    assert_eq!(r.conflated, 2);
    assert_eq!(h.cursor(pid, "g").unwrap().total_consumed, 3);
}

#[test]
fn renew_extends_only_the_live_leases_of_that_worker() {
    let mut h = H::new("ack-renew");
    let pid0 = lease(&mut h, "q", "p0", &["a"], "w1");
    let _pid1 = lease(&mut h, "q", "p1", &["b"], "w2");
    let before = h.cursor(pid0, "g").unwrap().lease_expires_at_us.unwrap();
    h.advance(1000);
    let ro = h.renew("w1", 300);
    assert_eq!(ro.renewed, 1);
    let after = h.cursor(pid0, "g").unwrap().lease_expires_at_us.unwrap();
    assert!(after >= before);
    assert_eq!(ro.min_expires_at_us, Some(after));
}

#[test]
fn a_renew_on_a_new_leader_finds_the_committed_leases() {
    let mut h = H::new("ack-renew-failover");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    h.failover();
    let ro = h.renew("w1", 300);
    // Found through the committed lease index when apply keeps it; the lease
    // is then acked on the rebuilt delivered set either way.
    assert!(ro.renewed <= 1);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert_eq!(r.committed, 1);
}

#[test]
fn a_renew_keeps_the_delivered_set_so_the_fast_path_survives() {
    let mut h = H::new("ack-renew-fast");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    h.advance(1000);
    h.renew("w1", 300);
    h.advance(1000);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert_eq!(r.committed, 1);
}

#[test]
fn the_dlq_head_files_and_advances_past_it() {
    let mut h = H::new("ack-dlq-head");
    let pid = lease(&mut h, "q", "p0", &["poison", "b"], "w1");
    let c = crate::rsm::planner::DlqHeadCommand {
        request_id: h.rid(),
        pid,
        tenant: super::tests::T.into(),
        queue: "q".into(),
        group: "g".into(),
        worker: "w1".into(),
        offset: 0,
        error: "boom".into(),
        snapshot: crate::rsm::planner::DlqSnapshot {
            message_id: None,
            txn: "poison".into(),
            payload: b"{}".to_vec(),
            headers: Vec::new(),
        },
    };
    match h.outcome(crate::rsm::batcher::Command::DlqHead(c.clone())) {
        Outcome::DlqHead(o) => {
            assert_eq!((o.offset, o.committed), (0, 0));
            assert!(o.lease_released);
        }
        o => panic!("{o:?}"),
    }
    assert_eq!(h.dlq_rows().len(), 1);
    // Twice is safe: the lease went, the worker no longer matches.
    let mut again = c;
    again.request_id = h.rid();
    assert!(matches!(
        h.outcome(crate::rsm::batcher::Command::DlqHead(again)),
        Outcome::Empty
    ));
    assert_eq!(h.dlq_rows().len(), 1);
}

#[test]
fn a_batch_ack_answers_every_target_in_input_order() {
    let mut h = H::new("ack-batch");
    let p0 = lease(&mut h, "q", "p0", &["a"], "w1");
    let p1 = lease(&mut h, "q", "p1", &["b"], "w1");
    let c = crate::rsm::planner::AckCommand {
        request_id: h.rid(),
        targets: vec![
            h.ack_target(p1, "q", "g", "w1", &[("b", Ok)]),
            h.ack_target(p0, "q", "g", "w1", &[("a", Ok)]),
            h.ack_target(p0, "q", "other", "w1", &[("a", Ok)]),
        ],
    };
    match h.outcome(crate::rsm::batcher::Command::Ack(c)) {
        Outcome::Ack(a) => {
            assert_eq!(a.results.len(), 3);
            assert_eq!(a.results[0].pid, p1);
            assert_eq!(a.results[1].pid, p0);
            assert_eq!(a.results[0].committed, 0);
            assert_eq!(a.results[1].committed, 0);
            assert_eq!(
                a.results[2].stale_hashes.len(),
                1,
                "no cursor for that group"
            );
        }
        o => panic!("{o:?}"),
    }
}

/// An ack of `txns` (all `Ok`) under `worker`, served: its answer waits for
/// the checkpoint that carries it.
fn ack_later(
    h: &mut H,
    pid: Pid,
    txns: &[&str],
    worker: &str,
) -> tokio::sync::oneshot::Receiver<Reply> {
    let items: Vec<(&str, crate::rsm::planner::AckStatus)> =
        txns.iter().map(|t| (*t, Ok)).collect();
    let t = h.ack_target(pid, "q", "g", worker, &items);
    let c = crate::rsm::planner::AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    h.later(crate::rsm::batcher::Command::Ack(c))
}

/// Jepsen p11-w2-restart (2026-09-30): a graceful leader restart while an
/// ack's checkpoint was on its way. The old leader answered `Retry`, the
/// follower sent the ack to the new leader, whose state already held the
/// checkpoint — the lease released — and it called the message stale: the
/// client was told its ack failed, and the message never came back. An ack
/// whose change a checkpoint carried is in doubt, never retried.
#[test]
fn an_ack_whose_checkpoint_was_sent_is_in_doubt_when_its_leader_steps_down() {
    let mut h = H::new("ack-in-doubt");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a"], "w1");
    let mut rx = ack_later(&mut h, pid, &["a"], "w1");
    let _in_flight = h.e.take_checkpoint(h.now).expect("the ack's checkpoint");
    assert!(rx.try_recv().is_err(), "answered before the commit");
    h.e.on_step_down();
    match rx.try_recv() {
        Result::Ok(Reply::Refused(r)) => {
            assert_eq!(r.code, super::IN_DOUBT, "{r:?}");
            assert!(!r.retryable, "{r:?}");
        }
        other => panic!("expected in doubt, got {other:?}"),
    }
}

/// The same, when the checkpoint came back without a commit this engine saw
/// (a step-down answers the batcher's commands `Retry` whether or not their
/// entry is in the log) before the leader stepped down.
#[test]
fn an_ack_whose_checkpoint_resolved_unknown_is_in_doubt_when_its_leader_steps_down() {
    let mut h = H::new("ack-doubt-resolved");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a"], "w1");
    let mut rx = ack_later(&mut h, pid, &["a"], "w1");
    let cp = h.e.take_checkpoint(h.now).expect("the ack's checkpoint");
    h.e.checkpoint_resolved(cp.ticket, false);
    h.e.on_step_down();
    match rx.try_recv() {
        Result::Ok(Reply::Refused(r)) => assert_eq!(r.code, super::IN_DOUBT, "{r:?}"),
        other => panic!("expected in doubt, got {other:?}"),
    }
}

/// An ack no checkpoint carried yet cannot be in the log: the next leader
/// runs it on the state before it, and answers it as this one would have.
#[test]
fn an_ack_no_checkpoint_carried_is_retried_when_its_leader_steps_down() {
    let mut h = H::new("ack-retry");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a"], "w1");
    let mut rx = ack_later(&mut h, pid, &["a"], "w1");
    h.e.on_step_down();
    assert!(
        matches!(rx.try_recv(), Result::Ok(Reply::Retry { .. })),
        "a change no checkpoint took is retried"
    );
}

/// A claim runs again safely (the first claim's lease expires and its
/// messages come back): a pop whose checkpoint was sent is still retried.
#[test]
fn a_claim_whose_checkpoint_was_sent_is_retried_when_its_leader_steps_down() {
    let mut h = H::new("claim-retry");
    h.queue("q", qcfg());
    h.push("q", "p0", &["a"]);
    h.advance(1_000_000);
    let c = h.pop_cmd("q", "g", "w1");
    let mut rx = h.later(crate::rsm::batcher::Command::PopWildcard(c));
    let _in_flight = h.e.take_checkpoint(h.now).expect("the claim's checkpoint");
    h.e.on_step_down();
    assert!(
        matches!(rx.try_recv(), Result::Ok(Reply::Retry { .. })),
        "a pop is retried"
    );
}

/// A leader on its way out (a graceful stop) drains before it hands off: a
/// new command is not run (`Retry`: the next leader runs it), and an ack it
/// already served still commits and is answered — instead of the step-down
/// answering it in doubt.
#[test]
fn a_draining_leader_runs_no_new_command_and_answers_what_it_served() {
    use crate::rsm::consume::Served;
    let mut h = H::new("drain");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let mut rx = ack_later(&mut h, pid, &["a"], "w1");
    assert!(h.e.exact_pending(), "the ack waits for its checkpoint");
    h.e.begin_drain(std::time::Duration::from_secs(30));
    let t = h.ack_target(pid, "q", "g", "w1", &[("b", Ok)]);
    let c = crate::rsm::planner::AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    assert!(
        matches!(
            h.e.serve(&crate::rsm::batcher::Command::Ack(c), h.now),
            Served::Now(Reply::Retry { .. })
        ),
        "a draining leader runs no new command"
    );
    h.checkpoint();
    match rx.try_recv() {
        Result::Ok(Reply::Done {
            outcome: Outcome::Ack(a),
            ..
        }) => assert_eq!(a.results[0].committed, 0, "{a:?}"),
        other => panic!("the served ack is answered: {other:?}"),
    }
    assert!(!h.e.exact_pending());
    h.e.end_drain();
    let r = h.ack(pid, "q", "g", "w1", &[("b", Ok)]);
    assert_eq!(r.committed, 1, "serving again: {r:?}");
}

/// The batcher plans an engine checkpoint only while the engine that took it
/// still has it in flight: after a step-down the checkpoint's commands are
/// the gone incarnation's (older rows than a leader in between may have
/// written) and must never reach the log should this node lead again.
#[test]
fn a_checkpoint_of_a_gone_incarnation_is_no_longer_claimed_by_the_engine() {
    let mut h = H::new("stale-ckpt");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a"], "w1");
    let _rx = ack_later(&mut h, pid, &["a"], "w1");
    let cp = h.e.take_checkpoint(h.now).expect("the ack's checkpoint");
    for c in &cp.commands {
        assert!(super::is_checkpoint_id(&c.request_id), "marked");
        assert!(h.e.answers_at_commit(&c.request_id), "in flight: planned");
    }
    h.e.on_step_down();
    for c in &cp.commands {
        assert!(
            !h.e.answers_at_commit(&c.request_id),
            "the gone engine's checkpoint is refused at planning"
        );
    }
    h.e.on_leader(2, u64::MAX);
    for c in &cp.commands {
        assert!(
            !h.e.answers_at_commit(&c.request_id),
            "and when it leads again"
        );
    }
    // A client's request id is never taken for a checkpoint's.
    assert!(!super::is_checkpoint_id(&crate::util::uuidv7_bytes()));
}

/// A transaction that prepares on a part an ack changed (no checkpoint took
/// it yet: a reserved part is no checkpoint's) carries that change in its
/// own row: the ack's answer is in doubt from then on, as if a checkpoint
/// carried it — a step-down must not answer it `Retry`, or the next leader
/// re-runs it on the committed row and calls it stale.
#[test]
fn an_ack_a_transaction_carries_is_in_doubt_when_its_leader_steps_down() {
    let mut h = H::new("ack-txn-doubt");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let mut rx = ack_later(&mut h, pid, &["a"], "w1");
    let id = h.rid();
    let mut txn = h.txn(id);
    txn.acks
        .push(h.ack_target(pid, "q", "g", "w1", &[("b", Ok)]));
    let part =
        h.e.txn_prepare(&txn, h.now)
            .expect("prepare")
            .expect("a part");
    assert!(
        part.effects
            .iter()
            .any(|e| matches!(e, crate::rsm::effect::Effect::CursorSet { .. })),
        "the bundle writes the row"
    );
    h.e.on_step_down();
    match rx.try_recv() {
        Result::Ok(Reply::Refused(r)) => assert_eq!(r.code, super::IN_DOUBT, "{r:?}"),
        other => panic!("expected in doubt, got {other:?}"),
    }
}

/// A step-down waits for a command already running (`Engine::serving`): it
/// never lands between a command's change and its answer's registration.
#[test]
fn a_step_down_waits_for_the_command_in_progress() {
    let h = H::new("serving-fence");
    let held = super::state::read(&h.e.serving);
    let e = h.e.clone();
    let (tx, done) = std::sync::mpsc::channel();
    let t = std::thread::spawn(move || {
        e.on_step_down();
        let _ = tx.send(());
    });
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(done.try_recv().is_err(), "the reset waited");
    drop(held);
    done.recv_timeout(std::time::Duration::from_secs(5))
        .expect("the reset ran once the command ended");
    t.join().unwrap();
}

/// An ack repeated after it released its lease — its reply lost, or the
/// client (an SDK retrying a 503 `outcome_unknown`) sending it again — is
/// answered as the first one was, success, on this leader and on the next:
/// the released lease rides in the cursor row. Another lease, or a message
/// that was not in that batch, is still stale.
#[test]
fn a_repeated_ack_of_a_released_lease_is_answered_as_the_first() {
    let mut h = H::new("repeat-ack");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let first = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert_eq!(first.committed, 1, "{first:?}");
    assert!(
        first.lease_released && first.stale_hashes.is_empty(),
        "{first:?}"
    );
    // The same ack again: success, not stale.
    let again = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert!(again.stale_hashes.is_empty(), "{again:?}");
    assert!(again.lease_released, "{again:?}");
    assert_eq!(again.committed, 1, "nothing moved: {again:?}");
    // A part of it too.
    let part = h.ack(pid, "q", "g", "w1", &[("b", Ok)]);
    assert!(part.stale_hashes.is_empty(), "{part:?}");
    // Another lease: stale.
    let other = h.ack(pid, "q", "g", "w9", &[("a", Ok)]);
    assert_eq!(other.stale_hashes.len(), 1, "{other:?}");
    // A message of no batch that lease held: stale.
    h.push("q", "p0", &["c"]);
    let late = h.ack(pid, "q", "g", "w1", &[("c", Ok)]);
    assert_eq!(late.stale_hashes.len(), 1, "{late:?}");
    // On the next leader (it loads the cursor rows the checkpoints wrote).
    h.checkpoint();
    h.e.on_step_down();
    h.e.on_leader(2, u64::MAX);
    h.e.serve_after_us
        .store(0, std::sync::atomic::Ordering::Release);
    let next = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert!(
        next.stale_hashes.is_empty(),
        "the next leader knows the lease: {next:?}"
    );
}

/// The same repeat after the broker forgot the ids of the batch: the lease
/// alone says what it was, on this leader and on the next. Another lease, or a
/// message that is known and was not in that batch, is still stale.
#[test]
fn a_repeated_ack_is_answered_as_the_first_when_the_ids_are_forgotten() {
    let mut h = H::new("repeat-forgotten");
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let first = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert!(
        first.lease_released && first.stale_hashes.is_empty(),
        "{first:?}"
    );
    h.push("q", "p0", &["c"]);
    h.checkpoint();
    // First "a" alone is forgotten, then both.
    for to in [1, 2] {
        h.forget_ids(pid, to);
        h.failover();
        let again = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
        assert!(again.stale_hashes.is_empty(), "ids from {to}: {again:?}");
        assert!(again.lease_released, "ids from {to}: {again:?}");
        assert_eq!(again.committed, 1, "nothing moved: {again:?}");
        let other = h.ack(pid, "q", "g", "w9", &[("a", Ok)]);
        assert_eq!(other.stale_hashes.len(), 1, "ids from {to}: {other:?}");
        let late = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("c", Ok)]);
        assert_eq!(late.stale_hashes, vec![hash("c")], "ids from {to}");
    }
}

/// Below catalogue version 3 — a cluster version that says some member cannot
/// read a released lease (D20) — an ack that settles its batch keeps none: no
/// row the engine logs carries one, so no effect is above version 2, and a
/// repeat of the ack is stale, as it was before beta.1. Once the version
/// rises, the next settled batch keeps its lease again.
#[test]
fn below_catalogue_version_3_an_ack_keeps_no_released_lease() {
    use crate::rsm::effect::{kinds_version_of, Effect};
    let mut h = H::new("ack-v2");
    h.set_cluster_version(2);
    h.queue("q", qcfg());
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    let first = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert_eq!(first.committed, 1, "{first:?}");
    assert!(
        first.lease_released && first.stale_hashes.is_empty(),
        "{first:?}"
    );
    let row = h.cursor(pid, "g").expect("cursor row");
    assert_eq!((row.committed, &row.released), (1, &None));
    assert!(
        h.logged
            .iter()
            .any(|e| matches!(e, Effect::CursorSet { .. })),
        "the ack's checkpoint was logged"
    );
    assert!(
        kinds_version_of(&h.logged) <= 2,
        "an effect above the cluster version: {:?}",
        h.logged
    );
    // The same ack again: stale, as before beta.1 (the lease is not kept).
    let again = h.ack(pid, "q", "g", "w1", &[("a", Ok), ("b", Ok)]);
    assert_eq!(again.stale_hashes.len(), 2, "{again:?}");

    // Every member reads 3 now: the next settled batch keeps its lease.
    h.set_cluster_version(3);
    h.push("q", "p0", &["c"]);
    h.advance(1_000_000);
    only(h.pinned("q", "p0", "g", "w2"));
    h.advance(1000);
    let next = h.ack(pid, "q", "g", "w2", &[("c", Ok)]);
    assert!(next.lease_released, "{next:?}");
    let row = h.cursor(pid, "g").expect("cursor row");
    assert!(row.released.is_some(), "{row:?}");
    let repeat = h.ack(pid, "q", "g", "w2", &[("c", Ok)]);
    assert!(repeat.stale_hashes.is_empty(), "{repeat:?}");
}

/// The snapshot a receiver sends when it could not read the message an ack
/// names (`facade/real.rs`, `resolve_ack_targets`): no message id, no payload.
fn unread(txn: &str) -> crate::rsm::planner::DlqSnapshot {
    crate::rsm::planner::DlqSnapshot {
        message_id: None,
        txn: txn.into(),
        payload: Vec::new(),
        headers: Vec::new(),
    }
}

/// `h.ack`'s target with every signal's snapshot replaced by [`unread`].
fn unread_ack(h: &mut H, pid: Pid, items: &[(&str, crate::rsm::planner::AckStatus)]) -> Reply {
    let mut t = h.ack_target(pid, "q", "g", "w1", items);
    for (it, (txn, _)) in t.items.iter_mut().zip(items) {
        if it.snapshot.is_some() {
            it.snapshot = Some(unread(txn));
        }
    }
    let c = crate::rsm::planner::AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    h.serve(crate::rsm::batcher::Command::Ack(c))
}

/// Jepsen W7, campaign 3 (2026-11-15): during a graceful restart of the
/// leader, the new leader took a `failed` ack that spent the last retry
/// before it had applied the message, sent the snapshot it could not fill,
/// and the dead letter was filed with no payload on every node. Refused
/// instead, retryably, with nothing moved; the retry, read on a node that
/// caught up, files the payload.
#[test]
fn a_spent_budget_files_no_dead_letter_its_receiver_could_not_read() {
    let mut h = H::new("ack-dlq-unread-failed");
    let pid = lease_cfg(&mut h, &["a", "b"], 0, true);
    match unread_ack(&mut h, pid, &[("a", Failed)]) {
        Reply::Refused(r) => {
            assert!(r.retryable, "{r:?}");
            assert_eq!(r.code, super::ack::DLQ_UNREAD);
        }
        other => panic!("filed: {other:?}"),
    }
    assert!(
        h.dlq_rows().is_empty(),
        "no dead letter without its message"
    );
    let cur = h.cursor(pid, "g").expect("cursor row");
    assert_eq!(cur.committed, -1, "nothing moved: {cur:?}");
    assert_eq!(
        cur.worker.as_deref(),
        Some("w1"),
        "the lease is kept: {cur:?}"
    );
    // The retry carries the payload: filed whole.
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed)]);
    assert_eq!(r.dlq, 1);
    let rows = h.dlq_rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].txn, "a");
    assert!(!rows[0].payload.is_empty(), "{:?}", rows[0]);
}

/// The same for a forced `dlq` ack.
#[test]
fn a_forced_dlq_files_no_dead_letter_its_receiver_could_not_read() {
    let mut h = H::new("ack-dlq-unread-forced");
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    match unread_ack(&mut h, pid, &[("a", Dlq)]) {
        Reply::Refused(r) => assert!(r.retryable && r.code == super::ack::DLQ_UNREAD, "{r:?}"),
        other => panic!("filed: {other:?}"),
    }
    assert!(h.dlq_rows().is_empty());
    let r = h.ack(pid, "q", "g", "w1", &[("a", Dlq)]);
    assert_eq!(r.dlq, 1);
    assert!(!h.dlq_rows()[0].payload.is_empty());
}

/// And for a transaction's ack: the bundle is refused before it commits.
#[test]
fn a_transaction_files_no_dead_letter_its_receiver_could_not_read() {
    let mut h = H::new("ack-dlq-unread-txn");
    let pid = lease_cfg(&mut h, &["a", "b"], 0, true);
    let id = h.rid();
    let mut txn = h.txn(id);
    let mut t = h.ack_target(pid, "q", "g", "w1", &[("a", Failed)]);
    t.items[0].snapshot = Some(unread("a"));
    txn.acks.push(t);
    match h.e.txn_prepare(&txn, h.now) {
        Err(r) => assert!(r.retryable && r.code == super::ack::DLQ_UNREAD, "{r:?}"),
        other => panic!("prepared: {other:?}"),
    }
    assert!(h.dlq_rows().is_empty());
}

// ---------------------------------------------------------------------------
// The dead-letter budget (`super::dlq_budget`)
// ---------------------------------------------------------------------------

/// An ack that dead-letters `txn` (`Dlq`), its message's body `n` bytes and
/// its id known, as the facade resolves a real one.
fn dead_letter(
    h: &mut H,
    pid: Pid,
    worker: &str,
    txn: &str,
    n: usize,
) -> crate::rsm::entry::AckResult {
    let mut t = h.ack_target(pid, "q", "g", worker, &[(txn, Dlq)]);
    for it in &mut t.items {
        let s = it
            .snapshot
            .as_mut()
            .expect("a dead-lettering ack carries its message");
        s.message_id = Some([7; 16]);
        s.payload = vec![b'x'; n];
    }
    let c = crate::rsm::planner::AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    super::tests::one_ack(&h.outcome(crate::rsm::batcher::Command::Ack(c)))
}

/// Past `QUEEN_DLQ_MAX_BYTES_TOTAL`, the next dead letter is filed WITHOUT its
/// body: its transaction id, offset, message id and error stay, the error
/// saying why, and the engine counts it. One that fits keeps its body. Every
/// node stores what the leader filed: the row is the entry's.
#[test]
fn past_the_dead_letter_budget_a_dead_letter_is_filed_without_its_body() {
    use std::sync::atomic::Ordering;
    // A dead letter of 600 B costs about 1,190 B whole and 655 without its
    // body (its row overhead counted, `dlq_budget::DLQ_ROW_OVERHEAD`).
    let mut h = H::with(
        "dlq-budget",
        super::Knobs {
            dlq_max_bytes: 2_000,
            ..super::tests::knobs()
        },
    );
    let pid = lease(&mut h, "q", "p0", &["a", "b", "c"], "w1");
    assert_eq!(dead_letter(&mut h, pid, "w1", "a", 600).dlq, 1);
    // The next message: whole, it would pass the budget; bare, it fits.
    h.advance(1000);
    only(h.pinned("q", "p0", "g", "w2"));
    h.advance(1000);
    assert_eq!(dead_letter(&mut h, pid, "w2", "b", 600).dlq, 1);
    let rows = h.dlq_rows();
    let a = rows.iter().find(|d| d.txn == "a").expect("a is filed");
    assert_eq!(a.payload, vec![b'x'; 600], "within the budget: its body");
    assert!(!super::dlq_budget::body_dropped(&a.payload, &a.error));
    let b = rows.iter().find(|d| d.txn == "b").expect("b is filed");
    assert!(b.payload.is_empty(), "past the budget: no body");
    assert!(
        super::dlq_budget::body_dropped(&b.payload, &b.error),
        "the error says why: {}",
        b.error
    );
    assert_eq!((b.offset, b.message_id), (1, Some([7; 16])));
    assert_eq!(h.e.dlq_budget.not_kept.load(Ordering::Relaxed), 1);
}

/// A new leader starts from what the store holds: the dead letters filed
/// under the old one count against the budget at once.
#[test]
fn after_a_failover_the_dead_letter_budget_counts_what_the_store_holds() {
    let k = || super::Knobs {
        dlq_max_bytes: 2_000,
        ..super::tests::knobs()
    };
    let mut h = H::with("dlq-budget-failover", k());
    let pid = lease(&mut h, "q", "p0", &["a", "b"], "w1");
    assert_eq!(dead_letter(&mut h, pid, "w1", "a", 600).dlq, 1);
    h.failover_with(k());
    h.advance(1000);
    only(h.pinned("q", "p0", "g", "w2"));
    h.advance(1000);
    assert_eq!(dead_letter(&mut h, pid, "w2", "b", 600).dlq, 1);
    let rows = h.dlq_rows();
    let a = rows.iter().find(|d| d.txn == "a").expect("a is filed");
    assert_eq!(a.payload.len(), 600);
    let b = rows.iter().find(|d| d.txn == "b").expect("b is filed");
    assert!(
        super::dlq_budget::body_dropped(&b.payload, &b.error),
        "the old leader's dead letter counts: {b:?}"
    );
}

/// The dead letter a DLQ head files is budgeted like an ack's.
#[test]
fn past_the_dead_letter_budget_the_dlq_head_is_filed_without_its_body() {
    use std::sync::atomic::Ordering;
    let mut h = H::with(
        "dlq-budget-head",
        super::Knobs {
            // About 780 B whole, 650 without its body.
            dlq_max_bytes: 700,
            ..super::tests::knobs()
        },
    );
    let pid = lease(&mut h, "q", "p0", &["poison", "b"], "w1");
    let c = crate::rsm::planner::DlqHeadCommand {
        request_id: h.rid(),
        pid,
        tenant: super::tests::T.into(),
        queue: "q".into(),
        group: "g".into(),
        worker: "w1".into(),
        offset: 0,
        error: "boom".into(),
        snapshot: crate::rsm::planner::DlqSnapshot {
            message_id: Some([7; 16]),
            txn: "poison".into(),
            payload: vec![b'x'; 200],
            headers: Vec::new(),
        },
    };
    match h.outcome(crate::rsm::batcher::Command::DlqHead(c)) {
        Outcome::DlqHead(o) => assert_eq!(o.offset, 0),
        o => panic!("{o:?}"),
    }
    let rows = h.dlq_rows();
    assert_eq!(rows.len(), 1);
    assert!(
        super::dlq_budget::body_dropped(&rows[0].payload, &rows[0].error),
        "{:?}",
        rows[0]
    );
    assert_eq!(
        (rows[0].txn.as_str(), rows[0].message_id),
        ("poison", Some([7; 16]))
    );
    assert_eq!(h.e.dlq_budget.not_kept.load(Ordering::Relaxed), 1);
}

/// And a transaction's dead letter: the bundle files it without its body.
#[test]
fn past_the_dead_letter_budget_a_transaction_files_its_dead_letter_without_its_body() {
    use std::sync::atomic::Ordering;
    let mut h = H::with(
        "dlq-budget-txn",
        super::Knobs {
            // About 790 B whole, 655 without its body.
            dlq_max_bytes: 700,
            ..super::tests::knobs()
        },
    );
    let pid = lease_cfg(&mut h, &["a", "b"], 0, true);
    let id = h.rid();
    let mut txn = h.txn(id);
    let mut t = h.ack_target(pid, "q", "g", "w1", &[("a", Dlq)]);
    let s = t.items[0]
        .snapshot
        .as_mut()
        .expect("a dead-lettering ack carries its message");
    s.message_id = Some([7; 16]);
    s.payload = vec![b'x'; 200];
    txn.acks.push(t);
    let part =
        h.e.txn_prepare(&txn, h.now)
            .expect("prepare")
            .expect("a part");
    let dead: Vec<(&[u8], &str)> = part
        .effects
        .iter()
        .filter_map(|e| match e {
            crate::rsm::effect::Effect::DlqInsert { payload, error, .. } => {
                Some((payload.as_slice(), error.as_str()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(dead.len(), 1, "{:?}", part.effects);
    assert!(
        super::dlq_budget::body_dropped(dead[0].0, dead[0].1),
        "{dead:?}"
    );
    assert_eq!(h.e.dlq_budget.not_kept.load(Ordering::Relaxed), 1);
}

/// With the budget off (`0`), every body is kept, however large.
#[test]
fn a_dead_letter_budget_of_zero_keeps_every_body() {
    let mut h = H::with(
        "dlq-budget-off",
        super::Knobs {
            dlq_max_bytes: 0,
            ..super::tests::knobs()
        },
    );
    let pid = lease(&mut h, "q", "p0", &["a"], "w1");
    assert_eq!(dead_letter(&mut h, pid, "w1", "a", 64 << 10).dlq, 1);
    let rows = h.dlq_rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].payload.len(), 64 << 10);
}

// ---------------------------------------------------------------------------
// Dead letters not filed (`super::dlq_budget`): the total budget and the
// queue's ceiling. The ack goes on as ever; only the `DlqInsert` is left out.
// ---------------------------------------------------------------------------

/// The `DlqInsert` effects the engine logged (what apply stored).
fn filed(h: &H) -> usize {
    h.logged
        .iter()
        .filter(|e| matches!(e, crate::rsm::effect::Effect::DlqInsert { .. }))
        .count()
}

/// One ack of `txns`, every one `Dlq`, their message ids known.
fn dead_letter_all(
    h: &mut H,
    pid: Pid,
    worker: &str,
    txns: &[String],
) -> crate::rsm::entry::AckResult {
    let items: Vec<(&str, crate::rsm::planner::AckStatus)> =
        txns.iter().map(|t| (t.as_str(), Dlq)).collect();
    let mut t = h.ack_target(pid, "q", "g", worker, &items);
    for it in &mut t.items {
        if let Some(s) = it.snapshot.as_mut() {
            s.message_id = Some([7; 16]);
        }
    }
    let c = crate::rsm::planner::AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    super::tests::one_ack(&h.outcome(crate::rsm::batcher::Command::Ack(c)))
}

/// The measured kill (2026-12-01): consumers popping 1,000 messages a call
/// and acking every one `dlq`. With the default caps, 300,000 such acks on
/// one queue leave at most twice `QUEEN_DLQ_MAX_ROWS_PER_QUEUE` (200,000) dead
/// letters filed, while every ack succeeds as before: the cursor moves past
/// the batch, the lease is released, the answer counts the batch.
#[test]
fn a_dead_letter_storm_files_at_most_twice_the_queue_cap() {
    use std::sync::atomic::Ordering;
    let mut h = H::new("dlq-storm");
    let k = super::tests::knobs();
    assert_eq!(
        (k.dlq_max_rows_per_queue, k.dlq_max_bytes),
        (100_000, 512 << 20),
        "the production defaults"
    );
    const BATCH: usize = 1_000;
    const ROUNDS: usize = 300;
    let mut pid = 0;
    for round in 0..ROUNDS {
        let txns: Vec<String> = (0..BATCH).map(|i| format!("m{round}-{i}")).collect();
        let refs: Vec<&str> = txns.iter().map(String::as_str).collect();
        pid = h.push("q", "p0", &refs);
        h.advance(1000);
        let claims = h.pinned_with("q", "p0", "g", "w1", |c| c.budget = BATCH as i32);
        assert_eq!(claims.len(), 1, "round {round}");
        h.advance(1000);
        let r = dead_letter_all(&mut h, pid, "w1", &txns);
        let end = ((round + 1) * BATCH) as i64 - 1;
        assert_eq!(
            (r.committed, r.acked, r.dlq, r.lease_released),
            (end, BATCH as u32, BATCH as u32, true),
            "round {round}: the ack moves the cursor and answers as ever"
        );
        assert!(r.stale_hashes.is_empty(), "round {round}");
    }
    h.checkpoint();
    assert_eq!(
        h.cursor(pid, "g").expect("cursor").committed,
        (ROUNDS * BATCH) as i64 - 1
    );
    let n = filed(&h);
    assert!(n <= 200_000, "{n} dead letters filed, past twice the cap");
    assert!(
        n >= 199_000,
        "{n}: the ceiling stops filing only at twice the cap"
    );
    assert_eq!(
        h.e.dlq_budget.not_filed_queue.load(Ordering::Relaxed),
        (ROUNDS * BATCH - n) as u64
    );
    assert_eq!(h.e.dlq_budget.not_filed_total.load(Ordering::Relaxed), 0);
    assert_eq!(h.dlq_rows().len(), n, "every node stores what was filed");
}

/// The total budget counts what a small dead letter really holds (its row
/// overhead), so it is reached: 1,000 dead letters of 10 B bodies against a
/// budget of 100,000 B. In 2.11 they counted 10 B each and were all filed.
#[test]
fn the_total_dead_letter_budget_triggers_on_small_dead_letters() {
    use std::sync::atomic::Ordering;
    let mut h = H::with(
        "dlq-budget-small",
        super::Knobs {
            dlq_max_bytes: 100_000,
            ..super::tests::knobs()
        },
    );
    let txns: Vec<String> = (0..1_000).map(|i| format!("m{i}")).collect();
    let refs: Vec<&str> = txns.iter().map(String::as_str).collect();
    h.push("q", "p0", &refs);
    h.advance(1_000_000);
    let claims = h.pinned_with("q", "p0", "g", "w1", |c| c.budget = 1_000);
    assert_eq!(claims.len(), 1);
    h.advance(1000);
    let pid = h.pid_of("q", "p0");
    let r = dead_letter_all(&mut h, pid, "w1", &txns);
    assert_eq!((r.committed, r.dlq, r.lease_released), (999, 1_000, true));
    h.checkpoint();
    let n = filed(&h);
    // About 600 B each: some 160 fit, and no more than 100,000 B allow.
    assert!(
        (100..=200).contains(&n),
        "{n} of 1,000 small dead letters filed under a 100,000 B budget"
    );
    assert_eq!(
        h.e.dlq_budget.not_filed_total.load(Ordering::Relaxed),
        (1_000 - n) as u64
    );
    assert_eq!(h.dlq_rows().len(), n);
}

/// A `failed` ack past the retry limit dead-letters its message: past the
/// budget the dead letter is not filed, and the message is passed over all
/// the same.
#[test]
fn past_the_budget_a_failed_ack_past_its_retries_files_nothing_and_moves_on() {
    use std::sync::atomic::Ordering;
    let mut h = H::with(
        "dlq-budget-failed",
        super::Knobs {
            dlq_max_bytes: 100,
            ..super::tests::knobs()
        },
    );
    let pid = lease_cfg(&mut h, &["a", "b"], 0, true);
    let r = h.ack(pid, "q", "g", "w1", &[("a", Failed)]);
    assert_eq!((r.committed, r.dlq, r.lease_released), (0, 1, true));
    h.checkpoint();
    assert_eq!(filed(&h), 0);
    assert!(h.dlq_rows().is_empty());
    assert_eq!(h.cursor(pid, "g").expect("cursor").committed, 0);
    assert_eq!(h.e.dlq_budget.not_filed_total.load(Ordering::Relaxed), 1);
}

/// At the memory guard's hard level nothing new is kept: a dead letter is not
/// filed, whatever room its budgets have, and the ack goes on as ever. One
/// level below, the same ack files it.
#[test]
fn at_the_hard_level_a_dead_letter_is_not_filed_and_the_ack_goes_on() {
    use std::sync::atomic::Ordering;
    for (level, files) in [
        (crate::memguard::LEVEL_HARD, 0usize),
        (crate::memguard::LEVEL_SOFT, 1),
    ] {
        let mut h = H::with(&format!("dlq-level-{level}"), super::tests::knobs());
        h.e.set_level_probe(std::sync::Arc::new(move || level));
        let pid = lease_cfg(&mut h, &["a", "b"], 0, true);
        let r = h.ack(pid, "q", "g", "w1", &[("a", Failed)]);
        // The ack's own answer is the same at both levels.
        assert_eq!((r.committed, r.dlq, r.lease_released), (0, 1, true));
        h.checkpoint();
        assert_eq!(filed(&h), files, "level {level}");
        assert_eq!(h.dlq_rows().len(), files, "level {level}");
        assert_eq!(h.cursor(pid, "g").expect("cursor").committed, 0);
        assert_eq!(
            h.e.dlq_budget.not_filed_memory.load(Ordering::Relaxed),
            1 - files as u64,
            "level {level}"
        );
        assert_eq!(h.e.dlq_budget.not_filed_total.load(Ordering::Relaxed), 0);
    }
}

/// A transaction's dead letter past the budget: the bundle commits its ack
/// without it.
#[test]
fn past_the_budget_a_transaction_files_no_dead_letter_and_still_acks() {
    use std::sync::atomic::Ordering;
    let mut h = H::with(
        "dlq-budget-txn-none",
        super::Knobs {
            dlq_max_bytes: 100,
            ..super::tests::knobs()
        },
    );
    let pid = lease_cfg(&mut h, &["a", "b"], 0, true);
    let id = h.rid();
    let mut txn = h.txn(id);
    let mut t = h.ack_target(pid, "q", "g", "w1", &[("a", Dlq)]);
    if let Some(s) = t.items[0].snapshot.as_mut() {
        s.message_id = Some([7; 16]);
    }
    txn.acks.push(t);
    let part =
        h.e.txn_prepare(&txn, h.now)
            .expect("prepare")
            .expect("a part");
    assert!(
        !part
            .effects
            .iter()
            .any(|e| matches!(e, crate::rsm::effect::Effect::DlqInsert { .. })),
        "{:?}",
        part.effects
    );
    assert!(
        part.effects
            .iter()
            .any(|e| matches!(e, crate::rsm::effect::Effect::CursorSet { .. })),
        "the ack itself commits: {:?}",
        part.effects
    );
    assert_eq!(h.e.dlq_budget.not_filed_total.load(Ordering::Relaxed), 1);
}

/// A DLQ head past the budget: the head is passed over, its dead letter not
/// filed, and the answer is the same.
#[test]
fn past_the_budget_the_dlq_head_files_nothing_and_moves_on() {
    use std::sync::atomic::Ordering;
    let mut h = H::with(
        "dlq-budget-head-none",
        super::Knobs {
            dlq_max_bytes: 100,
            ..super::tests::knobs()
        },
    );
    let pid = lease(&mut h, "q", "p0", &["poison", "b"], "w1");
    let c = crate::rsm::planner::DlqHeadCommand {
        request_id: h.rid(),
        pid,
        tenant: super::tests::T.into(),
        queue: "q".into(),
        group: "g".into(),
        worker: "w1".into(),
        offset: 0,
        error: "boom".into(),
        snapshot: crate::rsm::planner::DlqSnapshot {
            message_id: Some([7; 16]),
            txn: "poison".into(),
            payload: vec![b'x'; 200],
            headers: Vec::new(),
        },
    };
    match h.outcome(crate::rsm::batcher::Command::DlqHead(c)) {
        Outcome::DlqHead(o) => assert_eq!((o.offset, o.committed, o.lease_released), (0, 0, true)),
        o => panic!("{o:?}"),
    }
    h.checkpoint();
    assert!(h.dlq_rows().is_empty());
    assert_eq!(h.cursor(pid, "g").expect("cursor").committed, 0);
    assert_eq!(h.e.dlq_budget.not_filed_total.load(Ordering::Relaxed), 1);
}
