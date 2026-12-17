//! A step across namespaces in the consumption engine ([`super::steps`]):
//! its part's acks reserved under the step's id until its finish, across the
//! transaction TTL and across a change of leader.

use serde_json::json;

use crate::frames::uuid_bytes_to_string;
use crate::namespaces::{
    cross_done_key, cross_pin_key, cross_prep_key, CROSS_INDEX_TENANT, CROSS_KV_NS,
};
use crate::rsm::batcher::{Command, Reply};
use crate::rsm::effect::Effect;
use crate::rsm::entry::RequestId;
use crate::rsm::planner::{AckCommand, AckStatus};
use crate::rsm::store::Store;

use super::tests::{knobs, only, H, T};
use super::{TxnPart, RESERVED};

fn put(tenant: &str, key: String, value: serde_json::Value) -> Effect {
    Effect::KvPut {
        tenant: tenant.to_string(),
        ns: CROSS_KV_NS.to_string(),
        key,
        value: serde_json::to_vec(&value).expect("json"),
        version: 1,
        expires_at_us: None,
        created_at_us: 0,
        updated_at_us: 0,
    }
}

fn delete(tenant: &str, key: String) -> Effect {
    Effect::KvDelete {
        tenant: tenant.to_string(),
        ns: CROSS_KV_NS.to_string(),
        key,
    }
}

/// The cursors a part's rows write.
fn pins(part: &TxnPart) -> Vec<(u64, String)> {
    part.effects
        .iter()
        .filter_map(|e| match e {
            Effect::CursorSet { pid, group, .. } => Some((*pid, group.clone())),
            _ => None,
        })
        .collect()
}

/// What a step's prepare logs beside its part (`planner/cross.rs`): its line
/// in the steps' index and a pin per cursor it reserved.
fn prepare_rows(step: &RequestId, part: &TxnPart) -> Vec<Effect> {
    let s = uuid_bytes_to_string(step);
    let mut out = vec![put(
        CROSS_INDEX_TENANT,
        cross_prep_key(&s),
        json!({"tenant": T, "deadlineUs": 0}),
    )];
    for (pid, group) in pins(part) {
        out.push(put(
            CROSS_INDEX_TENANT,
            cross_pin_key(pid, &group),
            json!({"step": s, "tenant": T}),
        ));
    }
    out
}

/// What a step's finish logs (`planner/cross.rs`): on commit the rows its
/// prepare computed, then its finished mark, then its index line and pins go.
fn finish_rows(step: &RequestId, part: &TxnPart, commit: bool) -> Vec<Effect> {
    let s = uuid_bytes_to_string(step);
    let mut out = if commit {
        part.effects.clone()
    } else {
        Vec::new()
    };
    out.push(put(T, cross_done_key(&s), json!({ "commit": commit })));
    out.push(delete(CROSS_INDEX_TENANT, cross_prep_key(&s)));
    for (pid, group) in pins(part) {
        out.push(delete(CROSS_INDEX_TENANT, cross_pin_key(pid, &group)));
    }
    out
}

/// `w1`'s step that acks every message of `q/p0` it leases (one-second
/// leases), prepared under the step's id: `(pid, step, part)`.
fn prepare_step(h: &mut H, deadline_in_us: i64) -> (u64, RequestId, TxnPart) {
    let pid = h.push("q", "p0", &["a", "b"]);
    let claim = only(h.wildcard_with("q", "g", "w1", |c| c.lease_seconds = 1));
    assert_eq!((claim.start_offset, claim.end_offset), (0, 1));
    h.checkpoint();
    let step = h.rid();
    let mut txn = h.txn(step);
    txn.acks.push(h.ack_target(
        pid,
        "q",
        "g",
        "w1",
        &[("a", AckStatus::Ok), ("b", AckStatus::Ok)],
    ));
    let part =
        h.e.txn_prepare(&txn, h.now)
            .expect("prepared")
            .expect("a consumption half");
    h.e.hold_for_step(&step, h.now + deadline_in_us);
    (pid, step, part)
}

/// An ack of `a` by `w1`, outside the step.
fn outside_ack(h: &mut H, pid: u64) -> Reply {
    let t = h.ack_target(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]);
    let c = AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    h.serve(Command::Ack(c))
}

/// Whether a pop of `q` finds nothing, twice: a part this pop builds arms
/// its lease's timer on the engine's own clock, which this harness does not
/// move, so a lease that ran out is seen at the tick after.
fn nothing_comes(h: &mut H) -> bool {
    let first = h.wildcard("q", "g", "w2");
    h.e.tick(h.now);
    first.is_empty() && h.wildcard("q", "g", "w3").is_empty()
}

fn refused_reserved(r: &Reply) -> bool {
    matches!(r, Reply::Refused(r) if r.retryable && r.code == RESERVED)
}

/// A step's reservation is no transaction's: it outlives
/// `QUEEN_CONSUME_TXN_TTL_MS` (30 s here), held until the step finishes, and
/// its finish makes its rows the part's state.
#[test]
fn a_steps_reservation_outlives_the_transaction_ttl_and_ends_with_its_finish() {
    let mut h = H::new("step-ttl");
    let (pid, step, part) = prepare_step(&mut h, 120_000_000);
    h.apply(&prepare_rows(&step, &part));
    // 31 s on: a transaction's reservation would have gone (and the lease
    // with it); the step still holds the part.
    h.advance(31_000_000);
    assert!(refused_reserved(&outside_ack(&mut h, pid)));
    assert!(nothing_comes(&mut h), "no pop takes it");
    assert!(h.e.holds_reservation(&step));
    // Its finish: its rows, then its mark.
    h.apply(&finish_rows(&step, &part, true));
    assert!(!h.e.holds_reservation(&step));
    assert!(
        h.e.step_settled(&step),
        "a prepare of it again reserves nothing"
    );
    h.checkpoint();
    assert_eq!(h.cursor(pid, "g").expect("a row").committed, 1);
    h.push("q", "p0", &["c"]);
    let next = only(h.wildcard("q", "g", "w2"));
    assert_eq!((next.start_offset, next.end_offset), (2, 2), "only c");
}

/// A step's reservation whose prepare was never logged goes once its
/// deadline is long past and the store holds no prepared part of it; one
/// whose part is prepared here stays, for its finish.
#[test]
fn a_steps_reservation_goes_past_its_deadline_only_when_nothing_was_prepared() {
    // Never logged: let go, and its messages come again.
    let mut h = H::new("step-lost");
    let (_pid, step, _part) = prepare_step(&mut h, 1_000_000);
    h.advance(1_000_000 + 30_000_000 + 1);
    // (The release arms the part on the engine's own clock, which this
    // harness does not move: its lease's timer fires at the next tick.)
    h.e.tick(h.now);
    let again = only(h.wildcard("q", "g", "w2"));
    assert_eq!(again.worker, "w2");
    assert_eq!((again.start_offset, again.end_offset), (0, 1));
    assert!(!h.e.holds_reservation(&step));

    // Prepared here: kept past it (the resolver finishes it).
    let mut h = H::new("step-kept");
    let (_pid, step, part) = prepare_step(&mut h, 1_000_000);
    h.apply(&prepare_rows(&step, &part));
    h.advance(1_000_000 + 30_000_000 + 1);
    assert!(nothing_comes(&mut h));
    assert!(h.e.holds_reservation(&step));
}

/// The leader changes between a step's prepare and its finish: the new one
/// holds the part for the step (its pin), and takes the rows its finish
/// writes — rows of its own term, which it does not adopt as a rule — so
/// the acked messages never come again, and no checkpoint writes the old
/// cursor back.
#[test]
fn a_new_leader_holds_a_steps_parts_and_takes_the_rows_of_its_finish() {
    let mut h = H::new("step-failover");
    let (pid, step, part) = prepare_step(&mut h, 120_000_000);
    h.apply(&prepare_rows(&step, &part));
    h.failover_at(knobs(), 100);
    // The lease ran out (its grace too): unpinned, a and b would go to w2.
    h.advance(3_000_000);
    assert!(nothing_comes(&mut h), "the step holds it");
    assert!(refused_reserved(&outside_ack(&mut h, pid)));
    assert!(
        h.e.step_settled(&step),
        "pinned: a prepare again reserves nothing"
    );
    // The finish, logged in the new leader's term.
    h.apply_at(&finish_rows(&step, &part, true), 101);
    assert!(nothing_comes(&mut h), "a and b were acked");
    h.push("q", "p0", &["c"]);
    let next = only(h.wildcard("q", "g", "w2"));
    assert_eq!((next.start_offset, next.end_offset), (2, 2), "only c");
    h.checkpoint();
    assert_eq!(h.cursor(pid, "g").expect("a row").committed, 1);
}

/// A pinned part nobody built before its step finished is built from the
/// finish's row: the entry's store commit may not be visible yet when a pop
/// builds it, and the store's row is the one before the step.
#[test]
fn a_part_built_after_its_steps_finish_is_built_from_the_finishs_row() {
    let mut h = H::new("step-unbuilt");
    let (_pid, step, part) = prepare_step(&mut h, 120_000_000);
    h.apply(&prepare_rows(&step, &part));
    h.failover_at(knobs(), 100);
    // Reported by apply, not committed yet.
    for e in finish_rows(&step, &part, true) {
        h.e.on_effect(&e, 101);
    }
    h.advance(3_000_000);
    assert!(
        nothing_comes(&mut h),
        "built from the finish's row, not the store's older one"
    );
}

/// A pin whose step is not prepared here any more (its finish did not take
/// it away: a node that does not know pins finished it) holds nothing.
#[test]
fn a_pin_left_by_a_finished_step_holds_nothing() {
    let mut h = H::new("step-stale-pin");
    let (_pid, step, part) = prepare_step(&mut h, 120_000_000);
    h.apply(&prepare_rows(&step, &part));
    // Finished without its pins going: only its index line goes.
    let s = uuid_bytes_to_string(&step);
    h.apply(&[delete(CROSS_INDEX_TENANT, cross_prep_key(&s))]);
    h.failover_at(knobs(), 100);
    let after = h.store.read(|r| {
        use crate::rsm::store::TypedReads;
        let mut pins = Vec::new();
        r.scan_kv(
            CROSS_INDEX_TENANT,
            CROSS_KV_NS,
            "a/",
            None,
            100,
            &mut |k, _| {
                pins.push(k.to_string());
                true
            },
        )?;
        let line = r.kv(CROSS_INDEX_TENANT, CROSS_KV_NS, &cross_prep_key(&s))?;
        Ok((pins, line.is_some()))
    });
    assert!(
        !h.e.step_settled(&step),
        "no pin left (the store after: {after:?}; read error: {:?}; pins: {}; failed in 2 \
         full-suite runs on 12-17, never alone)",
        h.e.pins_read_error_for_test(),
        h.e.pins_for_test()
    );
    h.advance(3_000_000);
    // The lease ran out: a and b go out again (a pop that builds the part
    // sees its lease end at a later tick: a few pops, with ticks between).
    let mut got = Vec::new();
    for _ in 0..20 {
        h.e.tick(h.now);
        got = h.wildcard("q", "g", "w2");
        if !got.is_empty() {
            break;
        }
        h.advance(10_000);
    }
    assert_eq!(got.len(), 1, "a and b go out again: {got:?}");
}

/// An aborted step's parts are let go by a new leader as they were.
#[test]
fn a_new_leader_lets_an_aborted_steps_parts_go_as_they_were() {
    let mut h = H::new("step-abort");
    let (_pid, step, part) = prepare_step(&mut h, 120_000_000);
    h.apply(&prepare_rows(&step, &part));
    h.failover_at(knobs(), 100);
    h.advance(3_000_000);
    assert!(nothing_comes(&mut h), "the step holds it");
    h.apply_at(&finish_rows(&step, &part, false), 101);
    h.e.tick(h.now);
    let again = only(h.wildcard("q", "g", "w4"));
    assert_eq!(again.worker, "w4");
    assert_eq!(
        (again.start_offset, again.end_offset),
        (0, 1),
        "a and b again"
    );
}

/// The stale-pin case of [`a_pin_left_by_a_finished_step_holds_nothing`],
/// over and over on 8 threads for 90 s INSIDE the test process (it failed in
/// 2 of 8 full-suite runs on 12-17 and never in separate processes). Runs
/// only with `QUEEN_STALE_PIN_STRESS=1`, beside the whole suite.
#[test]
fn stale_pin_stress() {
    if std::env::var("QUEEN_STALE_PIN_STRESS").is_err() {
        return;
    }
    let threads: Vec<_> = (0..8)
        .map(|t| {
            std::thread::spawn(move || {
                let end = std::time::Instant::now() + std::time::Duration::from_secs(90);
                let mut n = 0u64;
                while std::time::Instant::now() < end {
                    let mut h = H::new(&format!("stale-stress-{t}"));
                    let (_pid, step, part) = prepare_step(&mut h, 120_000_000);
                    h.apply(&prepare_rows(&step, &part));
                    let s = uuid_bytes_to_string(&step);
                    h.apply(&[delete(CROSS_INDEX_TENANT, cross_prep_key(&s))]);
                    h.failover_at(knobs(), 100);
                    if h.e.step_settled(&step) {
                        let line = h.store.read(|r| {
                            use crate::rsm::store::TypedReads;
                            r.kv(CROSS_INDEX_TENANT, CROSS_KV_NS, &cross_prep_key(&s))
                                .map(|x| x.is_some())
                        });
                        panic!(
                            "thread {t}, run {n}: a stale pin kept; index line now: {line:?}; \
                             read error: {:?}; pins: {}",
                            h.e.pins_read_error_for_test(),
                            h.e.pins_for_test()
                        );
                    }
                    n += 1;
                }
                n
            })
        })
        .collect();
    let runs: u64 = threads
        .into_iter()
        .map(|t| t.join().expect("a stress thread"))
        .sum();
    eprintln!("stale_pin_stress: {runs} runs, no stale pin kept");
}
