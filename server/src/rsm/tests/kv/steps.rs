//! The KV conditions of a part of a step across namespaces
//! (`planner/cross.rs`): its finish judges them as its prepare did.
//!
//! Until 2026-12-29 the finish took every condition off. One that was not
//! `required` was then ignored: the prepare had voted yes, and the finish
//! wrote over the value it had not matched and answered `applied: true`.

use super::super::planner_harness::effects;
use super::*;
use crate::rsm::batcher::TxnOutcome;
use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
use crate::rsm::planner::txn::TxnCommand;
use crate::rsm::planner::{cross, NoCause};

const STEP: &str = "01a29300-0000-7000-8000-000000000001";

/// A cell whose cluster reads the commands of a step.
fn cell(tag: &str) -> Cell {
    let mut c = Cell::new(tag);
    let version = Effect::ClusterVersionSet {
        version: u32::from(crate::rsm::effect::VERSION_10),
    };
    assert!(c.run(&[effects(1, vec![version])]).logged);
    c
}

fn step(id: u64, op: CatalogOp) -> Cmd {
    Cmd::Catalog(CatalogCommand {
        request_id: rid(id),
        tenant: TENANT.into(),
        op,
    })
}

fn part(ops: &Value) -> Vec<u8> {
    let part = TxnCommand {
        kv: ops_for(TENANT, ops),
        ..txn(900)
    };
    postcard::to_allocvec(&part).expect("a part")
}

fn prepare(c: &mut Cell, ops: &Value) {
    let op = CatalogOp::CrossPrepare {
        step: STEP.into(),
        body: "{}".into(),
        cmd: part(ops),
        deadline_us: c.now() + 3_600 * SEC,
        groups: vec![0, 1],
        decider: Some(1),
    };
    let cycle = c.run(&[step(901, op)]);
    let plan = cycle.plan(0);
    assert!(matches!(plan, Ok(Plan::Logged { .. })), "{plan:?}");
}

/// The verdicts of the finish, one for each op of the part.
fn finish(c: &mut Cell, ops: &Value) -> Vec<KvWrite> {
    let op = CatalogOp::CrossFinish {
        step: STEP.into(),
        commit: true,
        cmd: part(ops),
    };
    let cycle = c.run(&[step(902, op)]);
    let kv = TxnOutcome::from_outcome(&cycle.outcome(0))
        .expect("a part's outcome")
        .kv;
    assert!(kv.failed.is_none(), "every group commits: {:?}", kv.failed);
    let verdict = |o: KvOpOutcome| match o {
        KvOpOutcome::Write(w) => w,
        other => panic!("a verdict: {other:?}"),
    };
    kv.results.into_iter().map(verdict).collect()
}

fn num(c: &Cell, key: &str) -> Option<Value> {
    row(c, "s", key).map(|r| serde_json::from_slice(&r.value).expect("JSON"))
}

/// Keys whose time comes between the prepare and the finish. The step is
/// committed in its other group by then, so what held at the prepare holds at
/// the finish: a `required` condition that failed there would drop this whole
/// part, and leave the step done in one group only. The sweep leaves the held
/// keys, and takes them once the step let them go.
#[test]
fn a_part_is_judged_as_of_its_prepare_when_its_keys_expire_before_its_finish() {
    let mut c = cell("kv-step-expired");
    let seeded = results(
        &mut c,
        2,
        json!([
            {"op":"put","ns":"s","key":"lock","value":"me","ttlSeconds":1},
            {"op":"put","ns":"s","key":"state","value":"old","ttlSeconds":1},
            {"op":"put","ns":"s","key":"left","value":5,"ttlSeconds":1},
            {"op":"put","ns":"s","key":"there","value":"theirs","ttlSeconds":1},
            {"op":"put","ns":"s","key":"other","value":1,"ttlSeconds":1},
        ]),
    );
    let ops = json!([
        {"op":"check","ns":"s","key":"lock","expect":version(&seeded[0]),"required":true},
        {"op":"put","ns":"s","key":"state","value":"new","ttlSeconds":600,
         "expect":version(&seeded[1]),"required":true},
        {"op":"incr","ns":"s","key":"left","delta":-1,"min":0,"ttlSeconds":600,"required":true},
        {"op":"putIfAbsent","ns":"s","key":"there","value":"mine","ttlSeconds":600},
        {"op":"put","ns":"s","key":"sent","value":1,"ttlSeconds":600},
    ]);
    prepare(&mut c, &ops);
    c.advance(5 * SEC);
    c.run(&[Cmd::KvSweep { id: 20, limit: 16 }]);
    assert!(row(&c, "s", "other").is_none(), "no step holds it");
    for held in ["lock", "state", "left", "there"] {
        assert!(row(&c, "s", held).is_some(), "swept while held: {held}");
    }

    let done = finish(&mut c, &ops);
    let applied: Vec<bool> = done.iter().map(|w| w.applied).collect();
    assert_eq!(applied, [true, true, true, false, true], "{done:?}");
    assert_eq!(done[3].reason, Some(KvReason::Exists));
    assert_eq!(num(&c, "state"), Some(json!("new")));
    assert_eq!(num(&c, "left"), Some(json!(4)), "4 left, in its old window");
    assert_eq!(num(&c, "there"), Some(json!("theirs")));
    assert_eq!(num(&c, "sent"), Some(json!(1)));

    c.run(&[Cmd::KvSweep { id: 21, limit: 16 }]);
    for gone in ["lock", "left", "there"] {
        assert!(row(&c, "s", gone).is_none(), "let go, and expired: {gone}");
    }
}

/// The sweep that passed a held key over comes back to it, though the walk
/// over the index is behind its place: the steps that go on with one overlay
/// find it when the step lets it go.
#[test]
fn the_sweep_comes_back_to_a_key_a_step_held() {
    let mut c = cell("kv-step-swept-later");
    results(
        &mut c,
        2,
        json!([
            {"op":"put","ns":"s","key":"held","value":1,"ttlSeconds":1},
            {"op":"put","ns":"s","key":"free","value":1,"ttlSeconds":2},
        ]),
    );
    let ops = json!([{"op":"check","ns":"s","key":"held","expect":0}]);
    prepare(&mut c, &ops);
    c.advance(5 * SEC);
    let let_go = CatalogOp::CrossFinish {
        step: STEP.into(),
        commit: false,
        cmd: part(&ops),
    };
    let cycle = c.run(&[
        Cmd::KvSweep { id: 30, limit: 16 },
        step(31, let_go),
        Cmd::KvSweep { id: 32, limit: 16 },
    ]);
    let let_go = cycle.plan(1);
    assert!(matches!(let_go, Ok(Plan::Logged { .. })), "{let_go:?}");
    let swept = |i: usize| match cycle.plan(i) {
        Ok(Plan::Logged { effects, .. }) => effects
            .iter()
            .filter_map(|e| match e {
                Effect::KvDelete { key, .. } => Some(key.clone()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        Ok(_) => Vec::new(),
        Err(e) => panic!("sweep {i}: {e:?}"),
    };
    assert_eq!(swept(0), ["free"]);
    assert_eq!(swept(2), ["held"]);
}

/// A part whose `required` condition does not hold is refused with the
/// condition: which op of the part lost it, why, and what the row is, as one
/// sub-cluster answers a whole transaction. Until 2026-12-30 the refusal had a
/// sentence only. A key another step holds is busy, which says nothing of the
/// row.
#[test]
fn a_prepares_no_names_the_condition_that_lost() {
    let mut c = cell("kv-step-lost");
    let seeded = results(
        &mut c,
        2,
        json!([
            {"op":"put","ns":"s","key":"a","value":1,"ttlSeconds":600},
            {"op":"put","ns":"s","key":"b","value":{"owner":"w2"},"ttlSeconds":600},
        ]),
    );
    let asked = |c: &mut Cell, step_id: &str, ops: Value| {
        let op = CatalogOp::CrossPrepare {
            step: step_id.into(),
            body: "{}".into(),
            cmd: part(&ops),
            deadline_us: c.now() + 3_600 * SEC,
            groups: vec![0, 1],
            decider: Some(1),
        };
        let cycle = c.run(&[step(903, op)]);
        assert!(!cycle.logged, "a refusal writes nothing");
        cycle.plan(0).clone()
    };
    let ops = json!([
        {"op":"put","ns":"s","key":"a","value":2,"ttlSeconds":600},
        {"op":"put","ns":"s","key":"b","value":3,"ttlSeconds":600,
         "expect":version(&seeded[0]),"required":true},
    ]);
    match asked(&mut c, STEP, ops) {
        Ok(Plan::Refused(r)) => {
            assert_eq!(r.code, cross::VOTE_NO);
            assert_eq!(
                r.message,
                "kv_precondition: a required KV precondition does not hold"
            );
            let lost = KvPrecondition {
                index: 1,
                reason: KvReason::Version,
                version: version(&seeded[1]),
                value: Some(br#"{"owner":"w2"}"#.to_vec()),
            };
            assert_eq!(r.cause.as_deref(), Some(&NoCause::Lost(lost)));
        }
        other => panic!("{other:?}"),
    }

    let holds = json!([{"op":"put","ns":"s","key":"b","value":4,"ttlSeconds":600}]);
    prepare(&mut c, &holds);
    let ops = json!([{"op":"put","ns":"s","key":"b","value":5,"ttlSeconds":600,
                      "expect":777_777,"required":true}]);
    match asked(&mut c, "01a29300-0000-7000-8000-000000000002", ops) {
        Err(r) => assert_eq!((r.code.as_str(), r.cause), (cross::VOTE_BUSY, None)),
        other => panic!("{other:?}"),
    }
}
