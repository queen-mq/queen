//! A reading queue reads the history of a source once: when a configure that
//! says `start: "all"` adds the source (GH#167).
//!
//! `mode: replace` builds a queue's configuration from nothing, and until
//! 2026-12-30 the place of the reading went with the old one. With
//! `start: "all"` each replacement read the whole history again; without, during
//! a reading, it was refused for ever, as a lost leader lease. A merge did the
//! first half when the list of sources changed in any way.
//!
//! The sources here have no dedup window, and neither has a queue that reads
//! them: a message read twice is in the queue twice.

use super::*;
use crate::rsm::effect::{Effect, QueueConfig, RouteCfg, SourceRule};
use crate::rsm::store::TypedReads;

const TENANT: &str = crate::config::DEFAULT_TENANT;
const MODES: [&str; 2] = ["merge", "replace"];

async fn source(facade: &RaftFacade, queue: &str, ids: std::ops::Range<u32>) {
    let body = json!({"queue": queue, "options": {"dedupWindowSeconds": 0}});
    let (status, out) = configure(facade, body).await;
    assert_eq!(status, 200, "{out}");
    say(facade, queue, ids).await;
}

/// Messages `<queue>-<n>` into the one partition of `queue`.
async fn say(facade: &RaftFacade, queue: &str, ids: std::ops::Range<u32>) {
    let items: Vec<Value> = ids
        .map(|n| {
            json!({"queue": queue, "partition": "p0", "transactionId": format!("{queue}-{n}"),
                   "payload": {}})
        })
        .collect();
    let out = push(facade, Value::Array(items)).await;
    for one in out.as_array().expect("one answer an item") {
        assert_eq!(one["status"], "queued", "{out}");
    }
}

/// Configure `queue` with `options`, which must be taken, and end any reading
/// at once.
async fn set(facade: &RaftFacade, mode: &str, queue: &str, options: Value) {
    let body = json!({"queue": queue, "mode": mode, "options": options});
    let (status, out) = configure(facade, body).await;
    assert_eq!(status, 200, "{mode} {queue}: {out}");
    assert_eq!(out["catchingUp"], false, "{mode} {queue}: {out}");
}

/// The ids of what `queue` holds, popped and acked, sorted.
async fn holds(facade: &RaftFacade, queue: &str) -> Vec<String> {
    let mut ids: Vec<String> = drain(facade, queue)
        .await
        .iter()
        .map(|m| m["transactionId"].as_str().expect("an id").to_string())
        .collect();
    ids.sort();
    ids
}

fn pid(facade: &RaftFacade, queue: &str) -> u64 {
    facade
        .with_store_for_test(|r| r.pid_of(TENANT, queue, "p0"))
        .expect("the partition")
}

async fn config(facade: &RaftFacade, queue: &str) -> QueueConfig {
    facade
        .queue_config_of(TENANT, queue)
        .await
        .expect("a read")
        .expect("the queue")
}

fn reading(like: &QueueConfig, source: &str) -> QueueConfig {
    let mut cfg = like.clone();
    cfg.route = Some(Box::new(RouteCfg {
        sources: vec![SourceRule {
            queue: source.to_string(),
            where_json: "[]".to_string(),
        }],
        catching_up: true,
        ..Default::default()
    }));
    cfg
}

/// `queue` as a reading that ran out of its ten seconds leaves it: it reads
/// `source`, has got to message `to`, and has more to read.
async fn half_read(facade: &RaftFacade, source: &str, queue: &str, to: u64) {
    let upsert = |cfg: QueueConfig| {
        vec![Effect::QueueUpsert {
            tenant: TENANT.to_string(),
            queue: queue.to_string(),
            cfg,
        }]
    };
    let made = reading(&config(facade, source).await, source);
    let sent = facade.submit_effects_for_test(&ctx(), upsert(made)).await;
    sent.expect("a queue that reads");
    let mut cfg = config(facade, queue).await;
    cfg.route_mut().marks = vec![(pid(facade, source), to)];
    let sent = facade.submit_effects_for_test(&ctx(), upsert(cfg)).await;
    sent.expect("where it got to");
    let is = config(facade, queue).await;
    let route = is.route().expect("a reader");
    assert!(route.catching_up && route.marks.len() == 1, "{route:?}");
}

/// The case of the issue: the same replacement, sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_replacement_reads_no_history_twice() {
    let (facade, _dir) = open("once-replace").await;
    source(&facade, "src", 0..3).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        let options = json!({"from": "src", "start": "all"});
        set(&facade, mode, &rd, options.clone()).await;
        assert_eq!(
            holds(&facade, &rd).await,
            ["src-0", "src-1", "src-2"],
            "{mode}: the first configure reads the history"
        );
        for _ in 0..2 {
            set(&facade, mode, &rd, options.clone()).await;
            assert!(
                holds(&facade, &rd).await.is_empty(),
                "{mode}: the same configure reads the history again"
            );
        }
    }
    say(&facade, "src", 3..4).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        assert_eq!(holds(&facade, &rd).await, ["src-3"], "{mode}: a live one");
    }
}

/// A replacement during a reading goes on from where it is, whether it asks for
/// the history again or not, and takes live messages after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_replacement_goes_on_with_an_unfinished_reading() {
    let (facade, _dir) = open("once-unfinished").await;
    source(&facade, "src", 0..3).await;
    let mut queues = Vec::new();
    for mode in MODES {
        for options in [
            json!({"from": "src"}),
            json!({"from": "src", "start": "now"}),
            json!({"from": "src", "start": "all"}),
        ] {
            let rd = format!("rd-{}", queues.len());
            half_read(&facade, "src", &rd, 2).await;
            set(&facade, mode, &rd, options.clone()).await;
            assert_eq!(
                holds(&facade, &rd).await,
                ["src-2"],
                "{mode} {options}: only what was left"
            );
            queues.push(rd);
        }
    }
    say(&facade, "src", 3..4).await;
    for rd in queues {
        assert_eq!(holds(&facade, &rd).await, ["src-3"], "{rd}: a live one");
    }
}

/// `start: "all"` with a list that has one more source reads that source alone.
/// What comes to the others meanwhile is in the queue once.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn only_an_added_source_is_read_from_its_start() {
    let (facade, _dir) = open("once-added").await;
    for mode in MODES {
        let (a, b, rd) = (
            format!("a-{mode}"),
            format!("b-{mode}"),
            format!("rd-{mode}"),
        );
        source(&facade, &a, 0..2).await;
        source(&facade, &b, 0..2).await;
        set(&facade, mode, &rd, json!({"from": a, "start": "all"})).await;
        assert_eq!(holds(&facade, &rd).await.len(), 2);
        say(&facade, &a, 2..3).await;
        set(&facade, mode, &rd, json!({"from": [a, b], "start": "all"})).await;
        say(&facade, &a, 3..4).await;
        say(&facade, &b, 2..3).await;
        let want = [
            format!("{a}-2"),
            format!("{a}-3"),
            format!("{b}-0"),
            format!("{b}-1"),
            format!("{b}-2"),
        ];
        assert_eq!(holds(&facade, &rd).await, want, "{mode}");
    }
}

/// The same sources in another order, or fewer of them, are no new ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_removed_or_reordered_source_reads_nothing_again() {
    let (facade, _dir) = open("once-fewer").await;
    source(&facade, "a", 0..2).await;
    source(&facade, "b", 0..2).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        set(
            &facade,
            mode,
            &rd,
            json!({"from": ["a", "b"], "start": "all"}),
        )
        .await;
        assert_eq!(holds(&facade, &rd).await.len(), 4);
        for from in [json!(["b", "a"]), json!(["a"])] {
            set(&facade, mode, &rd, json!({"from": from, "start": "all"})).await;
            assert!(
                holds(&facade, &rd).await.is_empty(),
                "{mode}, from {from}: read again"
            );
        }
        // One that comes back is new: nothing says that it was read before.
        set(
            &facade,
            mode,
            &rd,
            json!({"from": ["a", "b"], "start": "all"}),
        )
        .await;
        assert_eq!(holds(&facade, &rd).await, ["b-0", "b-1"], "{mode}");
    }
}

/// A source added without `start` is read from that moment on, also while the
/// queue still reads the history of another.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_source_added_without_start_during_a_reading_begins_now() {
    let (facade, _dir) = open("once-added-now").await;
    source(&facade, "a", 0..3).await;
    source(&facade, "b", 0..2).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        half_read(&facade, "a", &rd, 1).await;
        set(&facade, mode, &rd, json!({"from": ["a", "b"]})).await;
        assert_eq!(holds(&facade, &rd).await, ["a-1", "a-2"], "{mode}");
    }
    say(&facade, "b", 2..3).await;
    for mode in MODES {
        let rd = format!("rd-{mode}");
        assert_eq!(holds(&facade, &rd).await, ["b-2"], "{mode}: a live one");
    }
}

/// A queue that stops reading keeps nothing of the reading.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_queue_that_stops_reading_keeps_no_place() {
    let (facade, _dir) = open("once-stopped").await;
    source(&facade, "src", 0..3).await;
    for (mode, options) in [("merge", json!({"from": null})), ("replace", json!({}))] {
        let rd = format!("rd-{mode}");
        half_read(&facade, "src", &rd, 2).await;
        let body = json!({"queue": rd, "mode": mode, "options": options});
        let (status, out) = configure(&facade, body).await;
        assert_eq!(status, 200, "{mode}: {out}");
        let cfg = config(&facade, &rd).await;
        assert!(cfg.route.is_none(), "{mode}: {:?}", cfg.route);
        let readers = config(&facade, "src").await;
        let readers = readers.route().map(|r| r.readers.clone());
        assert!(
            !readers.unwrap_or_default().contains(&rd),
            "{mode}: still among its source's readers"
        );
    }
}

/// `where`, `partitionBy` and `start` say how to read sources that a
/// replacement does not name.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_replacement_that_names_no_source_says_what_is_missing() {
    let (facade, _dir) = open("once-no-from").await;
    source(&facade, "src", 0..1).await;
    set(&facade, "merge", "rd", json!({"from": "src"})).await;
    for options in [
        json!({"where": "data.a = 1"}),
        json!({"partitionBy": "data.a"}),
        json!({"start": "all"}),
    ] {
        let body = json!({"queue": "rd", "mode": "replace", "options": options});
        let (status, out) = configure(&facade, body).await;
        assert_eq!(status, 400, "{out}");
        assert!(
            out["error"]
                .as_str()
                .unwrap_or_default()
                .contains("name its sources with from"),
            "{options}: {out}"
        );
    }
}

mod planned {
    //! What the planner makes of an upsert, whoever sent it and however old the
    //! copy is that it was made from.

    use super::super::super::planner_harness::{effects, push, qcfg, rid, Cell, BASE_US, TENANT};
    use super::*;
    use crate::rsm::planner::{EffectsCommand, Overlay, Plan, PlanConfig, Planned, Planner};
    use crate::rsm::store::Store;

    fn upsert(queue: &str, cfg: QueueConfig) -> Effect {
        Effect::QueueUpsert {
            tenant: TENANT.to_string(),
            queue: queue.to_string(),
            cfg,
        }
    }

    /// The route the plan gives `queue`.
    fn route_of(plan: &Planned, queue: &str) -> RouteCfg {
        let Ok(Plan::Logged { effects, .. }) = plan else {
            panic!("not planned: {plan:?}");
        };
        effects
            .iter()
            .find_map(|e| match e {
                Effect::QueueUpsert { queue: q, cfg, .. } if q == queue => {
                    Some(cfg.route().cloned().unwrap_or_default())
                }
                _ => None,
            })
            .expect("an upsert of the queue")
    }

    /// Sources `src` and `other`, a message in each, and their partitions.
    fn sources(tag: &str) -> (Cell, u64, u64) {
        let mut c = Cell::new(tag);
        c.run(&[effects(
            1,
            vec![upsert("src", qcfg()), upsert("other", qcfg())],
        )]);
        c.run(&[
            push(2, "src", "p0", &["s0", "s1", "s2"]),
            push(3, "other", "p0", &["o0"]),
        ]);
        let src = c.pid_of("src", "p0").expect("a partition");
        let other = c.pid_of("other", "p0").expect("a partition");
        (c, src, other)
    }

    fn from(
        mut cfg: QueueConfig,
        sources: &[&str],
        reading: bool,
        at: &[(u64, u64)],
    ) -> QueueConfig {
        let r = cfg.route_mut();
        r.sources = sources
            .iter()
            .map(|q| SourceRule {
                queue: q.to_string(),
                where_json: "[]".to_string(),
            })
            .collect();
        r.catching_up = reading;
        r.marks = at.to_vec();
        cfg
    }

    #[test]
    fn the_place_of_a_reading_only_moves_forward() {
        let (mut c, src, other) = sources("once-place");
        // A new reader has read nothing, whatever the upsert says.
        let first = c.one(effects(
            10,
            vec![upsert("rd", from(qcfg(), &["src"], true, &[(src, 3)]))],
        ));
        let r = route_of(&first, "rd");
        assert!(r.catching_up && r.marks.is_empty(), "{r:?}");
        let rd = c.queue("rd").expect("the reader");

        let mut id = 20;
        let mut plan = |c: &mut Cell, cfg: QueueConfig| {
            id += 1;
            c.one(effects(id, vec![upsert("rd", cfg)]))
        };
        let to_2 = plan(&mut c, from(rd.clone(), &["src"], true, &[(src, 2)]));
        assert_eq!(route_of(&to_2, "rd").marks, [(src, 2)]);
        // Older copies, copies without a place, another list of sources.
        for (sources, marks) in [
            (&["src"][..], &[(src, 1)][..]),
            (&["src"][..], &[][..]),
            (&["src", "other"][..], &[][..]),
            (&["src"][..], &[(src, 2)][..]),
        ] {
            let p = plan(&mut c, from(rd.clone(), sources, true, marks));
            let r = route_of(&p, "rd");
            assert!(r.catching_up, "{sources:?} {marks:?}");
            assert_eq!(r.marks, [(src, 2)], "{sources:?} {marks:?}");
        }
        // The place in a queue of this name that was deleted since.
        let mut gone = from(rd.clone(), &["src"], true, &[(src, 3)]);
        gone.id = crate::util::uuidv7_bytes();
        let p = plan(&mut c, gone);
        assert_eq!(route_of(&p, "rd").marks, [(src, 2)]);
        let rd = c.queue("rd").expect("the reader");

        // It does not end before its end, and says what is missing.
        match plan(&mut c, from(rd.clone(), &["src"], false, &[])) {
            Err(refused) => {
                assert_eq!(refused.code, crate::rsm::planner::route::CATCH_UP_BEHIND);
                assert!(refused.retryable);
                assert!(
                    refused
                        .message
                        .starts_with("rd has not finished reading the history of src ")
                        && refused.message.contains("up to message 2 of 3"),
                    "{}",
                    refused.message
                );
            }
            other => panic!("the reading ended before its end: {other:?}"),
        }
        let ended = plan(&mut c, from(rd.clone(), &["src"], false, &[(src, 3)]));
        let r = route_of(&ended, "rd");
        assert!(!r.catching_up && r.marks.is_empty(), "{r:?}");

        // Ended, it is not opened again for what it has read.
        for marks in [&[][..], &[(src, 2)][..]] {
            let p = plan(&mut c, from(rd.clone(), &["src"], true, marks));
            let r = route_of(&p, "rd");
            assert!(!r.catching_up && r.marks.is_empty(), "{marks:?}: {r:?}");
        }
        // A source it has not read opens one, for that source.
        let p = plan(&mut c, from(rd, &["other", "src"], true, &[]));
        let r = route_of(&p, "rd");
        assert!(r.catching_up, "{r:?}");
        assert_eq!(r.marks, [(src, 3)], "nothing for {other}: {r:?}");
    }

    /// The marks of the sources a queue goes on reading are their heads as the
    /// entry that adds the new one leaves them: what is in flight before it was
    /// linked live, a partition created in flight too.
    #[test]
    fn an_added_source_leaves_the_others_read_up_to_that_entry() {
        let (mut c, src, _) = sources("once-heads");
        c.run(&[effects(
            10,
            vec![upsert("rd", from(qcfg(), &["src"], false, &[]))],
        )]);
        let rd = c.queue("rd").expect("the reader");
        let cycle = c.run(&[
            push(11, "src", "p0", &["s3"]),
            push(12, "src", "p-new", &["n0"]),
            effects(
                13,
                vec![upsert("rd", from(rd, &["src", "other"], true, &[]))],
            ),
        ]);
        let r = route_of(cycle.plan(2), "rd");
        let new = c.pid_of("src", "p-new").expect("the new partition");
        assert!(r.catching_up);
        assert_eq!(r.marks, [(src, 4), (new, 1)]);
    }

    /// What the planner adds to a configure counts for the size of its entry: a
    /// reading of more partitions than one entry can carry is refused, and
    /// nothing of it is left for the next command.
    #[test]
    fn a_configure_whose_place_does_not_fit_an_entry_changes_nothing() {
        let mut c = Cell::new("once-too-large");
        c.run(&[effects(
            1,
            vec![upsert("src", qcfg()), upsert("other", qcfg())],
        )]);
        let pushes: Vec<_> = (0..100)
            .map(|n| push(100 + n, "src", &format!("p{n}"), &["t"]))
            .collect();
        c.run(&pushes);
        c.run(&[effects(
            2,
            vec![upsert("rd", from(qcfg(), &["src"], false, &[]))],
        )]);
        let rd = c.queue("rd").expect("the reader");
        let cmd = EffectsCommand {
            request_id: rid(3),
            tenant: TENANT.to_string(),
            effects: vec![upsert("rd", from(rd.clone(), &["src", "other"], true, &[]))],
        };
        c.node
            .store()
            .read(|r| {
                let front = crate::rsm::dedup::DedupFront::disabled();
                let cfg = PlanConfig {
                    entry_max_bytes: 1024,
                    ..Default::default()
                };
                let committed = crate::rsm::state::Committed::new(r);
                let p = Planner::new(committed, BASE_US, cfg, &front, None);
                let mut ov = Overlay::new(r.next_pid()?, 1);
                p.check_planned_size(&cmd.effects)
                    .expect("as sent it fits an entry");
                match p.plan_effects(&mut ov, &cmd) {
                    Err(r) => assert_eq!(r.code, "too_large"),
                    other => panic!("expected too_large, got {other:?}"),
                }
                let left = p.queue_cfg(&ov, TENANT, "rd").expect("a read");
                assert_eq!(left.as_ref(), Some(&rd));
                Ok(())
            })
            .expect("the store");
    }
}
