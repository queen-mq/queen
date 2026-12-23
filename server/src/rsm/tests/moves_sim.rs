//! A namespace moves back and forth between three groups while clients use
//! it, and the calls of its moves are lost, doubled or late, and their
//! drivers die half way (`FaultyRsm` of [`super::cross_sim`]).
//!
//! What clients see at the end, whatever happened on the way:
//! - every message answered as stored is there once, and in its order;
//! - every increment answered as applied is in its counter, once;
//! - a message whose ack was answered never comes back;
//! - a step across namespaces is in both of them or in neither;
//! - no such call costs a move its copy, and the namespace can still be moved,
//!   to every group.
//!
//! A seed runs alone with `QUEEN_SIM_SEED=<hex-or-dec>`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::cross_sim::{
    ack_op, clean_router, close_groups, configure, ctx_ms, faulty_router, kv_get, kv_prefix,
    open_groups_with, parse, place, pop_drain, push, scratch, seeds, settle_all_steps, FaultPlan,
    FaultyRsm, Rng, TENANT,
};
use super::moving::rows_of;
use crate::rsm::facade::groups::mover::{self, MoveGroups, MoveOptions};
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{AckReq, KvReq, PopOptions, PopReq, PushReq, Rsm, TxnReq};
use crate::rsm::moving::MoveSpec;

pub(super) const TASKS: u64 = 60;

/// How long a late call of a move is on its way, at most.
pub(super) const LATE: Duration = Duration::from_millis(400);

/// One message of `queue`, or none: an empty answer and a refusal alike (the
/// namespace is on its way).
async fn take(r: &GroupRouter, queue: &str, group: Option<&str>, batch: u32) -> Option<Value> {
    let req = PopReq {
        queue: queue.into(),
        group: group.map(str::to_string),
        batch,
        auto_ack: false,
        wait: false,
        timeout_ms: 500,
        options: PopOptions {
            lease_seconds: 1,
            subscription_mode: "all".into(),
            ..Default::default()
        },
    };
    let out = r.pop_wildcard(ctx_ms(2000), req).await.ok()?;
    (!out.empty).then(|| parse(&out.body))
}

/// Pushes 0, 1, 2 … to partition `w` of `queue`, each until it is answered as
/// stored: how many are.
pub(super) async fn write_log(
    r: Arc<GroupRouter>,
    queue: &'static str,
    w: usize,
    stop: Arc<AtomicBool>,
) -> u64 {
    let mut n = 0u64;
    while !stop.load(Ordering::Relaxed) {
        let items = json!([{"queue": queue, "partition": format!("w{w}"), "payload": {"n": n},
                            "transactionId": format!("w{w}-{n}")}]);
        let raw = json!({ "items": items }).to_string().into_bytes();
        let said = match r.push(ctx_ms(2000), PushReq { raw }).await {
            Ok(out) => parse(&out.body)[0]["status"]
                .as_str()
                .unwrap_or("")
                .to_string(),
            Err(_) => String::new(),
        };
        if said == "queued" || said == "duplicate" {
            n += 1;
        } else {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    n
}

/// Adds one to counter `c` of `ns`: how often it was answered as applied, and
/// how often no answer says.
pub(super) async fn count(
    r: Arc<GroupRouter>,
    ns: &'static str,
    c: usize,
    stop: Arc<AtomicBool>,
) -> (u64, u64) {
    let (mut sure, mut unsure) = (0, 0);
    while !stop.load(Ordering::Relaxed) {
        let op = json!({"op": "incr", "ns": ns, "key": format!("c{c}"), "delta": 1,
                        "forever": true});
        match r.kv(ctx_ms(2000), KvReq { ops: vec![op] }).await {
            Ok(out) if out.results[0]["applied"] == true => {
                sure += 1;
                let v = out.results[0]["value"].as_u64().expect("the new value");
                assert!(
                    (sure..=sure + unsure).contains(&v),
                    "counter {ns}/c{c} was counted up to {v}: {sure} surely applied, {unsure} unknown"
                );
            }
            _ => {
                unsure += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
    (sure, unsure)
}

fn now_ms() -> i64 {
    crate::util::unix_ms() as i64
}

/// Reads `queue` as group `audit` and acks: a message whose ack was answered
/// comes back never. What was acked, by partition and number.
pub(super) async fn audit(
    r: Arc<GroupRouter>,
    queue: &'static str,
    stop: Arc<AtomicBool>,
) -> BTreeSet<(String, u64)> {
    let mut acked: BTreeMap<(String, u64), (i64, Value)> = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        let asked = now_ms();
        let Some(got) = take(&r, queue, Some("audit"), 5).await else {
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        };
        let msgs = got["messages"].as_array().cloned().unwrap_or_default();
        let of = |m: &Value| {
            let id = m["transactionId"].as_str().expect("id").to_string();
            let (w, n) = id.split_once('-').expect("w-n");
            (w.to_string(), n.parse::<u64>().expect("n"))
        };
        for m in &msgs {
            if let Some((at, said)) = acked.get(&of(m)) {
                panic!(
                    "{:?} of {queue} was acked at {at}, {said}, and came back at {}, asked for at \
                     {asked}: {m}, lease {}, partition {}",
                    of(m),
                    now_ms(),
                    got["leaseId"],
                    got["partitionId"]
                );
            }
        }
        let acks: Vec<Value> = msgs
            .iter()
            .map(|m| {
                json!({"transactionId": m["transactionId"], "partitionId": got["partitionId"],
                       "leaseId": got["leaseId"], "status": "completed"})
            })
            .collect();
        let raw = json!({"consumerGroup": "audit", "acknowledgments": acks});
        let req = AckReq {
            queue: None,
            group: String::new(),
            raw: raw.to_string().into_bytes(),
        };
        if let Ok(out) = r.ack(ctx_ms(2000), req).await {
            let said = parse(&out.body);
            for (m, a) in msgs.iter().zip(said.as_array().into_iter().flatten()) {
                if a["success"] == true {
                    acked.insert(of(m), (now_ms(), a.clone()));
                }
            }
        }
    }
    acked.into_keys().collect()
}

/// Takes tasks (an ack in `billing`), sends each on (a push in `core`) and
/// writes who did it (a key in `billing`), as one step: what each try was
/// answered.
pub(super) async fn work(r: Arc<GroupRouter>, w: u64, stop: Arc<AtomicBool>) -> Said {
    let mut said = Vec::new();
    let mut k = 0;
    while !stop.load(Ordering::Relaxed) {
        let Some(got) = take(&r, "tasks", None, 1).await else {
            tokio::time::sleep(Duration::from_millis(20)).await;
            continue;
        };
        let msg = &got["messages"][0];
        let n = msg["data"]["n"].as_u64().expect("n");
        let by = w * 10_000 + k;
        k += 1;
        let body = json!({
            "operations": [
                ack_op(msg["transactionId"].as_str().expect("id"), &got),
                {"type": "push", "items": [
                    {"queue": "sent", "partition": format!("t{n}"), "payload": {"n": n, "by": by},
                     "transactionId": format!("{n}-{by}")},
                ]},
            ],
            "kv": [{"op": "put", "ns": "billing", "key": format!("done/{n:03}"), "value": by,
                    "forever": true}],
        });
        let raw = body.to_string().into_bytes();
        let out = r.transaction(ctx_ms(1500), TxnReq { raw }).await;
        said.push((n, by, out.ok().map(|o| o.committed)));
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    said
}

/// The tasks: one in each partition of `tasks`.
pub(super) fn tasks() -> Value {
    (0..TASKS)
        .map(|n| {
            json!({"queue": "tasks", "partition": format!("t{n}"), "payload": {"n": n},
                   "transactionId": format!("t{n}")})
        })
        .collect()
}

/// `queue` holds in each partition 0, 1, 2 … once, up to what its writer was
/// answered as stored ([`write_log`]), and one more, whose answer the end cut
/// off. How many were.
pub(super) async fn log_is_whole(
    seed: u64,
    r: &GroupRouter,
    queue: &str,
    writers: Vec<Result<u64, tokio::task::JoinError>>,
) -> u64 {
    let mut log: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for m in pop_drain(r, queue).await {
        let id = m["transactionId"].as_str().expect("id").to_string();
        let (w, n) = id.split_once('-').expect("w-n");
        log.entry(w.to_string())
            .or_default()
            .push(n.parse().expect("n"));
    }
    let mut stored = 0;
    for (w, sure) in writers.into_iter().enumerate() {
        let sure = sure.expect("a writer");
        let got = log.remove(&format!("w{w}")).unwrap_or_default();
        let want: Vec<u64> = (0..got.len() as u64).collect();
        assert!(
            got == want && (sure..=sure + 1).contains(&(got.len() as u64)),
            "seed {seed:#x}: partition w{w} of {queue}: {sure} stored for sure, and it holds {got:?}"
        );
        stored += sure;
    }
    stored
}

/// The counters of `ns` hold what was answered as applied ([`count`]), and
/// some of what no answer says. How many were.
pub(super) async fn counters_add_up(
    seed: u64,
    r: &GroupRouter,
    ns: &str,
    counts: Vec<Result<(u64, u64), tokio::task::JoinError>>,
) -> u64 {
    let mut counted = 0;
    for (c, said) in counts.into_iter().enumerate() {
        let (sure, unsure) = said.expect("a counter");
        let v = kv_get(r, ns, &format!("c{c}")).await;
        let v = v["value"].as_u64().unwrap_or(0);
        assert!(
            (sure..=sure + unsure).contains(&v),
            "seed {seed:#x}: counter {ns}/c{c} is {v}: {sure} surely applied, {unsure} unknown"
        );
        counted += sure;
    }
    counted
}

/// What one worker was answered ([`work`]).
pub(super) type Said = Vec<(u64, u64, Option<bool>)>;

/// Every step of [`work`] is in both its namespaces or in neither, and as it
/// was answered. How many tasks are done.
pub(super) async fn steps_are_whole(
    seed: u64,
    r: &GroupRouter,
    works: Vec<Result<Said, tokio::task::JoinError>>,
) -> usize {
    let mut sent = BTreeMap::new();
    for m in pop_drain(r, "sent").await {
        let (n, by) = (&m["data"]["n"], &m["data"]["by"]);
        let (n, by) = (n.as_u64().expect("n"), by.as_u64().expect("by"));
        assert_eq!(
            sent.insert(n, by),
            None,
            "seed {seed:#x}: task {n} was done twice"
        );
    }
    let done: BTreeMap<u64, u64> = kv_prefix(r, "billing", "done/")
        .await
        .iter()
        .map(|r| {
            let n = r["key"].as_str().and_then(|k| k.strip_prefix("done/"));
            let n = n.and_then(|n| n.parse().ok()).expect("a task's key");
            (n, r["value"].as_u64().expect("by"))
        })
        .collect();
    let left: BTreeSet<u64> = pop_drain(r, "tasks")
        .await
        .iter()
        .map(|m| m["data"]["n"].as_u64().expect("n"))
        .collect();
    assert_eq!(
        sent, done,
        "seed {seed:#x}: a step in one namespace and not in the other"
    );
    let taken: BTreeSet<u64> = (0..TASKS).filter(|n| !left.contains(n)).collect();
    let sent_on: BTreeSet<u64> = sent.keys().copied().collect();
    assert_eq!(
        sent_on, taken,
        "seed {seed:#x}: the tasks sent on are not the tasks taken"
    );
    for (n, by, answer) in works.into_iter().flat_map(|w| w.expect("a worker")) {
        if let Some(committed) = answer {
            let is = sent.get(&n) == Some(&by);
            assert_eq!(is, committed, "seed {seed:#x}: task {n}, try {by}");
        }
    }
    sent.len()
}

/// The groups of a move, as its driver reaches them.
fn through(gs: &[Arc<RaftFacade>], plan: &Arc<FaultPlan>, from: usize, to: usize) -> MoveGroups {
    let at = |g: usize| FaultyRsm::wrap(g, gs[g].clone(), plan.clone());
    MoveGroups {
        source: at(from),
        target: at(to),
        home: at(0),
    }
}

/// Moves `billing` from group 1 on, `moves` times, wherever the dice say, and
/// then once more to every group: where it is at the end, and how each move
/// ended.
async fn move_about(
    gs: Vec<Arc<RaftFacade>>,
    plan: Arc<FaultPlan>,
    seed: u64,
    moves: usize,
) -> (usize, BTreeMap<String, usize>) {
    const DIES: [&str; 6] = [
        "registered",
        "copyingRows",
        "following",
        "frozen",
        "givenAway",
        "taken",
    ];
    let mut rng = Rng(seed ^ 0x30FE);
    let mut at = 1usize;
    let mut ends: BTreeMap<String, usize> = BTreeMap::new();
    // The kept copies earlier moves left, by group.
    let mut kept: BTreeMap<usize, MoveSpec> = BTreeMap::new();
    let mut refused_since: Option<Instant> = None;
    let mut id = 0;
    // The groups it has to reach once the faults are over.
    let mut last: Option<Vec<usize>> = None;
    loop {
        if id == moves {
            plan.set_enabled(false);
            // The calls still on their way arrive.
            tokio::time::sleep(LATE + Duration::from_millis(50)).await;
            last = Some((0..gs.len()).filter(|g| *g != at).collect());
        }
        let to = match &last {
            None => (at + 1 + rng.below(2)) % gs.len(),
            Some(left) => match left.first() {
                Some(to) => *to,
                None => return (at, ends),
            },
        };
        let faults = last.is_none();
        id += 1;
        let spec = MoveSpec {
            id: format!("m{id}"),
            tenant: TENANT.into(),
            namespace: "billing".into(),
            from: at,
            to,
            version: 0,
        };
        // What an earlier move left there goes first; elsewhere it may stay.
        for g in 0..gs.len() {
            if g == to || rng.chance(400) {
                if let Some(old) = kept.remove(&g) {
                    let h = FaultyRsm::wrap(g, gs[g].clone(), plan.clone());
                    let gone = mover::cleanup(&*h, &old, 1000).await;
                    assert!(gone.is_ok_and(|d| d), "the copy of {} goes", old.id);
                }
            }
        }
        let opts = MoveOptions {
            die_after: (faults && rng.chance(350)).then(|| DIES[rng.below(DIES.len())]),
            freeze_max_ms: 3000,
            steps_wait_ms: 8000,
            // A person cancels it after a while.
            cancelled: (faults && rng.chance(200)).then(|| {
                let at = Instant::now() + Duration::from_millis(rng.below(900) as u64);
                Arc::new(move || Instant::now() >= at) as Arc<dyn Fn() -> bool + Send + Sync>
            }),
            ..MoveOptions::default()
        };
        let g = through(&gs, &plan, at, to);
        let (began, dies) = (Instant::now(), opts.die_after);
        let end = match mover::run(&g, spec.clone(), opts, &|_| {}).await {
            Ok(_) => "moved".to_string(),
            Err(e) if e.open || e.code == mover::DRIVER_DIED => {
                let end = Instant::now() + Duration::from_secs(30);
                loop {
                    match mover::settle(&g, &spec, 1000).await {
                        Ok(mover::Settled::Moved) => break "settled as moved".into(),
                        Ok(mover::Settled::CalledOff) => break "settled as off".into(),
                        other => assert!(
                            Instant::now() < end,
                            "seed {seed:#x}: {} is not settled: {other:?}",
                            spec.id
                        ),
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            Err(e) => e.code,
        };
        eprintln!(
            "{} from {at} to {to}, dies {dies:?}: {end} in {} ms",
            spec.id,
            began.elapsed().as_millis()
        );
        // A lost, doubled or late call costs a move time, and not its copy, and
        // leaves nothing in a group for a later move to trip on.
        assert!(
            !["copy_differs", "namespace_has_data"].contains(&end.as_str()),
            "seed {seed:#x}: m{id} from {at} to {to}: {end}"
        );
        let moved = end.contains("moved");
        if faults || moved {
            refused_since = None;
        } else {
            // Another try is due, and one of them goes.
            let since = *refused_since.get_or_insert_with(Instant::now);
            assert!(
                since.elapsed() < Duration::from_secs(15),
                "seed {seed:#x}: billing cannot go from group {at} to {to} any more: {end}; group {to} \
                 holds {:?} of it",
                rows_of(&gs[to], "billing")
            );
        }
        if faults {
            *ends.entry(end).or_default() += 1;
        }
        if moved {
            kept.insert(at, spec);
            at = to;
            if let Some(left) = &mut last {
                left.remove(0);
            }
        }
        tokio::time::sleep(Duration::from_millis(20 + rng.below(80) as u64)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sim_a_namespace_moves_under_traffic_and_faults() {
    for seed in seeds(&[0x30FE_0001, 0x30FE_0002]) {
        let dir = scratch(&format!("moves-{seed:x}"));
        let groups = open_groups_with(&dir, None, 50).await;
        let clean = Arc::new(clean_router(&groups));
        place(&*clean, "billing", 1).await;
        for (queue, ns) in [("tasks", "billing"), ("log", "billing"), ("sent", "core")] {
            configure(&*clean, queue, ns).await;
        }
        push(&*clean, tasks()).await;

        // The moves' calls fail often and late, the steps' now and then.
        let moves = FaultPlan::new(seed, 20, 20, 30);
        moves.late_pm.store(50, Ordering::Relaxed);
        moves
            .late_us
            .store(LATE.as_micros() as u64, Ordering::Relaxed);
        let steps = FaultPlan::new(seed ^ 1, 5, 5, 5);
        steps.late_pm.store(10, Ordering::Relaxed);
        let stop = Arc::new(AtomicBool::new(false));
        // What every node runs beside: the watcher of the moves, and the
        // resolver of the steps, its clock ahead: a step whose router lost an
        // answer holds its namespace, and the freeze, a second and not seven.
        let looks = {
            let (r, stop) = (clean.clone(), stop.clone());
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    r.watch_moves().await;
                    let now_us = crate::util::unix_ms() as i64 * 1000;
                    r.resolve_cross_steps_at(now_us + 5_500_000, 1000).await;
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            })
        };
        let router = Arc::new(faulty_router(&groups, &steps));
        let logs: Vec<_> = (0..3)
            .map(|w| tokio::spawn(write_log(router.clone(), "log", w, stop.clone())))
            .collect();
        let counts: Vec<_> = (0..2)
            .map(|c| tokio::spawn(count(router.clone(), "billing", c, stop.clone())))
            .collect();
        let works: Vec<_> = (0..3)
            .map(|w| tokio::spawn(work(router.clone(), w, stop.clone())))
            .collect();
        let audits = tokio::spawn(audit(router.clone(), "log", stop.clone()));

        let (at, ends) = move_about(groups.clone(), moves.clone(), seed, 12).await;
        stop.store(true, Ordering::Relaxed);
        let logs = futures_util::future::join_all(logs).await;
        let counts = futures_util::future::join_all(counts).await;
        let works = futures_util::future::join_all(works).await;
        let acked = audits
            .await
            .unwrap_or_else(|e| panic!("seed {seed:#x}: {e}"));
        looks.await.expect("the watchers");
        steps.set_enabled(false);
        // Every step settled.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let later = crate::util::unix_ms() as i64 * 1000 + 60_000_000;
        clean.resolve_cross_steps_at(later, 1000).await;
        settle_all_steps(&groups, &clean, Duration::from_secs(12), false).await;
        clean.watch_moves().await;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        eprintln!(
            "seed {seed:#x}: billing ends in {at}, {ends:?}; {:?}",
            moves.stats()
        );

        let stored = log_is_whole(seed, &clean, "log", logs).await;
        let counted = counters_add_up(seed, &clean, "billing", counts).await;
        let sent = steps_are_whole(seed, &clean, works).await;
        eprintln!(
            "seed {seed:#x}: {stored} messages, {counted} increments, {} acks, {sent} tasks done",
            acked.len()
        );
        assert!(ends.keys().any(|e| e.contains("moved")) && stored > 0 && counted > 0);

        drop((router, clean, moves, steps));
        close_groups(groups).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
