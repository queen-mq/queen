//! A tenant's home and one of its namespaces move between two sub-clusters
//! while clients use both: six nodes, each with its router over its copy of
//! the catalog ([`super::sub_clusters`]). The calls of the moves are lost,
//! doubled or late ([`FaultyRsm`]), the catalog refuses writes or loses its
//! answers ([`Way`]), drivers die half way, moves are cancelled and undone,
//! and one of the home and one of the namespace start at the same moment on
//! two nodes.
//!
//! Once no move runs, whatever happened: the home, and the namespace, are each
//! active in one sub-cluster and in no other, the catalog and the home say
//! which, and a kept copy goes once its time is over. At the end clients find
//! what [`super::moves_sim`] checks, and both can still go either way.
//!
//! A seed runs alone, and longer, with `QUEEN_SIM_SEED=<hex-or-dec>`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::future::{join_all, FutureExt};
use serde_json::{json, Value};

use super::cross_sim::{
    configure, push, seeds, settle_all_steps, FaultPlan, FaultyRsm, Rng, TENANT,
};
use super::moves_sim::{
    audit, count, counters_add_up, log_is_whole, steps_are_whole, tasks, work, write_log, LATE,
};
use super::moving::set_owner_row;
use super::sub_clusters::{
    close, ctx, group_through, router_over, two_sub_clusters, Fate, Node, Way,
};
use crate::rsm::catalog::{self as cat, CatalogWrite, ClusterOut, ClusterReq, MoveRow};
use crate::rsm::facade::groups::mover::MoveGroups;
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{ApiReq, Rsm};
use crate::rsm::moving::{Here, MoveOut, MoveReq, OwnerRow, OwnerState};

/// The namespace that moves by itself, once it is placed; before, it goes
/// where the home goes.
const OWN: &str = "billing";
const HOME: &str = "";

/// How long a move's row stays as it is before its driver counts as gone: a
/// living one writes it every 10 seconds.
const STALE_US: i64 = 15_000_000;

fn now_us() -> i64 {
    crate::util::unix_ms() as i64 * 1000
}

struct Sim {
    seed: u64,
    nodes: Vec<Node>,
    /// A second router of each node, which starts moves: it reaches the
    /// catalog over a [`Way`], and the groups of a move through faults.
    starters: Vec<Arc<GroupRouter>>,
}

impl Sim {
    /// The catalog's rows, read of a member itself.
    async fn rows(&self) -> cat::CatalogCopy {
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            for c in self.nodes.iter().filter_map(|n| n.catalog.as_ref()) {
                let read = ClusterReq::Rows { since: 0 };
                if let Ok(ClusterOut::Rows(out)) = Rsm::cluster(&**c, ctx(), read).await {
                    let mut copy = cat::CatalogCopy::default();
                    copy.apply(&out.rows);
                    return copy;
                }
            }
            assert!(Instant::now() < end, "a catalog member answers");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A driver counts as gone once its move's row stays as it is this long.
    fn stale_after(&self, us: i64) {
        for n in &self.nodes {
            let view = n.router.cluster_view().expect("a view");
            view.stale_move_us.store(us, Ordering::Relaxed);
        }
    }

    /// The catalog once every move is over. A driver that died is known to be
    /// gone at once, not after [`STALE_US`]: any other that still runs then
    /// counts as gone too, and must lose nothing by it.
    async fn quiet(&self) -> cat::CatalogCopy {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let died = |r: &Arc<GroupRouter>| {
                let view = r.cluster_view().expect("a view");
                view.test_driver_died.notified().now_or_never().is_some()
            };
            if self.starters.iter().filter(|r| died(r)).count() > 0 {
                self.stale_after(0);
            }
            let copy = self.rows().await;
            let open: Vec<&MoveRow> = copy.moves.values().filter(|m| !m.ended()).collect();
            if open.is_empty() {
                self.stale_after(STALE_US);
                return copy;
            }
            assert!(
                Instant::now() < end,
                "seed {:#x}: moves stay open: {open:?}; home {:?}, {OWN} {:?}",
                self.seed,
                self.owners(HOME).await,
                self.owners(OWN).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The row of `ns` in each sub-cluster.
    async fn owners(&self, ns: &str) -> [Option<OwnerRow>; 2] {
        let mut out = [None, None];
        for (g, o) in out.iter_mut().enumerate() {
            let end = Instant::now() + Duration::from_secs(30);
            *o = loop {
                let req = MoveReq::Owner {
                    tenant: TENANT.into(),
                    namespace: ns.into(),
                };
                match group_through(&self.nodes, g).moving(ctx(), req).await {
                    Ok(MoveOut::Owner(o)) => break o,
                    e => assert!(
                        Instant::now() < end,
                        "sub-cluster {g} answers: {e:?}; its members: {:#?}",
                        self.nodes[g * 3..g * 3 + 3]
                            .iter()
                            .map(|n| n.data.health().to_json())
                            .collect::<Vec<_>>()
                    ),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
        }
        out
    }

    /// Where the home and the namespace live, once no move runs: in one
    /// sub-cluster each, which the catalog and the home name.
    async fn whereabouts(&self) -> (usize, usize) {
        let copy = self.quiet().await;
        let seed = self.seed;
        let active = |rows: &[Option<OwnerRow>; 2]| -> Vec<usize> {
            let here = |g: &usize| {
                let o = rows[*g].as_ref();
                o.is_some_and(|o| o.here(*g) == Here::Active)
            };
            (0..2).filter(here).collect()
        };
        let rows = self.owners(HOME).await;
        let home = match active(&rows)[..] {
            [g] => g,
            // It never moved.
            [] if rows == [None, None] => 0,
            _ => panic!("seed {seed:#x}: the home is active in one sub-cluster: {rows:?}"),
        };
        let said = copy.homes.get(TENANT).map_or(0, |h| h.sub_cluster);
        assert_eq!(
            said, home,
            "seed {seed:#x}: the home in the catalog, and {rows:?}"
        );
        let rows = self.owners(OWN).await;
        let own = match active(&rows)[..] {
            [g] => g,
            // Never placed: it is where the home is.
            [] if rows == [None, None] => return (home, home),
            _ => panic!("seed {seed:#x}: {OWN} is active in one sub-cluster: {rows:?}"),
        };
        let said = rows[home].as_ref().map(|o| o.group);
        assert_eq!(
            said,
            Some(own),
            "seed {seed:#x}: where {OWN} lives, as the home in {home} says: {rows:?}"
        );
        (home, own)
    }

    /// The node that leads sub-cluster `g`.
    async fn leader(&self, g: usize) -> &Arc<RaftFacade> {
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let mut there = self.nodes[g * 3..g * 3 + 3].iter();
            if let Some(n) = there.find(|n| n.data.leads(TENANT)) {
                return &n.data;
            }
            assert!(Instant::now() < end, "sub-cluster {g} has a leader");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The time of every kept copy is over, in the catalog and where it is:
    /// the copies go.
    async fn time_passes(&self) {
        let end = Instant::now() + Duration::from_secs(30);
        let kept = |m: &MoveRow| m.keeps_copy(now_us());
        while let Some(m) = self.rows().await.moves.values().find(|m| kept(m)).cloned() {
            let row = MoveRow {
                keep_until_us: Some(1),
                ..m
            };
            let w = CatalogWrite {
                key: cat::move_key(&row.id),
                value: serde_json::to_value(&row).expect("json"),
                if_version: None,
            };
            for c in self.nodes.iter().filter_map(|n| n.catalog.as_ref()) {
                let _ = Rsm::cluster(&**c, ctx(), ClusterReq::Write(w.clone())).await;
            }
            assert!(Instant::now() < end, "the catalog takes a row");
        }
        let left = |rows: &[Option<OwnerRow>; 2]| -> Vec<usize> {
            let kept = |g: &usize| {
                let o = rows[*g].as_ref();
                o.is_some_and(|o| o.state == Some(OwnerState::Moved))
            };
            (0..2).filter(kept).collect()
        };
        for ns in [HOME, OWN] {
            for g in left(&self.owners(ns).await) {
                let at = self.leader(g).await;
                set_owner_row(at, ns, |mut v| {
                    if v["state"] == "moved" {
                        v["keepUntilUs"] = json!(1);
                    }
                    Some(v)
                })
                .await;
            }
        }
        for ns in [HOME, OWN] {
            let end = Instant::now() + Duration::from_secs(30);
            loop {
                let rows = self.owners(ns).await;
                if left(&rows).is_empty() {
                    break;
                }
                assert!(
                    Instant::now() < end,
                    "seed {:#x}: a copy of {ns:?} stays past its time: {rows:?}",
                    self.seed
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    /// `POST /api/v1/cluster/<path>` at node `at`, sent once: "started", or
    /// why not.
    async fn post(&self, at: usize, path: &str, body: Value) -> String {
        let req = ApiReq {
            method: "POST".into(),
            path: format!("/api/v1/cluster/{path}"),
            query: None,
            body: body.to_string().into_bytes(),
        };
        match self.starters[at].api(ctx(), req).await {
            Ok(out) if out.status < 300 => "started".into(),
            Ok(out) => {
                let v: Value = serde_json::from_str(&out.body).unwrap_or_default();
                v["code"].as_str().unwrap_or(&out.body).to_string()
            }
            Err(e) => {
                // Its row may be in the catalog, and nobody drives it.
                self.stale_after(0);
                format!("{e:?}").chars().take(60).collect()
            }
        }
    }

    /// Start moving `ns` to the other sub-cluster from node `at`.
    async fn start(&self, at: usize, ns: &str, to: usize) -> String {
        if ns == HOME {
            let mv = json!({"tenant": TENANT, "to": to});
            return self.post(at, "homes/move", mv).await;
        }
        let mv = json!({"tenant": TENANT, "namespaces": [ns], "to": to});
        self.post(at, "moves", mv).await
    }

    /// Where its driver, started at node `at` next, dies.
    fn dies(&self, at: usize, step: Option<&'static str>) {
        let view = self.starters[at].cluster_view().expect("a view");
        *view.test_die_after.lock().unwrap() = step;
    }
}

/// `rounds` times: one of the two moves, or both at once, or a move is
/// undone, and it ends.
async fn move_about(sim: &Sim, rng: &mut Rng, rounds: usize) {
    const DIES: [&str; 6] = [
        "registered",
        "copyingRows",
        "following",
        "frozen",
        "givenAway",
        "taken",
    ];
    for round in 0..rounds {
        let (home, own) = sim.whereabouts().await;
        let before = sim.rows().await.moves.len();
        let passes = rng.chance(700);
        if passes {
            sim.time_passes().await;
        }
        let (a, b) = (rng.below(6), rng.below(6));
        for at in [a, b] {
            sim.dies(at, rng.chance(300).then(|| DIES[rng.below(DIES.len())]));
        }
        let began = Instant::now();
        let what = match rng.below(7) {
            0 | 1 => format!(
                "home to {}: {}",
                1 - home,
                sim.start(a, HOME, 1 - home).await
            ),
            2 | 3 => format!("{OWN} to {}: {}", 1 - own, sim.start(a, OWN, 1 - own).await),
            4 | 5 => {
                let (h, o) = tokio::join!(sim.start(a, HOME, 1 - home), sim.start(b, OWN, 1 - own));
                format!("home to {}: {h}, {OWN} to {}: {o}", 1 - home, 1 - own)
            }
            _ => {
                let copy = sim.rows().await;
                let kept = copy.moves.values().filter(|m| m.keeps_copy(now_us()));
                match kept.max_by_key(|m| m.started_us) {
                    Some(m) => {
                        let path = format!("moves/{}/undo", m.id);
                        format!(
                            "undo {:?}: {}",
                            m.namespace,
                            sim.post(a, &path, json!({})).await
                        )
                    }
                    None => "nothing to undo".into(),
                }
            }
        };
        if rng.chance(150) {
            tokio::time::sleep(Duration::from_millis(rng.below(400) as u64)).await;
            let copy = sim.rows().await;
            if let Some(m) = copy.moves.values().find(|m| !m.ended()) {
                let _ = sim
                    .post(b, &format!("moves/{}/cancel", m.id), json!({}))
                    .await;
            }
        }
        let mut all: Vec<MoveRow> = sim.quiet().await.moves.into_values().collect();
        all.sort_by_key(|m| m.started_us);
        let ended: Vec<String> = all[before.min(all.len())..]
            .iter()
            .map(|m| {
                let why = m.error.as_deref().unwrap_or("");
                let why: String = why.chars().take(90).collect();
                format!("{:?} {} to {}: {} {why}", m.namespace, m.from, m.to, m.step)
            })
            .collect();
        eprintln!(
            "round {round}, home in {home}, {OWN} in {own}, time passes {passes}: {what}; {ended:?} \
             in {} ms",
            began.elapsed().as_millis()
        );
        tokio::time::sleep(Duration::from_millis(rng.below(150) as u64)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sim_a_home_and_a_namespace_move_under_traffic_and_faults() {
    for seed in seeds(&[0x40E_0001]) {
        let (root, nodes) = two_sub_clusters(&format!("home-sim-{seed:x}")).await;
        let faults = Arc::new(AtomicBool::new(true));
        // The catalog's answers, for the nodes that drive moves.
        let way = {
            let (dice, on) = (Mutex::new(Rng(seed ^ 0xCA7A)), faults.clone());
            Way::new(move |_| match dice.lock().unwrap().below(100) {
                _ if !on.load(Ordering::Relaxed) => Fate::Lands,
                0..=9 => Fate::Refused,
                10..=17 => Fate::AnswerLost,
                18..=23 => Fate::OnItsWay,
                _ => Fate::Lands,
            })
        };
        let calls = FaultPlan::new(seed, 20, 20, 30);
        calls.late_pm.store(50, Ordering::Relaxed);
        calls
            .late_us
            .store(LATE.as_micros() as u64, Ordering::Relaxed);
        let starters = join_all(nodes.iter().map(|n| router_over(n, &way))).await;
        for r in &starters {
            let plan = calls.clone();
            let through = move |g: MoveGroups| MoveGroups {
                source: FaultyRsm::wrap(0, g.source, plan.clone()),
                target: FaultyRsm::wrap(1, g.target, plan.clone()),
                home: FaultyRsm::wrap(0, g.home, plan.clone()),
            };
            let view = r.cluster_view().expect("a view");
            *view.test_move_groups.lock().unwrap() = Some(Box::new(through));
        }
        let sim = Sim {
            seed,
            nodes,
            starters,
        };
        sim.stale_after(STALE_US);
        let (near, far) = (sim.nodes[0].router.clone(), sim.nodes[4].router.clone());
        for (queue, ns) in [
            ("tasks", OWN),
            ("log", OWN),
            ("sent", "core"),
            ("own", HOME),
        ] {
            configure(&*near, queue, ns).await;
        }
        push(&*near, tasks()).await;

        let stop = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicBool::new(false));
        // What every node runs beside.
        let looks: Vec<_> = sim
            .nodes
            .iter()
            .zip(&sim.starters)
            .map(|(n, s)| {
                let (r, s, way, done) = (n.router.clone(), s.clone(), way.clone(), done.clone());
                tokio::spawn(async move {
                    while !done.load(Ordering::Relaxed) {
                        r.report_once().await;
                        s.report_once().await;
                        r.watch_moves().await;
                        r.supervise_moves().await;
                        r.resolve_cross_steps_at(now_us() + 5_500_000, 1000).await;
                        tokio::time::sleep(Duration::from_millis(60)).await;
                        way.let_go();
                    }
                })
            })
            .collect();
        let of = |i: usize| {
            if i % 2 == 0 {
                near.clone()
            } else {
                far.clone()
            }
        };
        let logs = |queue| {
            (0..2)
                .map(move |w| (queue, w))
                .map(|(queue, w)| tokio::spawn(write_log(of(w), queue, w, stop.clone())))
        };
        let (log, own) = (
            logs("log").collect::<Vec<_>>(),
            logs("own").collect::<Vec<_>>(),
        );
        let counts = |ns| {
            (0..2)
                .map(move |c| (ns, c))
                .map(|(ns, c)| tokio::spawn(count(of(c), ns, c, stop.clone())))
        };
        let (placed, homed) = (
            counts(OWN).collect::<Vec<_>>(),
            counts("core").collect::<Vec<_>>(),
        );
        let works: Vec<_> = (0..2)
            .map(|w| tokio::spawn(work(of(w as usize), w, stop.clone())))
            .collect();
        let audits = [("log", far.clone()), ("own", near.clone())]
            .map(|(queue, r)| tokio::spawn(audit(r, queue, stop.clone())));

        let mut rng = Rng(seed ^ 0x40E);
        let asked = std::env::var_os("QUEEN_SIM_SEED").is_some();
        move_about(&sim, &mut rng, if asked { 10 } else { 4 }).await;
        // The faults are over: both go wherever they are sent.
        faults.store(false, Ordering::Relaxed);
        calls.set_enabled(false);
        tokio::time::sleep(LATE + Duration::from_millis(500)).await;
        for ns in [HOME, OWN, HOME, OWN] {
            let end = Instant::now() + Duration::from_secs(30);
            loop {
                sim.dies(3, None);
                sim.time_passes().await;
                let at = |(home, own)| if ns == HOME { home } else { own };
                let from: usize = at(sim.whereabouts().await);
                let said = sim.start(3, ns, 1 - from).await;
                let to = at(sim.whereabouts().await);
                eprintln!("at the end, {ns:?} from {from}: {said}, in {to}");
                if to != from {
                    break;
                }
                let last = sim.rows().await.moves.into_values();
                assert!(
                    Instant::now() < end,
                    "seed {seed:#x}: {ns:?} cannot leave {from} any more: {said}, {:?}",
                    last.max_by_key(|m| m.started_us)
                );
            }
        }
        stop.store(true, Ordering::Relaxed);
        let (log, own) = (join_all(log).await, join_all(own).await);
        let (placed, homed) = (join_all(placed).await, join_all(homed).await);
        let works = join_all(works).await;
        let mut acked = 0;
        // When each move's steps ended, to hold against a message that came back.
        let mut moves: Vec<MoveRow> = sim.rows().await.moves.into_values().collect();
        moves.sort_by_key(|m| m.started_us);
        let moves: Vec<String> = moves
            .iter()
            .map(|m| {
                let steps = m.steps.iter().map(|s| (s.step.as_str(), s.at_us / 1000));
                let steps: Vec<_> = steps.collect();
                format!(
                    "{:?} {} to {}: {} {steps:?}",
                    m.namespace, m.from, m.to, m.step
                )
            })
            .collect();
        for a in audits {
            acked += a
                .await
                .unwrap_or_else(|e| panic!("seed {seed:#x}: {e}; the moves: {moves:#?}"))
                .len();
        }
        let leaders = [sim.leader(0).await.clone(), sim.leader(1).await.clone()];
        near.resolve_cross_steps_at(now_us() + 60_000_000, 1000)
            .await;
        settle_all_steps(&leaders, &near, Duration::from_secs(20), false).await;
        drop(leaders);
        tokio::time::sleep(Duration::from_millis(1200)).await;

        let stored = log_is_whole(seed, &near, "log", log).await
            + log_is_whole(seed, &near, "own", own).await;
        let counted = counters_add_up(seed, &near, OWN, placed).await
            + counters_add_up(seed, &near, "core", homed).await;
        let sent = steps_are_whole(seed, &near, works).await;
        eprintln!(
            "seed {seed:#x}: {stored} messages, {counted} increments, {acked} acks, {sent} tasks \
             done; {:?}",
            calls.stats()
        );
        assert!(stored > 0 && counted > 0);
        done.store(true, Ordering::Relaxed);
        join_all(looks).await;
        let Sim {
            nodes, starters, ..
        } = sim;
        drop((near, far, starters, way));
        close(nodes).await;
        let _ = std::fs::remove_dir_all(&root);
    }
}
