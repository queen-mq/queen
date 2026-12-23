//! A concurrency stress of the engine (2.12): several threads at once
//! against one engine and store, while light loads, cold entries, parts
//! turning cold, ghost slots, stopped loads and leadership resets happen
//! under them. The differential tests run one command at a time; this looks
//! for what only interleavings show: a deadlock, a panic, a broken invariant,
//! two live leases on one partition, a message never delivered, a partition
//! left hidden behind a missing wake.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::effect::{Effect, Pid};
use crate::rsm::entry::{Outcome, PopClaim};
use crate::rsm::planner::{AckCommand, AckStatus, PopCommand};
use crate::rsm::store::{Store, TypedReads};

use super::tests::{knobs, mode, qcfg, H, T};
use super::{wall_us, Engine, Knobs, Served};

const GROUPS: [&str; 3] = ["ga", "gb", "gc"];
/// The groups every message must reach (`gc` is deleted now and then).
const CHECKED: usize = 2;

fn stress_knobs() -> Knobs {
    Knobs {
        // Idle parts go, and unclaimed ones turn cold, 30 ms after.
        idle_unload_us: 30_000,
        ..knobs()
    }
}

struct Shared {
    h: Mutex<H>,
    stop: AtomicBool,
    /// The checkpoint thread's own stop: it runs until every other thread is
    /// done, because a pop sent just before `stop` waits for a checkpoint to
    /// answer it (a pop left without one by the test's own stop is not a
    /// broker that never answered), and so do the acks of the drain at the
    /// end (without it each waited its 5 s out: 48 s a run instead of ~10).
    stop_ckpt: AtomicBool,
    progress: AtomicU64,
    rid: AtomicU64,
    /// Each partition's messages, by offset.
    sent: Mutex<HashMap<Pid, Vec<String>>>,
    delivered: Mutex<HashSet<(usize, Pid, u64)>>,
    /// The live lease of each (group, partition): worker, its expiry.
    live: Mutex<HashMap<(usize, Pid), (String, i64)>>,
    deleted: Mutex<HashSet<Pid>>,
    deleted_names: Mutex<HashSet<String>>,
    room: Arc<AtomicU64>,
    level: Arc<AtomicU8>,
    errors: Mutex<Vec<String>>,
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x % n.max(1)
    }
}

impl Shared {
    fn e(&self) -> Arc<Engine> {
        self.h.lock().unwrap().e.clone()
    }

    fn rid(&self) -> [u8; 16] {
        let n = self.rid.fetch_add(1, Ordering::Relaxed);
        let mut id = [0u8; 16];
        id[0..8].copy_from_slice(&n.to_be_bytes());
        id[8] = 0x5A;
        id
    }

    fn err(&self, s: String) {
        self.errors.lock().unwrap().push(s);
    }

    fn probes(&self, e: &Engine) {
        let room = self.room.clone();
        e.set_mem_probe(Arc::new(move || Some(room.load(Ordering::Relaxed))));
        let level = self.level.clone();
        e.set_level_probe(Arc::new(move || level.load(Ordering::Relaxed)));
    }

    fn pop_cmd(&self, g: &str, w: &str, rng: &mut Rng, pinned: Option<String>) -> PopCommand {
        let wait = rng.below(5) == 0;
        PopCommand {
            wait,
            request_id: self.rid(),
            tenant: T.to_string(),
            queue: "q".to_string(),
            partition: pinned,
            group: g.to_string(),
            worker: w.to_string(),
            budget: 1 + rng.below(20) as i32,
            max_parts: rng.below(4) as i32,
            lease_seconds: 1,
            auto_ack: false,
            conflate: false,
            sub: mode("all"),
            skip_window_debounce: false,
            namespace: String::new(),
            task: String::new(),
            create_cfg: Some(qcfg()),
            deadline_us: if wait { wall_us() + 60_000 } else { 0 },
            wait_us: None,
            wait_until_us: None,
        }
    }

    /// Serve a command to its answer (`None`: none in 5 s).
    fn serve(&self, cmd: Command) -> Option<Reply> {
        self.serve_on(&self.e(), cmd)
    }

    fn serve_on(&self, e: &Arc<Engine>, cmd: Command) -> Option<Reply> {
        match e.serve(&cmd, wall_us()) {
            Served::Now(r) => Some(r),
            Served::NotMine => panic!("not the engine's"),
            Served::Later(mut rx) => {
                let t = Instant::now();
                while t.elapsed() < Duration::from_secs(5) {
                    match rx.try_recv() {
                        Ok(r) => return Some(r),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                            std::thread::sleep(Duration::from_millis(1))
                        }
                        Err(_) => return Some(Reply::Retry { hint: None }),
                    }
                }
                None
            }
        }
    }

    /// Record a pop's claims: delivered offsets, and no second live lease.
    fn claimed(&self, gi: usize, claims: &[PopClaim]) {
        let mut d = self.delivered.lock().unwrap();
        let mut live = self.live.lock().unwrap();
        for c in claims {
            for off in c.start_offset..=c.end_offset {
                d.insert((gi, c.pid, off));
            }
            // `gc` is "deleted" by its effect alone, its rows left in the
            // store: the claims a delete settled had leases nobody wrote.
            let Some(exp) = c.lease_expires_at_us.filter(|_| gi < CHECKED) else {
                continue;
            };
            let acquired = exp - 1_000_000;
            if let Some((w0, exp0)) = live.get(&(gi, c.pid)) {
                // 100 ms for the clocks of two engines.
                if *exp0 > acquired + 100_000 {
                    self.err(format!(
                        "two live leases: group {} pid {} held by {w0} to {exp0}, given to {} at {acquired}",
                        GROUPS[gi], c.pid, c.worker
                    ));
                }
            }
            live.insert((gi, c.pid), (c.worker.clone(), exp));
        }
    }

    fn ack(&self, gi: usize, c: &PopClaim) {
        let items: Vec<String> = {
            let sent = self.sent.lock().unwrap();
            let Some(v) = sent.get(&c.pid) else {
                return;
            };
            (c.start_offset..=c.end_offset)
                .filter_map(|o| v.get(o as usize).cloned())
                .collect()
        };
        let h = self.h.lock().unwrap();
        let t = h.ack_target(
            c.pid,
            "q",
            GROUPS[gi],
            &c.worker,
            &items
                .iter()
                .map(|s| (s.as_str(), AckStatus::Ok))
                .collect::<Vec<_>>(),
        );
        drop(h);
        let cmd = Command::Ack(AckCommand {
            request_id: self.rid(),
            targets: vec![t],
        });
        // The worker is done with its lease once it sends the ack: the engine
        // releases it when the ack RUNS, and another pop may claim the part
        // before the ack's answer (which waits for its checkpoint) comes back.
        {
            let mut live = self.live.lock().unwrap();
            if live.get(&(gi, c.pid)).is_some_and(|(w, _)| *w == c.worker) {
                live.remove(&(gi, c.pid));
            }
        }
        let _ = self.serve(cmd);
    }
}

fn claims_of(r: &Reply) -> Vec<PopClaim> {
    match r {
        Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        } => p.claims.clone(),
        _ => Vec::new(),
    }
}

fn run(seed: u64, secs: u64) {
    let room = Arc::new(AtomicU64::new(u64::MAX / 4));
    let level = Arc::new(AtomicU8::new(0));
    let mut h = H::with("stress", stress_knobs());
    h.queue("q", qcfg());
    let s = Arc::new(Shared {
        h: Mutex::new(h),
        stop: AtomicBool::new(false),
        stop_ckpt: AtomicBool::new(false),
        progress: AtomicU64::new(0),
        rid: AtomicU64::new(1),
        sent: Mutex::new(HashMap::new()),
        delivered: Mutex::new(HashSet::new()),
        live: Mutex::new(HashMap::new()),
        deleted: Mutex::new(HashSet::new()),
        deleted_names: Mutex::new(HashSet::new()),
        room,
        level,
        errors: Mutex::new(Vec::new()),
    });
    s.probes(&s.e());
    let mut threads = Vec::new();
    // The writer: appends to existing and new partitions.
    {
        let s = s.clone();
        threads.push(std::thread::spawn(move || {
            let mut rng = Rng(seed ^ 0x1111);
            let mut n = 0u64;
            let mut fresh = 0u64;
            while !s.stop.load(Ordering::Acquire) {
                let name = if rng.below(5) == 0 {
                    fresh += 1;
                    format!("n{fresh}")
                } else {
                    format!("p{}", rng.below(24))
                };
                if s.deleted_names.lock().unwrap().contains(&name) {
                    continue;
                }
                n += 1;
                let txn = format!("s{seed}-{n}");
                let mut h = s.h.lock().unwrap();
                h.now = wall_us();
                let pid = h.push("q", &name, &[txn.as_str()]);
                s.sent.lock().unwrap().entry(pid).or_default().push(txn);
                drop(h);
                s.progress.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_micros(300));
            }
        }));
    }
    // The checkpoints and the clock work (to the end: `stop_ckpt`, also set
    // when a check below panics, so the thread never outlives its test).
    struct StopCkpt(Arc<Shared>);
    impl Drop for StopCkpt {
        fn drop(&mut self) {
            self.0.stop_ckpt.store(true, Ordering::Release);
        }
    }
    let _stop_ckpt = StopCkpt(s.clone());
    let ckpt = {
        let s = s.clone();
        std::thread::spawn(move || {
            while !s.stop_ckpt.load(Ordering::Acquire) {
                let e = {
                    let mut h = s.h.lock().unwrap();
                    h.now = wall_us();
                    h.checkpoint();
                    h.e.clone()
                };
                e.tick(wall_us());
                s.progress.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_micros(500));
            }
        })
    };
    // Poppers: wildcard (wait and no wait) and pinned, acks now, later or never.
    for k in 0..3u64 {
        let s = s.clone();
        threads.push(std::thread::spawn(move || {
            let mut rng = Rng(seed ^ (0x2222 + k));
            let mut later: Vec<(usize, PopClaim, Instant)> = Vec::new();
            let mut i = 0u64;
            while !s.stop.load(Ordering::Acquire) {
                i += 1;
                let gi = rng.below(3) as usize;
                let w = format!("w{k}-{i}");
                let pinned = (rng.below(5) == 0).then(|| format!("p{}", rng.below(24)));
                let cmd = s.pop_cmd(GROUPS[gi], &w, &mut rng, pinned.clone());
                let cmd = if pinned.is_some() {
                    Command::PopPinned(cmd)
                } else {
                    Command::PopWildcard(cmd)
                };
                let e = s.e();
                let what = format!("{cmd:?}");
                match s.serve_on(&e, cmd) {
                    None => {
                        let g = super::state::read(&e.reg).get(T, "q", GROUPS[gi]);
                        let st = g.map(|g| {
                            let st = super::state::lock(&g.st);
                            format!(
                                "load {:?}, held {}, waiters {} + {} by name, dead {}",
                                st.load,
                                st.held.len(),
                                st.waiters.len(),
                                g.pinned.load(Ordering::Acquire),
                                g.dead.load(Ordering::Acquire)
                            )
                        });
                        s.err(format!(
                            "no answer in 5 s: {what}; same engine {}; leader {}; {:?}; group {st:?}; load_wait {}",
                            Arc::ptr_eq(&e, &s.e()),
                            e.leader.load(Ordering::Acquire),
                            e.engine_stats(),
                            super::state::lock(&e.load_wait).len()
                        ))
                    }
                    Some(r) => {
                        let cl = claims_of(&r);
                        s.claimed(gi, &cl);
                        for c in cl {
                            match rng.below(10) {
                                0..=6 => s.ack(gi, &c),
                                7 | 8 => later.push((gi, c, Instant::now())),
                                _ => {} // never: the lease runs out
                            }
                        }
                    }
                }
                let now = Instant::now();
                let (due, keep): (Vec<_>, Vec<_>) = later
                    .into_iter()
                    .partition(|(_, _, t)| now.duration_since(*t) > Duration::from_millis(300));
                later = keep;
                for (gi, c, _) in due {
                    s.ack(gi, &c);
                }
                s.progress.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    // Chaos: leadership resets, memory probes, late rows, deletes.
    {
        let s = s.clone();
        threads.push(std::thread::spawn(move || {
            let mut rng = Rng(seed ^ 0x3333);
            while !s.stop.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(20 + rng.below(80)));
                match rng.below(20) {
                    0 => {
                        let mut h = s.h.lock().unwrap();
                        h.failover_with(stress_knobs());
                        let e = h.e.clone();
                        drop(h);
                        s.probes(&e);
                    }
                    1..=3 => {
                        // Short of memory now and then: loads stop.
                        let small = rng.below(3) == 0;
                        s.room.store(
                            if small { 1 << 20 } else { u64::MAX / 4 },
                            Ordering::Relaxed,
                        );
                    }
                    4..=6 => s.level.store(rng.below(3) as u8, Ordering::Relaxed),
                    7 | 8 => {
                        // A late row of an earlier term moves a cursor back.
                        let mut h = s.h.lock().unwrap();
                        let name = format!("p{}", rng.below(24));
                        let Some(pid) = h.store.read(|r| r.pid_of(T, "q", &name)).ok().flatten()
                        else {
                            continue;
                        };
                        let Some(mut row) = h.cursor(pid, "ga") else {
                            continue;
                        };
                        if row.batch_end.is_some() || row.committed < 0 {
                            continue;
                        }
                        row.committed -= 1;
                        h.apply(&[Effect::CursorSet {
                            pid,
                            group: "ga".to_string(),
                            row,
                        }]);
                    }
                    9 => {
                        // A partition goes (one created by the run).
                        let name = format!("n{}", 1 + rng.below(20));
                        let h = s.h.lock().unwrap();
                        let pid = h.store.read(|r| r.pid_of(T, "q", &name)).ok().flatten();
                        let e = h.e.clone();
                        drop(h);
                        if let Some(pid) = pid {
                            s.deleted_names.lock().unwrap().insert(name);
                            s.deleted.lock().unwrap().insert(pid);
                            e.on_effect(&Effect::PartitionDelete { pid }, 0);
                        }
                    }
                    10 => {
                        let e = s.e();
                        e.on_effect(
                            &Effect::GroupDelete {
                                tenant: T.to_string(),
                                queue: "q".to_string(),
                                group: "gc".to_string(),
                            },
                            0,
                        );
                    }
                    _ => {}
                }
                s.progress.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    // The watchdog: some thread makes progress at least every 10 s.
    let end = Instant::now() + Duration::from_secs(secs);
    let mut last = (0u64, Instant::now());
    while Instant::now() < end {
        std::thread::sleep(Duration::from_millis(200));
        let p = s.progress.load(Ordering::Relaxed);
        if p != last.0 {
            last = (p, Instant::now());
        } else if last.1.elapsed() > Duration::from_secs(10) {
            panic!("seed {seed:#x}: no thread made progress for 10 s (a deadlock?)");
        }
    }
    s.stop.store(true, Ordering::Release);
    for t in threads {
        if let Err(p) = t.join() {
            std::panic::resume_unwind(p);
        }
    }
    let errors = s.errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "seed {seed:#x}: {errors:#?}");
    // Quiet: room again; every partition is drained within a bound.
    s.room.store(u64::MAX / 4, Ordering::Relaxed);
    s.level.store(0, Ordering::Relaxed);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let missing: Vec<(usize, Pid, u64)> = {
            let sent = s.sent.lock().unwrap();
            let d = s.delivered.lock().unwrap();
            let deleted = s.deleted.lock().unwrap();
            let mut m = Vec::new();
            for gi in 0..CHECKED {
                for (pid, v) in sent.iter() {
                    if deleted.contains(pid) {
                        continue;
                    }
                    for off in 0..v.len() as u64 {
                        if !d.contains(&(gi, *pid, off)) {
                            m.push((gi, *pid, off));
                        }
                    }
                }
            }
            m
        };
        if missing.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            // What the engine holds for the first one (diagnostics).
            let (gi, pid, _) = missing[0];
            let h = s.h.lock().unwrap();
            let e = h.e.clone();
            let row = h.cursor(pid, GROUPS[gi]);
            let head = h.store.read(|r| r.partition_head(pid)).ok().flatten();
            drop(h);
            let g = super::state::read(&e.reg).get(T, "q", GROUPS[gi]);
            let info = g.map(|g| {
                let st = format!("{:?}", super::state::lock(&g.st).load);
                let sh = super::state::lock(&e.shards[super::state::shard_of(pid)]);
                let pi = sh.pids.get(&pid).map(|pi| (pi.tail, pi.watchers.clone()));
                let gs = sh.groups.get(&g.id);
                let part = gs.and_then(|gs| gs.parts.get(&pid)).map(|p| {
                    format!(
                        "committed {} lease {:?} queued {} stale {} ready_at {} retry_at {} seed_ts {:?} dirty {} ver {} durable {} reserved {:?} timer_at {}",
                        p.cur.committed,
                        p.cur.lease.as_ref().map(|l| (l.worker.clone(), l.expires_us, l.foreign)),
                        p.queued,
                        p.ready_stale,
                        p.ready_at,
                        p.retry_at,
                        p.seed_ts,
                        p.dirty,
                        p.ver,
                        p.durable_ver,
                        p.reserved,
                        p.timer_at
                    )
                });
                let cold = gs.is_some_and(|gs| gs.cold.contains(&pid));
                let slots = gs.map_or(0, |gs| gs.ready.iter().filter(|x| **x == pid).count());
                format!(
                    "load {st}; pidinfo {pi:?}; part {part:?}; cold {cold}; slots {slots}; ready_n {}",
                    g.ready_n.load(Ordering::Acquire)
                )
            });
            eprintln!(
                "STUCK {} pid {pid}: row {row:?}; head {head:?}; engine now {}; {info:?}",
                GROUPS[gi],
                e.now_us()
            );
        }
        assert!(
            Instant::now() < deadline,
            "seed {seed:#x}: {} messages never delivered, e.g. {:?}",
            missing.len(),
            &missing[..missing.len().min(5)]
        );
        for gi in 0..CHECKED {
            let mut h = s.h.lock().unwrap();
            h.now = wall_us();
            let cl = h.wildcard_with("q", GROUPS[gi], "drain", |c| {
                c.max_parts = 0;
                c.budget = 10_000;
                c.lease_seconds = 1;
            });
            drop(h);
            s.claimed(gi, &cl);
            for c in &cl {
                s.ack(gi, c);
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    s.stop_ckpt.store(true, Ordering::Release);
    if let Err(p) = ckpt.join() {
        std::panic::resume_unwind(p);
    }
    let h = s.h.lock().unwrap();
    h.e.assert_whole_flags();
    let st = h.e.engine_stats();
    eprintln!(
        "stress {seed:#x}: {} messages, {st:?}",
        s.sent.lock().unwrap().values().map(Vec::len).sum::<usize>()
    );
}

#[test]
fn concurrent_commands_keep_the_invariants() {
    for seed in [
        0x9E37_79B9_7F4A_7C15u64,
        0xD1B5_4A32_D192_ED03,
        0x2545_F491_4F6C_DD1D,
    ] {
        run(seed, 1);
    }
}

/// The same, longer (run by hand:
/// `cargo test --lib consume::tests_stress::concurrent_long -- --ignored`).
#[test]
#[ignore]
fn concurrent_long() {
    let mut seed = 0x6A09_E667_F3BC_C908u64;
    for _ in 0..10 {
        seed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        run(seed | 1, 20);
    }
}
