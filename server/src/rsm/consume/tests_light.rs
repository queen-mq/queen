//! The 2.12 light group load and its memory net ([`super::load`]): a new
//! leader builds a part only where a timer must act, queues partitions with
//! work as cold entries, watches the idle ones, runs few loads at once, and
//! stops a load that would not fit in memory, refusing only that group.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::effect::Effect;
use crate::rsm::entry::Outcome;

use super::state::lock;
use super::tests::{aggressive_unload, claims, knobs, mode, only, qcfg, H};
use super::tests_unload::drained;
use super::{wall_us, Knobs};
use crate::rsm::store::Store;

fn light() -> Knobs {
    Knobs {
        idle_unload_us: 60_000_000,
        ..knobs()
    }
}

/// Every claim of a pop that takes everything ready.
fn take_all(h: &mut H, q: &str, g: &str, w: &str) -> Vec<crate::rsm::entry::PopClaim> {
    h.wildcard_with(q, g, w, |c| {
        c.max_parts = 0;
        c.budget = 100_000;
    })
}

/// After a failover, a group's first wildcard pop on a queue of idle
/// partitions, partitions with work, leased ones and a group with no cursor
/// rows: few parts, every message once, leases expire and redeliver, an
/// append to a never-loaded partition wakes a parked pop, and a previous
/// leader's late cursor row on a partition with no part is honoured.
#[test]
fn a_light_load_delivers_what_a_full_load_did() {
    if aggressive_unload() {
        return;
    }
    let mut h = H::with("light-load", light());
    // 40 partitions consumed to their tails (cursor rows at the tail).
    drained(&mut h, "q", "g", 40);
    // Work on p0..p9; p10 and p11 leased by a worker that never acks.
    let mut work = BTreeSet::new();
    for i in 0..10 {
        work.insert(h.push("q", &format!("p{i}"), &[&format!("x{i}")]));
    }
    let mut leased = BTreeSet::new();
    for i in 10..12 {
        let pid = h.push("q", &format!("p{i}"), &[&format!("x{i}")]);
        let c = only(h.pinned("q", &format!("p{i}"), "g", "wl"));
        assert_eq!(c.pid, pid);
        leased.insert(pid);
    }
    // A group with no cursor row anywhere, `new` from its registration: the
    // messages before it are not its, the one after is.
    h.queue("q2", qcfg());
    for i in 0..20 {
        h.push("q2", &format!("p{i}"), &[&format!("old{i}")]);
    }
    let first = h.wildcard_with("q2", "gn", "wn", |c| c.sub = mode("new"));
    assert!(first.is_empty());
    h.checkpoint();
    h.advance(1_000_000);
    let fresh = h.push("q2", "p5", &["new5"]);
    h.checkpoint();

    h.failover_with(light());
    let got: BTreeSet<_> = take_all(&mut h, "q", "g", "w2")
        .iter()
        .map(|c| {
            assert_eq!((c.start_offset, c.end_offset), (1, 1), "{c:?}");
            c.pid
        })
        .collect();
    assert_eq!(got, work, "every partition with work, once");
    let s = h.e.engine_stats();
    assert_eq!(
        (s.parts, s.partitions),
        (12, 40),
        "parts only for the claims and the leases: {s:?}"
    );
    assert!(take_all(&mut h, "q", "g", "w2").is_empty(), "nothing twice");

    // `new` with no cursor row: only the message after its registration.
    let c = only(take_all(&mut h, "q2", "gn", "wn"));
    assert_eq!((c.pid, c.start_offset), (fresh, 1));
    let s = h.e.engine_stats();
    assert_eq!(s.parts, 13, "{s:?}");

    // The leases loaded from the rows run out, and redeliver (with those of
    // the claims above, never acked).
    h.advance(61_000_000);
    let again: Vec<_> = take_all(&mut h, "q", "g", "w3");
    let pids: BTreeSet<_> = again.iter().map(|c| c.pid).collect();
    let all: BTreeSet<_> = work.union(&leased).copied().collect();
    assert_eq!(pids, all);
    assert!(again.iter().all(|c| c.delivery_attempt == 2), "{again:?}");

    // An append to a partition no part was ever built for wakes a parked pop.
    let mut c = h.pop_cmd("q", "g", "w4");
    c.wait = true;
    c.deadline_us = wall_us() + 10_000_000;
    h.now = wall_us();
    let mut rx = h.later(Command::PopWildcard(c));
    assert!(rx.try_recv().is_err(), "nothing to claim yet");
    h.now = wall_us();
    let p30 = h.push("q", "p30", &["late30"]);
    let mut woke = false;
    for _ in 0..3000 {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            match r {
                Reply::Done {
                    outcome: Outcome::Pop(p),
                    ..
                } => {
                    assert_eq!(p.claims.len(), 1, "{p:?}");
                    assert_eq!(p.claims[0].pid, p30);
                    woke = true;
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(woke, "the parked pop never got the message");

    // A previous leader's row, applied late, moves p20's cursor back: p20
    // has no part here, and its message is delivered again.
    let p20 = h.pid_of("q", "p20");
    let mut row = h.cursor(p20, "g").expect("a row");
    row.committed = -1;
    h.apply(&[Effect::CursorSet {
        pid: p20,
        group: "g".to_string(),
        row,
    }]);
    let c = only(take_all(&mut h, "q", "g", "w5"));
    assert_eq!((c.pid, c.start_offset, c.end_offset), (p20, 0, 0));
}

/// The memory net: a load that does not fit stops before it adds anything,
/// its held pop is refused `overloaded` (429), nothing is leased and the
/// engine holds what it held; a later pop with room loads and delivers.
#[test]
fn a_load_short_of_memory_refuses_its_group_until_it_fits() {
    let mut h = H::with("light-mem", knobs());
    h.queue("q", qcfg());
    let mut pids = Vec::new();
    for i in 0..50 {
        pids.push(h.push("q", &format!("p{i}"), &[&format!("m{i}")]));
    }
    h.failover();
    let room = Arc::new(AtomicU64::new(1 << 20));
    let r2 = room.clone();
    h.e.set_mem_probe(Arc::new(move || Some(r2.load(Ordering::Acquire))));
    let before = h.e.engine_stats();
    let c = h.pop_cmd("q", "g", "w1");
    match h.serve(Command::PopWildcard(c)) {
        Reply::Refused(r) => assert!(r.is_overloaded(), "{r:?}"),
        other => panic!("expected the overloaded refusal, got {other:?}"),
    }
    let after = h.e.engine_stats();
    assert_eq!(
        (after.parts, after.partitions),
        (before.parts, before.partitions)
    );
    assert_eq!(h.e.loads_refused.load(Ordering::Acquire), 1);
    assert_eq!(h.e.load_refusals.load(Ordering::Acquire), 1);
    h.checkpoint();
    for pid in &pids {
        assert!(
            h.cursor(*pid, "g").is_none_or(|r| r.batch_end.is_none()),
            "nothing leased on {pid}"
        );
    }
    // Room again: the next pop loads and delivers.
    room.store(u64::MAX / 2, Ordering::Release);
    let got = take_all(&mut h, "q", "g", "w2");
    assert_eq!(got.len(), 50);
}

/// The memory net checks between chunks too: a load of a queue larger than a
/// chunk whose headroom falls while it runs stops, takes back what it added
/// (cold entries, watches) and refuses its group.
#[test]
fn a_load_stops_midway_and_takes_back_what_it_added() {
    let mut h = H::with("light-mem-mid", knobs());
    h.queue("q", qcfg());
    for i in 0..3000 {
        h.push("q", &format!("p{i}"), &["m"]);
    }
    h.failover();
    let calls = Arc::new(AtomicU64::new(0));
    let c2 = calls.clone();
    // Room for the whole load at the first look, none at the second.
    h.e.set_mem_probe(Arc::new(move || {
        let n = c2.fetch_add(1, Ordering::AcqRel);
        Some(if n == 0 { 1 << 40 } else { (1 << 20) + n })
    }));
    let c = h.pop_cmd("q", "g", "w1");
    match h.serve(Command::PopWildcard(c)) {
        Reply::Refused(r) => assert!(r.is_overloaded(), "{r:?}"),
        other => panic!("expected the overloaded refusal, got {other:?}"),
    }
    assert!(calls.load(Ordering::Acquire) >= 2, "checked after a chunk");
    let s = h.e.engine_stats();
    assert_eq!((s.parts, s.partitions), (0, 0), "{s:?}");
    assert_eq!(h.e.ready_count(super::tests::T, "q", "g"), Some(0));
}

/// At most `QUEEN_CONSUME_LOADS_MAX` loads run at once; the others wait their
/// turn and their pops are answered when they ran.
#[test]
fn loads_wait_their_turn() {
    let mut h = H::with(
        "light-loads-max",
        Knobs {
            loads_max: 1,
            ..knobs()
        },
    );
    for q in ["qa", "qb", "qc"] {
        h.queue(q, qcfg());
        for i in 0..5 {
            h.push(q, &format!("p{i}"), &["m"]);
        }
    }
    h.failover_with(Knobs {
        loads_max: 1,
        ..knobs()
    });
    let mut rxs = Vec::new();
    for q in ["qa", "qb", "qc"] {
        let c = h.pop_cmd(q, "g", "w");
        match h.e.serve(&Command::PopWildcard(c), h.now) {
            super::Served::Later(rx) => rxs.push(rx),
            super::Served::Now(r) => panic!("answered at once: {r:?}"),
            super::Served::NotMine => panic!("not mine"),
        }
        assert!(h.e.loading.load(Ordering::Acquire) <= 1);
    }
    h.e.wait_loads();
    for mut rx in rxs {
        let mut got = None;
        for _ in 0..2000 {
            h.checkpoint();
            if let Ok(r) = rx.try_recv() {
                got = Some(r);
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        match got {
            Some(Reply::Done { outcome, .. }) => assert_eq!(claims(&outcome).len(), 5),
            other => panic!("{other:?}"),
        }
    }
}

/// Building the part of a cold entry away from the front of the ready list
/// (a pinned pop, an ack or seek by name, a transaction) never searches the
/// list: the entry keeps its slot. 200,000 cold entries in one shard, then
/// 990 pinned pops on cold partitions at the back.
#[test]
fn a_cold_entry_far_back_is_built_without_a_search() {
    if aggressive_unload() {
        return;
    }
    let mut h = H::with("light-far", knobs());
    h.queue("q", qcfg());
    let mut names = Vec::new();
    for i in 0..1000 {
        let pid = h.push("q", &format!("p{i}"), &["m"]);
        assert_eq!(pid % 16, 1, "one shard");
        names.push(format!("p{i}"));
        h.skip_pids(15);
    }
    h.failover();
    // The load queues all 1000 cold; this pop claims 10 of them.
    assert_eq!(h.wildcard("q", "g", "w0").len(), 10);
    let g = super::state::read(&h.e.reg)
        .get(super::tests::T, "q", "g")
        .expect("group");
    {
        let mut sh = lock(&h.e.shards[1]);
        let gs = sh.groups.get_mut(&g.id).expect("shard");
        assert_eq!(gs.cold.len(), 990);
        // 200,000 more ahead of them (ids no partition has: never reached).
        for k in 0..200_000u64 {
            let pid = 1 + 16 * (1_000_000 + k);
            gs.cold.insert(pid);
            gs.ready.push_front(pid);
            g.ready_n.fetch_add(1, Ordering::AcqRel);
        }
    }
    let len = |h: &H| lock(&h.e.shards[1]).groups[&g.id].ready.len();
    let before = len(&h);
    let t = std::time::Instant::now();
    let mut got = 0;
    for name in names.iter().skip(10) {
        let cl = h.pinned("q", name, "g", "wp");
        got += cl.len();
    }
    let took = t.elapsed();
    eprintln!("990 pinned pops behind 200,000 cold entries: {took:?}");
    assert_eq!(got, 990, "each pinned pop claimed its message");
    assert_eq!(len(&h), before, "no slot was searched for and removed");
    assert!(
        took < std::time::Duration::from_secs(20),
        "990 pinned pops took {took:?}"
    );
}

/// L5: a part with work that waits in its group's ready list unclaimed for
/// the idle window becomes a cold entry in its slot (a slow group does not
/// grow to one part per partition); under memory pressure the window is
/// short (soft: 30 s). Its messages are delivered as before.
#[test]
fn a_part_waiting_unclaimed_for_the_window_turns_cold() {
    if aggressive_unload() {
        return;
    }
    let mut h = H::with("light-l5", light());
    h.queue("q", qcfg());
    let mut pids = BTreeSet::new();
    for i in 0..20 {
        pids.insert(h.push("q", &format!("p{i}"), &["a"]));
    }
    // The group takes one message from each, acks, and more arrive: its
    // parts are built and wait in the ready list with work.
    let first = take_all(&mut h, "q", "g", "w1");
    assert_eq!(first.len(), 20);
    for c in &first {
        h.ack(
            c.pid,
            "q",
            "g",
            &c.worker,
            &[("a", crate::rsm::planner::AckStatus::Ok)],
        );
    }
    h.checkpoint();
    for i in 0..20 {
        h.push("q", &format!("p{i}"), &["b"]);
    }
    h.checkpoint();
    let s = h.e.engine_stats();
    assert_eq!((s.parts, s.cold), (20, 0), "{s:?}");
    h.advance(30_000_000);
    h.e.tick(h.now);
    assert_eq!(h.e.engine_stats().parts, 20, "not a window yet");
    h.advance(31_000_000);
    h.e.tick(h.now);
    let s = h.e.engine_stats();
    assert_eq!((s.parts, s.cold), (0, 20), "{s:?}");
    assert_eq!(h.e.ready_count(super::tests::T, "q", "g"), Some(20));
    let got: BTreeSet<_> = take_all(&mut h, "q", "g", "w2")
        .iter()
        .map(|c| {
            assert_eq!((c.start_offset, c.end_offset), (1, 1));
            c.pid
        })
        .collect();
    assert_eq!(got, pids);

    // Soft memory pressure: 30 s is enough.
    let mut h = H::with("light-l5-soft", light());
    h.e.set_level_probe(Arc::new(|| 1));
    h.queue("q", qcfg());
    for i in 0..5 {
        h.push("q", &format!("p{i}"), &["a"]);
    }
    let first = take_all(&mut h, "q", "g", "w1");
    for c in &first {
        h.ack(
            c.pid,
            "q",
            "g",
            &c.worker,
            &[("a", crate::rsm::planner::AckStatus::Ok)],
        );
    }
    h.checkpoint();
    for i in 0..5 {
        h.push("q", &format!("p{i}"), &["b"]);
    }
    h.checkpoint();
    h.advance(31_000_000);
    h.e.tick(h.now);
    let s = h.e.engine_stats();
    assert_eq!((s.parts, s.cold), (0, 5), "{s:?}");
}

/// L5: a long-poll wildcard pop is served from what a running load queued so
/// far (here the load is stopped after its first chunk until the test lets
/// it go on); a `wait=false` pop stays held until the load ends.
#[test]
fn a_long_poll_is_served_while_its_group_loads() {
    let mut h = H::with("light-during", knobs());
    h.queue("q", qcfg());
    for i in 0..3000 {
        h.push("q", &format!("p{i}"), &["m"]);
    }
    h.failover();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let go_rx = std::sync::Mutex::new(go_rx);
    let calls = AtomicU64::new(0);
    // The probe runs before each chunk: the second call waits for the test.
    h.e.set_mem_probe(Arc::new(move || {
        if calls.fetch_add(1, Ordering::AcqRel) == 1 {
            let _ = go_rx.lock().unwrap().recv();
        }
        None
    }));
    let serve = |h: &mut H, c: crate::rsm::planner::PopCommand| match h
        .e
        .serve(&Command::PopWildcard(c), h.now)
    {
        super::Served::Later(rx) => rx,
        super::Served::Now(r) => panic!("answered at once: {r:?}"),
        super::Served::NotMine => panic!("not mine"),
    };
    let mut c = h.pop_cmd("q", "g", "wl");
    c.wait = true;
    c.deadline_us = wall_us() + 20_000_000;
    h.now = wall_us();
    let mut long = serve(&mut h, c);
    let mut got = None;
    for _ in 0..5000 {
        h.checkpoint();
        if let Ok(r) = long.try_recv() {
            got = Some(r);
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    match got {
        Some(Reply::Done { outcome, .. }) => assert!(!claims(&outcome).is_empty()),
        other => panic!("the long poll was not served during the load: {other:?}"),
    }
    assert_eq!(
        h.e.loading.load(Ordering::Acquire),
        1,
        "the load still runs"
    );
    let c = h.pop_cmd("q", "g", "ws");
    let mut short = serve(&mut h, c);
    std::thread::sleep(std::time::Duration::from_millis(20));
    h.checkpoint();
    assert!(
        short.try_recv().is_err(),
        "wait=false is held during the load"
    );
    go_tx.send(()).unwrap();
    h.e.wait_loads();
    let mut got = None;
    for _ in 0..5000 {
        h.checkpoint();
        if let Ok(r) = short.try_recv() {
            got = Some(r);
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    match got {
        Some(Reply::Done { outcome, .. }) => assert_eq!(claims(&outcome).len(), 10),
        other => panic!("{other:?}"),
    }
}

/// A part built from a cold entry by a pinned pop keeps the entry's slot
/// (stale); once consumed and taken out of the list by a walk, it still gets
/// its idle look and goes a window later.
#[test]
fn a_part_built_by_name_from_a_cold_entry_still_goes_when_idle() {
    if aggressive_unload() {
        return;
    }
    let mut h = H::with("light-stale", light());
    h.queue("q", qcfg());
    for i in 0..3 {
        h.push("q", &format!("p{i}"), &["a"]);
    }
    h.failover_with(light());
    // Load with a width of one: p0 claimed, p1 and p2 stay cold.
    let first = only(h.wildcard_with("q", "g", "w0", |c| c.max_parts = 1));
    h.ack(
        first.pid,
        "q",
        "g",
        "w0",
        &[("a", crate::rsm::planner::AckStatus::Ok)],
    );
    assert_eq!(h.e.engine_stats().cold, 2);
    let p2 = h.pid_of("q", "p2");
    let c = only(h.pinned("q", "p2", "g", "wp"));
    assert_eq!(c.pid, p2);
    h.ack(
        p2,
        "q",
        "g",
        "wp",
        &[("a", crate::rsm::planner::AckStatus::Ok)],
    );
    h.checkpoint();
    // The walk takes p1 and drops p2's stale slot.
    let c = only(take_all(&mut h, "q", "g", "w1"));
    h.ack(
        c.pid,
        "q",
        "g",
        "w1",
        &[("a", crate::rsm::planner::AckStatus::Ok)],
    );
    h.checkpoint();
    assert_eq!(h.e.ready_count(super::tests::T, "q", "g"), Some(0));
    h.advance(61_000_000);
    h.e.tick(h.now);
    let s = h.e.engine_stats();
    assert_eq!((s.parts, s.cold), (0, 0), "{s:?}");
}

/// A previous leader's late cursor row on a partition with no part is taken
/// from the effect itself: apply reports it BEFORE its store commit, and a
/// pop that came in between and built the part from the store would read the
/// row before it (the cursor at the tail), leaving the message undelivered
/// until the next append.
#[test]
fn a_late_row_is_honoured_before_its_store_commit() {
    if aggressive_unload() {
        return;
    }
    let mut h = H::with("light-late-row", light());
    drained(&mut h, "q", "g", 5);
    h.failover_with(light());
    assert!(take_all(&mut h, "q", "g", "w1").is_empty());
    assert_eq!(h.e.engine_stats().parts, 0);
    let p3 = h.pid_of("q", "p3");
    let mut row = h.cursor(p3, "g").expect("a row");
    row.committed = -1;
    let e = Effect::CursorSet {
        pid: p3,
        group: "g".to_string(),
        row,
    };
    // Reported, not yet in the store.
    h.e.on_effect(&e, 0);
    let c = only(take_all(&mut h, "q", "g", "w2"));
    assert_eq!((c.pid, c.start_offset, c.end_offset), (p3, 0, 0));
    // Leased now: nothing twice.
    assert!(take_all(&mut h, "q", "g", "w3").is_empty());
}

/// `ready_n` stays exact when a pid has two slots in a ready list (a slot left
/// in place by a single delete, then the part back with a new slot) and a bulk
/// delete takes both: every slot is counted out (it stayed one too high for
/// good before).
#[test]
fn ready_n_stays_exact_through_a_single_then_a_bulk_delete() {
    if aggressive_unload() {
        return;
    }
    let mut h = H::with("light-ghost", light());
    h.queue("q", qcfg());
    for i in 0..4 {
        h.push("q", &format!("p{i}"), &["a"]);
    }
    h.failover_with(light());
    // p0 claimed, p1..p3 cold.
    let first = only(h.wildcard_with("q", "g", "w0", |c| c.max_parts = 1));
    let p2 = h.pid_of("q", "p2");
    let p3 = h.pid_of("q", "p3");
    assert_ne!(first.pid, p2);
    // A single, group-scoped delete of p2: its cold slot stays as a ghost.
    h.e.drop_pid(p2, Some("g"));
    // A pinned pop brings the part back with a slot of its own.
    let c = only(h.pinned("q", "p2", "g", "wp"));
    assert_eq!(c.pid, p2);
    // A bulk delete of p2 and p3 takes every slot of both.
    h.e.drop_pids(&[p2, p3], Some("g"));
    let slots: usize =
        h.e.shards
            .iter()
            .map(|s| {
                let sh = lock(s);
                sh.groups.values().map(|gs| gs.ready.len()).sum::<usize>()
            })
            .sum();
    assert_eq!(h.e.ready_count(super::tests::T, "q", "g"), Some(slots));
    assert_eq!(slots, 1, "p1's cold slot is left");
}

/// What the engine holds per partition, measured with the counting allocator
/// over 100,000 partitions of one group (state built directly in the shards,
/// as a light load builds it): an idle partition (the shared partition info
/// with the group as watcher), a cold entry on top of it, a built part on top
/// of it. Printed; loose bounds asserted.
#[test]
fn bytes_per_idle_partition_cold_entry_and_part() {
    use super::state::{Cur, GroupCfg, GroupShard, Load, Part, PidInfo};
    const N: u64 = 100_000;
    let h = H::with("light-bytes", light());
    let g = h.e.intern(
        super::tests::T,
        "q",
        "g",
        GroupCfg {
            queue: qcfg(),
            meta: None,
        },
        Load::Full,
    );
    let each = |f: &dyn Fn(&mut super::state::Shard, u64)| -> Option<f64> {
        let ((), held) = crate::test_alloc::held_during(|| {
            for pid in 1..=N {
                let mut sh = lock(&h.e.shards[super::state::shard_of(pid)]);
                f(&mut sh, pid);
            }
        });
        held.map(|b| b as f64 / N as f64)
    };
    let idle = each(&|sh, pid| {
        let mut watchers = smallvec::SmallVec::new();
        watchers.push(g.id);
        sh.pids.insert(
            pid,
            PidInfo {
                tail: 0,
                log_start: 0,
                txns_start: 0,
                rows_start: 0,
                last_append_us: 0,
                watchers,
            },
        );
        sh.groups
            .entry(g.id)
            .or_insert_with(|| GroupShard::new(g.clone()));
    });
    let cold = each(&|sh, pid| {
        sh.groups.get_mut(&g.id).expect("shard").push_cold(pid);
    });
    // The cold entries go (their part is built in their slot).
    for s in h.e.shards.iter() {
        let mut sh = lock(s);
        if let Some(gs) = sh.groups.get_mut(&g.id) {
            gs.cold.clear();
        }
    }
    let part = each(&|sh, pid| {
        sh.groups
            .get_mut(&g.id)
            .expect("shard")
            .parts
            .insert(pid, Box::new(Part::new(Cur::fresh(0, 0), true)));
    });
    let (Some(idle), Some(cold), Some(part)) = (idle, cold, part) else {
        return; // not the counting allocator (the binary's test target)
    };
    eprintln!(
        "engine, per partition of one group over {N}: idle (watch only) {idle:.0} B, \
         cold entry +{cold:.0} B, built part +{part:.0} B"
    );
    assert!(idle < 300.0, "idle {idle}");
    assert!(cold < 64.0, "cold {cold}");
    assert!(part < 900.0, "part {part}");
}

/// A group's registration drops the parts a plain pinned pop seeded without a
/// row: every slot of such a pid leaves the ready lists and is counted out of
/// `ready_n` (a pid can hold two: a stale or ghost slot and a new one). Before,
/// one unready per part left `ready_n` too high for good (found by the
/// concurrency stress, group `gc`).
#[test]
fn registration_counts_every_slot_it_removes() {
    use super::load::{registration_meta, Seed};
    let mut h = H::with("light-register", knobs());
    h.queue("q", qcfg());
    let pid = h.push("q", "p0", &["a"]);
    let g =
        h.e.store
            .read(|r| h.e.group_for(r, super::tests::T, "q", "g"))
            .expect("read")
            .expect("group");
    assert!(g.cfg().meta.is_none(), "not registered yet");
    let now = h.now;
    h.e.store
        .read(|r| {
            let fr = h.e.frames(r, &None);
            h.e.ensure_part(r, &fr, &g, pid, Seed::Policy, now)
        })
        .expect("built");
    // A second slot of the same pid (a ghost left by a delete, then the
    // part back with a slot of its own).
    {
        let mut sh = lock(&h.e.shards[super::state::shard_of(pid)]);
        let gs = sh.groups.get_mut(&g.id).expect("shard");
        assert_eq!(gs.ready.len(), 1);
        gs.ready.push_front(pid);
        g.ready_n.fetch_add(1, Ordering::AcqRel);
    }
    let meta = registration_meta("", "", &mode("all"), false, now);
    h.e.register(&g, meta, None);
    let slots: usize =
        h.e.shards
            .iter()
            .map(|s| lock(s).groups.get(&g.id).map_or(0, |gs| gs.ready.len()))
            .sum();
    assert_eq!(slots, 0);
    assert_eq!(
        g.ready_n.load(Ordering::Acquire),
        0,
        "ready_n counts every slot out"
    );
}

/// A late cursor row of an earlier term never overwrites a change of this
/// term that no checkpoint carried yet (a claim whose answer waits on it):
/// the answer comes, and the partition is not handed out a second time.
/// Before, the row replaced the part's cursor (the lease went), marked it
/// durable, and the answer waited for a checkpoint that never took it.
#[test]
fn a_late_row_never_overwrites_an_unsaved_change() {
    if aggressive_unload() {
        return;
    }
    let mut h = H::with("light-late-dirty", knobs());
    h.queue("q", qcfg());
    let pid = h.push("q", "p0", &["a"]);
    let c = only(h.wildcard("q", "g", "w0"));
    h.ack(
        c.pid,
        "q",
        "g",
        "w0",
        &[("a", crate::rsm::planner::AckStatus::Ok)],
    );
    h.checkpoint();
    h.push("q", "p0", &["b"]);
    let stale = h.cursor(pid, "g").expect("a row");
    // The claim of `b`: its answer waits for the checkpoint.
    let cmd = h.pop_cmd("q", "g", "w1");
    let mut rx = h.later(Command::PopWildcard(cmd));
    // An earlier term's row, applied late, before that checkpoint.
    let mut row = stale;
    row.committed = -1;
    h.e.on_effect(
        &Effect::CursorSet {
            pid,
            group: "g".to_string(),
            row,
        },
        0,
    );
    let mut got = None;
    for _ in 0..200 {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            got = Some(r);
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    match got {
        Some(Reply::Done { outcome, .. }) => {
            let c = only(claims(&outcome));
            assert_eq!((c.pid, c.start_offset, c.end_offset), (pid, 1, 1));
        }
        other => panic!("the claim's answer never came: {other:?}"),
    }
    assert!(
        take_all(&mut h, "q", "g", "w2").is_empty(),
        "leased: not handed out again"
    );
}
