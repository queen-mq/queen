//! The group load that reads a chunk of partitions at a time (2026-12-23,
//! [`super::load`]): the walk of the tables says what a read of each partition
//! says, every partition is loaded once whatever the threads, what happens to
//! a partition between the read of its rows and its place in the engine is not
//! lost, and neither a running load nor a stopped one keeps the parts its
//! readers are done with.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::effect::{CursorRow, Effect, GarbageScope, Pid};
use crate::rsm::entry::{Outcome, PopClaim};
use crate::rsm::store::rows::GarbageRow;
use crate::rsm::store::{Store, TypedReads, TypedWrites, Writes};

use super::load::{look, look_one, LOAD_RANGE};
use super::state::{read, Group, GroupCfg, Load};
use super::tests::{aggressive_unload, claims, knobs, qcfg, H, T};
use super::{wall_us, Knobs, Served};

const IDLE: i64 = 60_000_000;

fn unloading() -> Knobs {
    Knobs {
        idle_unload_us: IDLE,
        ..knobs()
    }
}

/// `g` reads and acknowledges everything `q` holds: the partitions it read.
fn consume(h: &mut H, q: &str, g: &str) -> BTreeSet<Pid> {
    let mut all = BTreeSet::new();
    loop {
        let got = h.wildcard_with(q, g, "w", |c| {
            c.max_parts = 0;
            c.budget = 100_000;
            c.auto_ack = true;
        });
        h.checkpoint();
        if got.is_empty() {
            return all;
        }
        for c in got {
            assert!(all.insert(c.pid), "{} read twice", c.pid);
        }
    }
}

/// A cursor row at `committed`, a batch leased up to `batch_end`.
fn at(committed: i64, batch_end: Option<u64>) -> CursorRow {
    CursorRow {
        committed,
        batch_end,
        worker: batch_end.map(|_| "w".to_string()),
        lease_expires_at_us: None,
        lease_acquired_at_us: None,
        batch_retry_count: 0,
        attempt_offset: None,
        attempt_count: 0,
        total_consumed: 0,
        lease_conflated: false,
        delivered: Vec::new(),
        created_at_us: 1,
        metadata: String::new(),
        released: None,
    }
}

fn serve(h: &H, cmd: Command) -> tokio::sync::oneshot::Receiver<Reply> {
    match h.e.serve(&cmd, h.now) {
        Served::Later(rx) => rx,
        Served::Now(r) => panic!("answered at once: {r:?}"),
        Served::NotMine => panic!("not mine"),
    }
}

fn answer(h: &mut H, mut rx: tokio::sync::oneshot::Receiver<Reply>) -> Reply {
    for _ in 0..10_000 {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            return r;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("no answer");
}

fn popped(r: Reply) -> Vec<PopClaim> {
    match r {
        Reply::Done { outcome, .. } => claims(&outcome),
        other => panic!("expected claims, got {other:?}"),
    }
}

/// The walks say what a read of each partition says, for partitions close
/// together and far apart, of several queues, deleted ones, and with few
/// cursor rows a partition or more than a walk reads.
#[test]
fn a_walk_of_the_rows_says_what_a_read_of_each_says() {
    let mut h = H::new("load-look");
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move |n: u64| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng % n
    };
    let mut pids: Vec<Pid> = Vec::new();
    for i in 0..600 {
        let q = ["qa", "qb"][next(2) as usize];
        pids.push(h.push(q, &format!("p{i}"), &["m"]));
        if i > 400 {
            h.skip_pids(next(40));
        }
    }
    let mut w = h.store.write().expect("write");
    for (i, pid) in pids.iter().enumerate() {
        // Many rows a partition in the middle: a walk gives up there.
        let groups = if (200..300).contains(&i) { 80 } else { next(4) };
        for k in 0..groups {
            let row = at(next(9) as i64 - 1, (next(3) == 0).then_some(7));
            // "g1", and names that begin as it does.
            w.put_cursor(*pid, &format!("g{k}"), &row).expect("cursor");
        }
        if next(10) == 0 {
            let row = GarbageRow {
                deleted_at_us: 1,
                scope: GarbageScope::Queue,
                queue_id: None,
                resume: Vec::new(),
            };
            w.put_garbage(*pid, &row).expect("garbage");
        }
    }
    w.commit().expect("commit");
    let cfg = GroupCfg {
        queue: qcfg(),
        meta: None,
    };
    let (mut heads, mut cursors) = (0, 0);
    for name in ["g0", "g1", "g3", "g", "nobody"] {
        let g = Group::new(1, T, "qa", name, cfg.clone(), Load::Partial);
        for _ in 0..60 {
            let from = next(pids.len() as u64) as usize;
            let upto = (from + 1 + next(300) as usize).min(pids.len());
            // Some of them left out, and ids no partition has.
            let some: Vec<Pid> = (pids[from]..=pids[upto - 1])
                .filter(|p| next(5) > 0 || *p == pids[from])
                .collect();
            h.store
                .read(|r| {
                    let walked = look(r, &g, &some)?;
                    for (pid, seen) in some.iter().zip(&walked) {
                        assert_eq!(*seen, look_one(r, &g, *pid)?, "group {name}, pid {pid}");
                        heads += usize::from(seen.head.is_some());
                        cursors += usize::from(seen.cur.is_some());
                    }
                    Ok(())
                })
                .expect("read");
        }
    }
    assert!(heads > 2_000 && cursors > 2_000, "{heads}, {cursors}");
}

/// Partitions in blocks that lie across the ends of the ranges the threads
/// take, the first one mixed with those of another queue: several threads
/// load each of them once.
#[test]
fn threads_load_every_partition_once() {
    let mut h = H::with("load-threads", unloading());
    let first = h.push("q", "first", &["m"]);
    let mut ours = BTreeSet::from([first]);
    let mut last = first;
    for block in 0..6 {
        if block > 0 {
            h.skip_pids(first + block * LOAD_RANGE - 75 - last - 1);
        }
        for i in 0..150 {
            last = h.push("q", &format!("b{block}-{i}"), &["m"]);
            ours.insert(last);
            if block == 0 {
                last = h.push("other", &format!("p{i}"), &["m"]);
            }
        }
        assert!(block == 0 || ours.contains(&(first + block * LOAD_RANGE)));
    }
    h.failover_with(unloading());
    assert_eq!(consume(&mut h, "q", "g"), ours);
    assert_eq!(h.e.engine_stats().partitions, ours.len());
}

/// The load is held between the read of a chunk's rows and their place in the
/// engine, and there a message arrives for a partition the group had read to
/// its end, another partition is deleted, and a third one's cursor is moved
/// back: the load says what is true after them. Twice: with nobody else on
/// the queue, and with another group that holds its partitions already.
#[test]
fn what_happens_while_a_load_reads_is_not_lost() {
    for other in [false, true] {
        let mut h = H::with("load-between", unloading());
        let pids: Vec<Pid> = (0..12)
            .map(|i| h.push("q", &format!("p{i}"), &["m"]))
            .collect();
        assert_eq!(consume(&mut h, "q", "g").len(), 12);
        assert_eq!(consume(&mut h, "q", "g2").len(), 12);
        h.failover_with(unloading());
        if other {
            assert!(consume(&mut h, "q", "g2").is_empty());
        }
        let (looked, seen) = channel::<()>();
        let (go, wait) = channel::<()>();
        *super::state::lock(&h.e.at_look) = Some(Box::new(move || {
            looked.send(()).unwrap();
            wait.recv().unwrap();
        }));
        let mut c = h.pop_cmd("q", "g", "w");
        c.max_parts = 0;
        let rx = serve(&h, Command::PopWildcard(c));
        seen.recv().unwrap();
        assert_eq!(h.push("q", "p3", &["n"]), pids[3]);
        h.apply(&[Effect::CursorSet {
            pid: pids[7],
            group: "g".to_string(),
            row: at(-1, None),
        }]);
        h.e.on_effect(&Effect::PartitionDelete { pid: pids[5] }, 0);
        let mut w = h.store.write().expect("write");
        let row = w.partition(pids[5]).expect("read").expect("row");
        w.del_partition(pids[5], &row).expect("delete");
        w.commit().expect("commit");
        drop(w);
        go.send(()).unwrap();
        h.e.wait_loads();
        let got: BTreeSet<Pid> = popped(answer(&mut h, rx)).iter().map(|c| c.pid).collect();
        assert_eq!(got, BTreeSet::from([pids[3], pids[7]]), "other: {other}");
        assert_eq!(h.e.engine_stats().partitions, 11, "other: {other}");
        for s in h.e.shards.iter() {
            let sh = super::state::lock(s);
            assert!(sh.loads.is_empty() && sh.touched.is_empty());
        }
    }
}

/// A queue of 3,000 partitions with a message each, its group's load held
/// before the second chunk: what the probe then says goes through `room`.
fn held_load(tag: &str) -> (H, Sender<Option<u64>>, Receiver<()>) {
    let mut h = H::with(tag, unloading());
    for i in 0..3000 {
        h.push("q", &format!("p{i}"), &["m"]);
    }
    h.failover_with(unloading());
    let (room, says) = channel::<Option<u64>>();
    let (at, held) = channel::<()>();
    let says = Mutex::new((says, None));
    let calls = AtomicU64::new(0);
    h.e.set_mem_probe(Arc::new(move || {
        if calls.fetch_add(1, Ordering::AcqRel) == 0 {
            return Some(1 << 40);
        }
        let mut s = says.lock().unwrap();
        if s.1.is_none() {
            at.send(()).unwrap();
            s.1 = Some(s.0.recv().unwrap());
        }
        s.1.unwrap()
    }));
    (h, room, held)
}

/// A long poll that takes everything the load has queued so far, and
/// acknowledges it.
fn long_poll(h: &mut H) -> tokio::sync::oneshot::Receiver<Reply> {
    let mut c = h.pop_cmd("q", "g", "wl");
    c.wait = true;
    c.deadline_us = wall_us() + 20_000_000;
    c.auto_ack = true;
    c.max_parts = 0;
    c.budget = 100_000;
    h.now = wall_us();
    serve(h, Command::PopWildcard(c))
}

/// A reader served while its group loads leaves nothing behind: its parts go
/// after the idle window, the load still running, and the load then ends as
/// any other.
#[test]
fn parts_go_while_their_group_still_loads() {
    let (mut h, room, held) = held_load("load-idle");
    let rx = long_poll(&mut h);
    let got = popped(answer(&mut h, rx));
    held.recv().unwrap();
    assert!(!got.is_empty());
    h.checkpoint();
    assert_eq!(h.e.loading.load(Ordering::Acquire), 1, "still loading");
    if !aggressive_unload() {
        assert_eq!(h.e.engine_stats().parts, got.len());
    }
    h.e.unload_all(h.now + IDLE + 1);
    assert_eq!(h.e.engine_stats().parts, 0, "read, acknowledged and quiet");
    room.send(None).unwrap();
    h.e.wait_loads();
    let rest = consume(&mut h, "q", "g");
    assert_eq!(rest.len() + got.len(), 3000);
    assert_eq!(h.e.engine_stats().partitions, 3000);
}

/// A load stopped for memory leaves no part behind that a pop finished
/// meanwhile, and the next one that fits delivers the rest.
#[test]
fn a_stopped_load_leaves_no_finished_part() {
    let (mut h, room, held) = held_load("load-stop");
    let rx = long_poll(&mut h);
    let got = popped(answer(&mut h, rx));
    held.recv().unwrap();
    assert!(!got.is_empty());
    h.checkpoint();
    room.send(Some(1 << 20)).unwrap();
    h.e.wait_loads();
    assert_eq!(h.e.loads_refused.load(Ordering::Acquire), 1);
    let s = h.e.engine_stats();
    assert_eq!((s.parts, s.partitions, s.cold), (0, 0, 0), "{s:?}");
    assert_eq!(h.e.ready_count(T, "q", "g"), Some(0));
    // Refused again at once, by the count of a moment ago.
    let c = h.pop_cmd("q", "g", "w");
    match h.serve(Command::PopWildcard(c)) {
        Reply::Refused(r) => assert!(r.is_overloaded(), "{r:?}"),
        other => panic!("expected the overloaded refusal, got {other:?}"),
    }
    assert_eq!(h.e.loads_refused.load(Ordering::Acquire), 2);
    h.e.set_mem_probe(Arc::new(|| None));
    assert_eq!(consume(&mut h, "q", "g").len() + got.len(), 3000);
}

/// A pop that waits for one partition by name, through a load of its group
/// that stops for memory: the partition's next message still reaches it.
#[test]
fn a_pinned_pop_waits_through_a_stopped_load() {
    let mut h = H::with("load-pinned", unloading());
    for i in 0..3000 {
        h.push("q", &format!("p{i}"), &["m"]);
    }
    let pid = only_pid(h.pinned_with("q", "p0", "g", "w", |c| c.auto_ack = true));
    h.checkpoint();
    h.failover_with(unloading());
    let mut c = h.pop_cmd("q", "g", "w1");
    c.partition = Some("p0".to_string());
    c.wait = true;
    c.deadline_us = wall_us() + 20_000_000;
    h.now = wall_us();
    let mut pinned = serve(&h, Command::PopPinned(c));
    assert!(pinned.try_recv().is_err(), "nothing for it yet");
    let calls = AtomicU64::new(0);
    h.e.set_mem_probe(Arc::new(move || {
        let n = calls.fetch_add(1, Ordering::AcqRel);
        Some(if n == 0 { 1 << 40 } else { (1 << 20) + n })
    }));
    let c = h.pop_cmd("q", "g", "w2");
    let wild = serve(&h, Command::PopWildcard(c));
    match answer(&mut h, wild) {
        Reply::Refused(r) => assert!(r.is_overloaded(), "{r:?}"),
        other => panic!("expected the overloaded refusal, got {other:?}"),
    }
    assert!(pinned.try_recv().is_err(), "it still waits");
    h.now = wall_us();
    assert_eq!(h.push("q", "p0", &["late"]), pid);
    let got = popped(answer(&mut h, pinned));
    assert_eq!(only_pid(got), pid);
}

fn only_pid(got: Vec<PopClaim>) -> Pid {
    assert_eq!(got.len(), 1, "{got:?}");
    got[0].pid
}

/// A group whose queue another group holds needs room for its own entries
/// only: the engine has the partitions.
#[test]
fn a_second_group_needs_room_for_its_own_entries_only() {
    let mut h = H::with("load-second", unloading());
    for i in 0..3000 {
        h.push("q", &format!("p{i}"), &["m"]);
    }
    h.failover_with(unloading());
    assert_eq!(consume(&mut h, "q", "g").len(), 3000);
    // 3,000 partitions at 200 bytes do not fit over the reserve, at 40 they do.
    let room = h.e.load_reserve() + 3000 * 100;
    h.e.set_mem_probe(Arc::new(move || Some(room)));
    assert_eq!(consume(&mut h, "q", "g2").len(), 3000);
    assert_eq!(h.e.loads_refused.load(Ordering::Acquire), 0);
    let g = read(&h.e.reg).get(T, "q", "g2").expect("group");
    assert_eq!(super::state::lock(&g.st).load, Load::Full);
    let c = h.pop_cmd("q", "g2", "w");
    match h.outcome(Command::PopWildcard(c)) {
        Outcome::Pop(p) => assert!(p.claims.is_empty()),
        other => panic!("{other:?}"),
    }
}
