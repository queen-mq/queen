//! The READ side of the queue logs, against the real log writer, a real applier
//! and a real store.
//!
//! A pop reads its payloads from the queue log, and under `DEDUP_INDEX=segment`
//! the dedup authority reads each append's hashes from it. What a read gives
//! back must be exactly what the entry carried. Four properties:
//!
//! - **read-match** — [`pop_and_dedup_reads_give_back_what_the_entries_carried`]:
//!   over a workload with duplicate hashes, across a rolled file, the pop's
//!   record, the committed dedup frames and the O(claimed) claim walk equal the
//!   effects, frame for frame and byte for byte.
//! - **reopen** — [`a_reopened_log_serves_the_same_reads`]: write, close
//!   everything, reopen the directory: the logs are rebuilt before any write and
//!   the reads still match.
//! - **in flight** — [`an_append_reads_back_before_any_store_commit`].
//! - **O(claimed)** — [`the_claim_walk_is_bounded_and_committed`]: a lagging
//!   cursor's claim walk reads only the ≤ budget frames it consumes (not the
//!   whole window), and never a record past the committed tail (the exactly-once
//!   invariant).

use std::collections::HashMap;

use super::apply::{
    group_meta, hashes as gen_hashes, open_at, queue_config, uuid, Build, LogWriter, Node, BASE_US,
    TENANT,
};
use crate::rsm::apply::{Applier, Committed};
use crate::rsm::effect::Effect;
use crate::rsm::planner::bucket_of;
use crate::rsm::qlog::set::{QLogReader, QLogSet};
use crate::rsm::store::{HeedStore, Store, TypedReads};

/// Two queues under one tenant, so more than one log is open.
const Q1: &str = "orders";
const Q2: &str = "events";

/// A single-hash seed reused across several appends so the SAME 16-byte hash
/// value recurs at different offsets (the "incl. duplicates" the dedup read must
/// carry faithfully).
const DUP_SEED: u64 = 0xD00D;

/// What one appended message must read back as: exactly what the effect carried.
struct Expected {
    queue: &'static str,
    pid: u64,
    base_offset: u64,
    count: u32,
    created_at_us: i64,
    hashes: Vec<u8>,
    blob: Vec<u8>,
    /// The index of the entry the append was in: the record's `seq`.
    seq: u64,
}

/// A deterministic append workload across two queues and four partitions, big
/// enough to roll an 8 KiB file (so the reads span sealed + active), with some
/// duplicate hash values. Index 1 creates the queues, a group each and the four
/// partitions; indices 2.. append.
fn build_workload() -> (Vec<Committed>, Vec<Expected>) {
    // (queue, pid, partition name). Q1 → pids 1,2 ; Q2 → pids 3,4.
    let parts: [(&'static str, u64, &str); 4] =
        [(Q1, 1, "p0"), (Q1, 2, "p1"), (Q2, 3, "p0"), (Q2, 4, "p1")];
    let name_of = |pid: u64| -> &'static str {
        parts
            .iter()
            .find(|(_, p, _)| *p == pid)
            .map(|(_, _, n)| *n)
            .expect("known pid")
    };

    let mut entries: Vec<Committed> = Vec::new();
    let mut expected: Vec<Expected> = Vec::new();
    let mut ids = 0u64;

    // --- setup entry (index 1, pid_base 1) --------------------------------
    let now = BASE_US + 1_000;
    let mut setup = vec![
        Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: Q1.into(),
            cfg: queue_config(now),
        },
        Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: Q2.into(),
            cfg: queue_config(now),
        },
        Effect::GroupUpsert {
            tenant: TENANT.into(),
            queue: Q1.into(),
            group: "g1".into(),
            meta: group_meta(1, now),
        },
        Effect::GroupUpsert {
            tenant: TENANT.into(),
            queue: Q2.into(),
            group: "g1".into(),
            meta: group_meta(2, now),
        },
    ];
    for (q, pid, part) in parts {
        setup.push(Effect::PartitionCreate {
            pid,
            uuid: uuid(pid),
            tenant: TENANT.into(),
            queue: q.into(),
            partition: part.into(),
            created_at_us: now,
        });
    }
    let b = Build::new(now, 1, ids).cmd(setup);
    ids += 1;
    entries.push(b.at(1, 1));

    // --- append entries (indices 2..) -------------------------------------
    let mut last_off: HashMap<u64, i64> = parts.iter().map(|(_, pid, _)| (*pid, -1i64)).collect();
    let n_appends = 80u64;
    for i in 0..n_appends {
        let idx = 2 + i;
        let now = BASE_US + idx as i64 * 1_000;
        let mut b = Build::new(now, 5, ids);

        // Usually one append; every 7th carries two (two partitions, one entry),
        // every 11th carries two GAPLESS appends to one partition.
        let targets: Vec<(&'static str, u64)> = if i % 7 == 6 {
            vec![(Q1, 1), (Q2, 3)]
        } else if i % 11 == 10 {
            vec![(Q1, 2), (Q1, 2)]
        } else {
            let (q, pid, _) = parts[(i % 4) as usize];
            vec![(q, pid)]
        };

        let mut effects: Vec<Effect> = Vec::new();
        for (k, &(q, pid)) in targets.iter().enumerate() {
            let count = 1 + ((i + k as u64) % 4) as u32;
            let base = (last_off[&pid] + 1) as u64;
            *last_off.get_mut(&pid).expect("pid tracked") += count as i64;
            // Every 5th append reuses DUP_SEED with count 1, so `hash_at(DUP_SEED,
            // 0)` recurs across frames and partitions — the duplicate case.
            let h = if i % 5 == 4 && count >= 1 {
                gen_hashes(DUP_SEED, count)
            } else {
                gen_hashes(i * 131 + k as u64 * 17 + 1, count)
            };
            let blob = vec![((i + k as u64) & 0xFF) as u8; 200 + 16 * count as usize];
            effects.push(Effect::Append {
                pid,
                bucket: bucket_of(TENANT, q, name_of(pid)),
                base_offset: base,
                count,
                created_at_us: now,
                hashes: h.clone(),
                blob: blob.clone(),
            });
            expected.push(Expected {
                queue: q,
                pid,
                base_offset: base,
                count,
                created_at_us: now,
                hashes: h,
                blob,
                seq: idx,
            });
        }
        b = b.cmd(effects);
        ids += 1;
        entries.push(b.at(idx, 1));
    }

    (entries, expected)
}

/// Write one entry to the queue logs, then apply it.
fn write_and_apply(w: &mut LogWriter, a: &mut Applier<'_, HeedStore>, c: &Committed) {
    let c = w.write(c);
    a.apply(&c).expect("apply");
}

/// Fix the node at one queue-log lane before anything opens it, whatever
/// `QUEEN_QLOG_LANES` says: the workloads are sized to roll a file of ONE log.
fn one_lane(node: &Node) {
    let root = node.path().join("qlog");
    std::fs::create_dir_all(&root).expect("qlog dir");
    std::fs::write(root.join(crate::rsm::qlog::set::LANES_FILE), b"1\n").expect("LANES");
}

/// The committed read context of a partition, read from the store: its queue
/// and one past its last committed offset.
struct PartCtx {
    committed_end: u64,
    queue_id: u64,
}

fn part_ctx(store: &HeedStore, pid: u64) -> PartCtx {
    store
        .read(|r| {
            let p = r.partition(pid)?.expect("partition row");
            Ok(PartCtx {
                committed_end: (p.last_offset + 1).max(0) as u64,
                queue_id: QLogSet::queue_id_of(&p.tenant, &p.queue),
            })
        })
        .expect("read part ctx")
}

/// How many files hold the records of queue `queue_id`.
fn file_count(w: &LogWriter, queue_id: u64) -> usize {
    let log = w.set().log(queue_id).expect("the queue's log is open");
    let n = log.read().expect("qlog lock").file_count();
    n
}

/// One frame as the reads give it: `(base, end, created_at, hashes)`.
type Frame = (u64, u64, i64, Vec<u8>);

/// The frames of `pid` as its entries carried them, `end` exclusive.
fn carried(expected: &[Expected], pid: u64) -> Vec<Frame> {
    expected
        .iter()
        .filter(|e| e.pid == pid)
        .map(|e| {
            let end = e.base_offset + e.count as u64;
            (e.base_offset, end, e.created_at_us, e.hashes.clone())
        })
        .collect()
}

/// The committed dedup frames of `pid`, `end` exclusive.
fn committed(ql: &QLogReader, ctx: &PartCtx, pid: u64) -> Vec<Frame> {
    ql.committed_frames(ctx.queue_id, pid, 0, ctx.committed_end, true)
        .expect("committed frames")
        .into_iter()
        .map(|f| (f.base_offset, f.end, f.created_at_us, f.hashes))
        .collect()
}

/// The claim walk of `pid` from `from`, never stopped by the caller, with
/// `end` made exclusive.
fn claimed(ql: &QLogReader, ctx: &PartCtx, pid: u64, from: u64) -> Vec<Frame> {
    let mut out = Vec::new();
    ql.claim_frames(
        ctx.queue_id,
        pid,
        from,
        ctx.committed_end,
        true,
        &mut |base, end_incl, created, hashes| {
            out.push((base, end_incl + 1, created, hashes.unwrap_or_default()));
            true
        },
    )
    .expect("claim walk");
    out
}

/// Every read of every append gives back what its entry carried.
fn assert_reads(store: &HeedStore, ql: &QLogReader, expected: &[Expected]) {
    // 1. The pop's record, byte for byte.
    for e in expected {
        let at = format!("pid {} base {}", e.pid, e.base_offset);
        let ctx = part_ctx(store, e.pid);
        assert_eq!(ctx.queue_id, QLogSet::queue_id_of(TENANT, e.queue), "{at}");
        let rec = ql
            .read_owned(ctx.queue_id, e.pid, e.base_offset)
            .expect("read")
            .unwrap_or_else(|| panic!("no record ({at})"));
        assert_eq!(
            (rec.pid, rec.base_offset, rec.count, rec.created_at_us),
            (e.pid, e.base_offset, e.count, e.created_at_us),
            "{at}"
        );
        assert_eq!(rec.payload, e.blob, "payload ({at})");
        assert_eq!(rec.hashes, e.hashes, "hashes ({at})");
        assert_eq!(rec.seq, e.seq, "seq is the entry index ({at})");
        assert_eq!(rec.txn, None, "{at}");
    }
    let mut pids: Vec<u64> = expected.iter().map(|e| e.pid).collect();
    pids.sort_unstable();
    pids.dedup();
    for pid in pids {
        let ctx = part_ctx(store, pid);
        let all = carried(expected, pid);
        assert_eq!(all.last().map(|f| f.1), Some(ctx.committed_end));
        // 2. The whole committed window, frame for frame.
        assert_eq!(committed(ql, &ctx, pid), all, "dedup frames of pid {pid}");
        // 3. The claim walk of a lagging cursor: from the frame that holds it.
        for from in [0u64, 1, ctx.committed_end / 2] {
            let want: Vec<Frame> = all.iter().filter(|f| f.1 > from).cloned().collect();
            assert_eq!(
                claimed(ql, &ctx, pid, from),
                want,
                "claim walk of pid {pid} from {from}"
            );
        }
    }
}

#[test]
fn pop_and_dedup_reads_give_back_what_the_entries_carried() {
    let (entries, expected) = build_workload();
    let node = Node::new("qlog-read-match");
    one_lane(&node);
    let mut w = LogWriter::open(node.path());
    let (mut a, _) = open_at(&node);
    for (i, c) in entries.iter().enumerate() {
        write_and_apply(&mut w, &mut a, c);
        if i % 10 == 4 {
            a.commit().expect("commit");
        }
    }
    a.durable_point().expect("durable point");
    // A roll actually happened (the reads cross sealed + active files), or the
    // test is vacuous.
    assert!(
        [Q1, Q2]
            .iter()
            .any(|q| file_count(&w, QLogSet::queue_id_of(TENANT, q)) > 1),
        "no log rolled a file; the reads never left the active index"
    );
    assert_reads(node.store(), &w.set().reader(), &expected);
}

#[test]
fn a_reopened_log_serves_the_same_reads() {
    let (entries, expected) = build_workload();
    let dir = super::apply::tmp_dir("qlog-read-reopen");

    // First life: write and apply everything, a durable point, then close.
    {
        let mut node = Node::at(dir.clone());
        node.keep();
        one_lane(&node);
        {
            let mut w = LogWriter::open(node.path());
            let (mut a, _) = open_at(&node);
            for c in &entries {
                write_and_apply(&mut w, &mut a, c);
            }
            a.durable_point().expect("durable point");
        }
        node.close();
    }

    // Second life: the same directory. Opening the logs cuts a torn tail and
    // rebuilds the active index, before anything is written.
    let node = Node::at(dir);
    let w = LogWriter::open(node.path());
    assert_reads(node.store(), &w.set().reader(), &expected);
}

#[test]
fn an_append_reads_back_before_any_store_commit() {
    // THE difffuzz bug (`$.messages.length`): a pop is rendered right after
    // apply, BEFORE the store commit, and it can claim (through the planner's
    // overlay) an offset an in-flight push appended in the SAME not-yet-committed
    // commit window. A log written only at the store commit read `None` there and
    // dropped one message (5 vs 4). So: write and apply appends, take NO commit
    // and no durable point, and every one must read back.
    let (entries, expected) = build_workload();
    let node = Node::new("qlog-read-inflight");
    let mut w = LogWriter::open(node.path());
    let (mut a, _) = open_at(&node);
    let ql = w.set().reader();
    for c in entries.iter().take(12) {
        write_and_apply(&mut w, &mut a, c);
    }
    let mut seen = 0;
    for e in expected.iter().filter(|e| e.seq <= 12) {
        let rec = ql
            .read_owned(QLogSet::queue_id_of(TENANT, e.queue), e.pid, e.base_offset)
            .expect("read")
            .expect("an applied-but-uncommitted append is in its queue's log");
        assert_eq!((rec.count, rec.seq), (e.count, e.seq));
        assert_eq!(rec.payload, e.blob, "payload (base {})", e.base_offset);
        assert_eq!(rec.hashes, e.hashes, "hashes (base {})", e.base_offset);
        seen += 1;
    }
    assert!(seen >= 11, "{seen} appends were read");
}

#[test]
fn the_claim_walk_is_bounded_and_committed() {
    // One partition, many single-message appends, so the window is wide and each
    // frame is one offset — easy to count.
    let mut entries: Vec<Committed> = Vec::new();
    let now0 = BASE_US + 1_000;
    let setup = vec![
        Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: Q1.into(),
            cfg: queue_config(now0),
        },
        Effect::GroupUpsert {
            tenant: TENANT.into(),
            queue: Q1.into(),
            group: "g1".into(),
            meta: group_meta(1, now0),
        },
        Effect::PartitionCreate {
            pid: 1,
            uuid: uuid(1),
            tenant: TENANT.into(),
            queue: Q1.into(),
            partition: "p0".into(),
            created_at_us: now0,
        },
    ];
    entries.push(Build::new(now0, 1, 0).cmd(setup).at(1, 1));

    let bucket = bucket_of(TENANT, Q1, "p0");
    let n = 50u64; // frames (offsets) in the partition
    for i in 0..n {
        let idx = 2 + i;
        let now = BASE_US + idx as i64 * 1_000;
        let h = gen_hashes(i + 1, 1);
        let blob = vec![(i & 0xFF) as u8; 220];
        let eff = Effect::Append {
            pid: 1,
            bucket,
            base_offset: i,
            count: 1,
            created_at_us: now,
            hashes: h,
            blob,
        };
        // Only pid 1 was created (pid_base 1 → next_pid 2), so the append entries
        // assign no pid and carry pid_base 2.
        entries.push(Build::new(now, 2, i + 1).cmd(vec![eff]).at(idx, 1));
    }

    let node = Node::new("qlog-claim-bounded");
    one_lane(&node);
    let mut w = LogWriter::open(node.path());
    let (mut a, _) = open_at(&node);
    for c in &entries {
        write_and_apply(&mut w, &mut a, c);
    }
    a.durable_point().expect("durable point");
    let ql = w.set().reader();
    let ctx = part_ctx(node.store(), 1);
    assert_eq!(ctx.committed_end, n, "all {n} offsets committed");
    assert!(
        file_count(&w, ctx.queue_id) > 1,
        "the window rolled at least one sealed file"
    );

    // (a) O(claimed): from a LAGGING cursor near the head, cap the walk at a
    //     small budget and assert it reads only that many frames — not the whole
    //     window. Each cb call is one frame read (and, want_hashes, one pread).
    let budget = 5usize;
    let lag_from = 3u64;
    let mut read = 0usize;
    ql.claim_frames(
        ctx.queue_id,
        1,
        lag_from,
        ctx.committed_end,
        true,
        &mut |_b, _e, _c, h| {
            assert!(h.is_some(), "want_hashes was set");
            read += 1;
            read < budget // stop once the budget is met (false ends the walk)
        },
    )
    .expect("qlog claim walk");
    assert_eq!(
        read, budget,
        "the claim walk read {read} frames for a budget of {budget}; it is not O(claimed)"
    );
    // The whole committed window is far larger, so the bound above is real.
    let whole = ql
        .committed_frames(ctx.queue_id, 1, 0, ctx.committed_end, false)
        .expect("committed frames");
    assert_eq!(
        whole.len() as u64,
        n,
        "the committed window holds all {n} frames"
    );
    assert!(
        whole.len() > budget * 4,
        "the window is not meaningfully larger than the budget"
    );

    // (b) The committed bound (exactly-once): pretend the tail is UNCOMMITTED by
    //     passing a committed_end below the true tail. The walk must stop there
    //     and NEVER return a record whose end reaches past it — the overlay
    //     covers those. A full walk (cb always true) visits exactly the frames
    //     below the bound.
    let bound = 20u64;
    let mut seen: Vec<u64> = Vec::new();
    ql.claim_frames(
        ctx.queue_id,
        1,
        0,
        bound,
        false,
        &mut |_base, end_incl, _c, _h| {
            seen.push(end_incl + 1); // exclusive end
            true
        },
    )
    .expect("qlog claim walk (bounded)");
    assert_eq!(
        seen.len() as u64,
        bound,
        "the walk read {} frames up to the bound {bound}",
        seen.len()
    );
    assert!(
        seen.iter().all(|&end_excl| end_excl <= bound),
        "the walk returned a record past the committed bound {bound}: {seen:?}"
    );

    // The same bound holds for the whole-window read.
    let bounded = ql
        .committed_frames(ctx.queue_id, 1, 0, bound, true)
        .expect("committed frames bounded");
    assert_eq!(
        bounded.len() as u64,
        bound,
        "committed_frames respected the bound"
    );
    assert!(
        bounded.iter().all(|f| f.end <= bound),
        "committed_frames returned a record past the bound"
    );
}
