//! [`crate::rsm::retention_due`] (2026-12-23): the walks that skip the blocks
//! with nothing due find what the full walk finds, no later than they may.

use std::collections::BTreeSet;
use std::time::Duration;

use crate::rsm::dedup::TxnsRow;
use crate::rsm::effect::{Pid, QueueConfig};
use crate::rsm::maintenance::{self, Config};
use crate::rsm::retention_due::{Dues, Pace, BLOCK};
use crate::rsm::retention_scan::Proposal;
use crate::rsm::store::rows::PartitionRow;
use crate::rsm::store::{keys, HeedStore, Keyspace, Reads, Store, TypedReads, TypedWrites, Writes};

const S: i64 = 1_000_000;
const T0: i64 = 1_000 * 86_400 * S;

struct Dir(std::path::PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct World {
    _dir: Dir,
    store: HeedStore,
    cfg: Config,
    dues: Dues,
    pace: Pace,
}

fn queue(f: impl FnOnce(&mut QueueConfig)) -> QueueConfig {
    let mut q = QueueConfig {
        dedup_window_seconds: 60,
        retention_enabled: false,
        retention_seconds: 0,
        completed_retention_seconds: 0,
        max_wait_time_seconds: 0,
        ..super::apply::queue_config(T0)
    };
    f(&mut q);
    q
}

impl World {
    fn new(tag: &str) -> World {
        let d = std::env::temp_dir().join(format!("queen-ret-due-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let store = HeedStore::open(&d.join("store"), &super::apply::store_opts()).unwrap();
        World {
            _dir: Dir(d),
            store,
            cfg: Config {
                txn_window_min_s: 0,
                partition_cleanup_s: 7_200,
                ..Config::default()
            },
            dues: Dues::default(),
            pace: Pace::new(Duration::from_secs(5), 50_000),
        }
    }

    fn write(&self, f: impl FnOnce(&mut <HeedStore as Store>::Write<'_>)) {
        let mut w = self.store.write().unwrap();
        f(&mut w);
        w.commit().unwrap();
    }

    fn put_queue(&self, name: &str, q: &QueueConfig) {
        self.write(|w| {
            w.put_queue("t", name, q).unwrap();
        });
    }

    fn create(&self, pid: Pid, queue: &str, now: i64) {
        self.write(|w| {
            let row = PartitionRow::new([7; 16], "t", queue, &format!("p{pid}"), now);
            w.create_partition(pid, &row).unwrap();
        });
    }

    /// One message, as apply writes it.
    fn push(&self, pid: Pid, now: i64) {
        self.write(|w| {
            let mut p = w.partition(pid).unwrap().unwrap();
            let base = (p.last_offset + 1) as u64;
            let row = TxnsRow {
                end: base,
                created_at_us: now,
                hashes: vec![9; 16],
            };
            w.put_raw(Keyspace::Txns, &keys::txns(pid, base), &row.encode())
                .unwrap();
            p.last_offset = base as i64;
            p.last_write_at_us = now;
            p.last_created_at_us = now;
            p.oldest_live_at_us.get_or_insert(now);
            w.put_partition(pid, &p).unwrap();
        });
    }

    /// One proposal, as the planner and apply carry it out.
    fn carry_out(&self, p: &Proposal) {
        self.write(|w| match *p {
            Proposal::Delete { pid } => {
                let row = w.partition(pid).unwrap().unwrap();
                w.del_partition(pid, &row).unwrap();
            }
            Proposal::Watermark {
                pid,
                log_start,
                txns_start,
                ..
            } => {
                let mut row = w.partition(pid).unwrap().unwrap();
                let mut gone = Vec::new();
                let mut oldest = None;
                w.scan_raw(
                    Keyspace::Txns,
                    &keys::txns_prefix(pid),
                    &keys::txns_prefix(pid),
                    usize::MAX,
                    &mut |k, v| {
                        let base = keys::txns_base_of(k).unwrap();
                        if base < txns_start {
                            gone.push(k.to_vec());
                        }
                        if base >= log_start && oldest.is_none() {
                            oldest = Some(TxnsRow::decode(v).unwrap().created_at_us);
                        }
                        true
                    },
                )
                .unwrap();
                for k in gone {
                    w.del_raw(Keyspace::Txns, &k).unwrap();
                }
                row.log_start = log_start;
                row.txns_start = txns_start;
                row.rows_start = txns_start;
                row.oldest_live_at_us = oldest;
                w.put_partition(pid, &row).unwrap();
            }
        });
    }

    /// One whole round: what it proposed, and how many partition rows its
    /// second walk read.
    fn round(&mut self, now: i64) -> (Vec<Proposal>, usize) {
        let (cfg, pace, dues) = (&self.cfg, self.pace, &mut self.dues);
        dues.arrived(self.store.take_arrivals());
        self.store.read(|r| dues.refresh_queues(r, cfg)).unwrap();
        let mut found = Vec::new();
        let mut visited = 0;
        for rows in [false, true] {
            loop {
                // A slice that is no divisor of a block: steps end inside one.
                let step = self
                    .store
                    .read(|r| {
                        if rows {
                            dues.step_rows(r, now, cfg, pace, 700)
                        } else {
                            dues.step_txns(r, now, cfg, pace, 700)
                        }
                    })
                    .unwrap();
                found.extend(step.proposals);
                visited += if rows { step.visited } else { 0 };
                if step.done {
                    break;
                }
            }
        }
        (found, visited)
    }

    /// What the full walk of every partition proposes.
    fn full(&self, now: i64) -> Vec<Proposal> {
        let mut cursor = 0;
        let mut out = Vec::new();
        loop {
            let s = self
                .store
                .read(|r| maintenance::scan_slice(r, now, &self.cfg, &mut cursor, 1_000))
                .unwrap();
            out.extend(s.proposals);
            if s.wrapped {
                return out;
            }
        }
    }
}

fn pids(p: &[Proposal]) -> BTreeSet<Pid> {
    p.iter().map(Proposal::pid).collect()
}

/// Random partitions, pushes, settings and arrivals over simulated hours: in
/// every round the walks propose for exactly the partitions the full walk
/// proposes for (this store is small enough that nothing may be late).
#[test]
fn a_round_finds_what_the_full_walk_finds() {
    for seed in 0..12u64 {
        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut w = World::new(&format!("random-{seed}"));
        let shapes: [fn(&mut QueueConfig); 5] = [
            |_| {},
            |q| {
                q.retention_enabled = true;
                q.retention_seconds = 600;
            },
            |q| q.max_wait_time_seconds = 45,
            |q| {
                q.retention_enabled = true;
                q.completed_retention_seconds = 300;
            },
            |q| q.dedup_window_seconds = 1_800,
        ];
        for (i, f) in shapes.iter().enumerate() {
            w.put_queue(&format!("q{i}"), &queue(f));
        }
        let mut now = T0;
        let mut live: Vec<Pid> = Vec::new();
        // Ids with holes, over several blocks.
        let mut pid = 1;
        let mut found = 0;
        for _ in 0..120 {
            // Rounds are at least the interval (5 s) apart.
            now += (5 + next(40) as i64) * S * if next(10) == 0 { 60 } else { 1 };
            for _ in 0..next(12) {
                pid += 1 + next(700);
                w.create(pid, &format!("q{}", next(5)), now);
                live.push(pid);
            }
            for _ in 0..next(15).min(live.len() as u64) {
                let p = live[next(live.len() as u64) as usize];
                w.push(p, now);
            }
            if next(15) == 0 {
                // A setting that makes old messages due at once.
                let i = next(5);
                let s = 30 + next(300) as i32;
                w.put_queue(
                    &format!("q{i}"),
                    &queue(|q| {
                        shapes[i as usize](q);
                        q.max_wait_time_seconds = s;
                    }),
                );
            }
            if next(15) == 0 && !live.is_empty() {
                // A move brings a partition in below the frontier, with a
                // message from long ago.
                let p = 1_000_000 - next(900_000);
                if !live.contains(&p) && p < pid {
                    let old = now - 7_000 * S;
                    w.create(p, "q1", old);
                    w.push(p, old);
                    w.write(|t| t.note_arrival(p));
                    live.push(p);
                }
            }
            let want = pids(&w.full(now));
            let (got, _) = w.round(now);
            assert_eq!(pids(&got), want, "seed {seed}, now {}", (now - T0) / S);
            found += got.len();
            let mut once = BTreeSet::new();
            for p in &got {
                if once.insert(p.pid()) {
                    w.carry_out(p);
                    if let Proposal::Delete { pid } = p {
                        live.retain(|l| l != pid);
                    }
                }
            }
        }
        assert!(found > 50, "seed {seed} exercised only {found} proposals");
    }
}

/// The point of it: idle partitions are not read again.
#[test]
fn a_round_over_idle_partitions_reads_none_of_them() {
    let mut w = World::new("idle");
    w.put_queue("q", &queue(|_| {}));
    let n = 3 * BLOCK + 100;
    w.write(|t| {
        for pid in 1..=n {
            let row = PartitionRow::new([7; 16], "t", "q", &format!("p{pid}"), T0);
            t.create_partition(pid, &row).unwrap();
        }
    });
    assert_eq!(w.round(T0).1 as u64, n, "the first round reads them all");
    assert_eq!(w.round(T0 + 5 * S).1, 0, "and the next one none");
    // Nor does a message in one of them bring the walk back.
    w.push(BLOCK + 7, T0 + 6 * S);
    for s in 2..30 {
        assert_eq!(w.round(T0 + s * 5 * S).1, 0, "round {s}");
    }
    // Past the cleanup age they are all due again.
    assert_eq!(pids(&w.round(T0 + 7_300 * S).0).len() as u64, n - 1);
}

/// Work that is held does not bring the full walk back: past the size the
/// interval covers, a held block waits for a part of its limit.
#[test]
fn a_held_block_of_a_big_store_waits_for_a_part_of_its_limit() {
    let mut w = World::new("held");
    // One partition a second: 200 of them are a big store.
    w.pace = Pace::new(Duration::from_secs(5), 1);
    w.put_queue(
        "q",
        &queue(|q| {
            q.retention_enabled = true;
            q.completed_retention_seconds = 1_600;
        }),
    );
    for pid in 1..=200 {
        w.create(pid, "q", T0);
        w.push(pid, T0);
    }
    // Nobody consumes them: past the limit, and nothing to do.
    let mut at = Vec::new();
    for s in (0..3_000).step_by(5) {
        let (found, visited) = w.round(T0 + s * S);
        assert!(found.iter().all(|p| !matches!(p, Proposal::Delete { .. })));
        if s > 1_600 && visited >= 200 {
            at.push(s);
        }
    }
    assert!(at.len() >= 10, "looked at again only at {at:?}");
    assert!(
        at.windows(2)
            .all(|w| w[1] - w[0] >= 60 && w[1] - w[0] <= 105),
        "a sixteenth of 1,600 s apart: {at:?}"
    );
}
