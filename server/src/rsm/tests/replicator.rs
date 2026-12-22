//! WP-1.6a — the consensus seam (§12.1), its `LocalReplicator` (§12.2) and a
//! `FakeReplicator` for the branches a single real node never produces.
//!
//! What this file proves:
//!
//! - **the replicator drives the real apply thread**
//!   ([`propose_applies_through_the_real_apply_thread`]): the state the
//!   proposals build is byte-equal to WP-1.4's own `run_workload` of the same
//!   entries; a clean reopen reproduces it ([`a_clean_reopen_reproduces_the_state`]).
//! - **the log leads the durable store** ([`the_log_leads_the_durable_store`]):
//!   entries are acknowledged (applied) while the store commit that holds them
//!   is not yet durable — the WAL property the whole design rests on, and the
//!   precondition the crash test then falsifies.
//! - **the fake's branches** ([`fake_commits`], [`fake_fails_and_not_leader`],
//!   [`fake_times_out_and_keeps_the_entry_in_flight`], [`fake_role_gates_propose`]):
//!   the §7.1 error semantics WP-1.6b's batcher is written against.
//!
//! The kill -9 half — a torn tail and acknowledged entries surviving a crash —
//! is [`super::replicator_crash`]; the queue logs themselves are `qlog`'s own
//! tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::rsm::apply::{self, state_digest, SystemClock};
use crate::rsm::entry::encode_entry;
use crate::rsm::qlog::set::QLogSet;
use crate::rsm::qlog::{Fsync, QLogOptions};
use crate::rsm::replicator::fake::{FakeReplicator, Step};
use crate::rsm::replicator::local::{LocalReplicator, NoWaker, OpenConfig, LOG_TERM};
use crate::rsm::replicator::{AppliedAt, ProposeError, Replicator, Role};
use crate::rsm::store::{HeedStore, Store, TypedReads};

use super::apply::{cfg, run_workload, settle, store_opts, Node, Workload};

static SEQ: AtomicU64 = AtomicU64::new(0);

const SEED: u64 = 0x1_6A00_0000_0001;

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-repl-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

// ---------------------------------------------------------------------------
// The replicator over the real apply thread
// ---------------------------------------------------------------------------

/// Queue-log files of 8 KiB, so the runs roll them, over a REAL `Data` barrier:
/// the syncer's fsync takes time and the writer forms the next group during it
/// (PERF-G).
fn qopts() -> QLogOptions {
    QLogOptions::testing_durable(8 << 10, Fsync::Data)
}

fn open_repl(dir: &Path, store: Arc<HeedStore>) -> LocalReplicator<HeedStore> {
    try_open_repl(dir, store).expect("open replicator")
}

fn try_open_repl(dir: &Path, store: Arc<HeedStore>) -> std::io::Result<LocalReplicator<HeedStore>> {
    LocalReplicator::open(
        store,
        OpenConfig {
            node_id: 1,
            data_dir: dir.to_path_buf(),
            qopts: qopts(),
            apply_cfg: cfg(),
            apply_channel_capacity: 64,
            replay_deadline: Duration::from_secs(30),
        },
        Arc::new(NoWaker),
        Arc::new(SystemClock),
    )
}

fn entry_bytes(n: u64) -> Vec<Bytes> {
    let mut w = Workload::new(SEED);
    (0..n)
        .map(|_| Bytes::from(encode_entry(&w.next().entry).expect("encode")))
        .collect()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

/// Read the replicated digest of a store, then close it so the path can be
/// reopened (heed refuses a second open in one process).
fn digest_and_close(store: Arc<HeedStore>) -> apply::StateDigest {
    let store = Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("the store is still shared after shutdown"));
    let d = store
        .read(|r| Ok(state_digest(r).expect("digest")))
        .expect("read");
    store.close();
    d
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn propose_applies_through_the_real_apply_thread() {
    const N: u64 = 80;
    // The reference: WP-1.4's own applier over the same entries.
    let want = {
        let node = Node::new("repl-ref");
        run_workload(&node, SEED, N, 97)
    };

    let dir = scratch("repl-apply");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let repl = open_repl(&dir, store);

    let entries = entry_bytes(N);
    for (i, e) in entries.into_iter().enumerate() {
        let at = repl.propose(e, deadline()).await.expect("propose");
        assert_eq!(at.index, i as u64 + 1, "indices are assigned in order");
        assert_eq!(at.term, 1);
    }
    assert_eq!(repl.applied_index(), N);
    assert_eq!(repl.metrics().proposals, N);
    // read_barrier on a single node is the applied index, no round trip.
    assert_eq!(repl.read_barrier(deadline()).await.expect("barrier"), N);

    let (_stats, store) = repl.shutdown().expect("shutdown");
    let got = digest_and_close(store);
    assert_eq!(
        got.whole,
        want.whole,
        "the proposed state differs from run_workload, first at {:?}",
        got.first_difference(&want),
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// One valid entry that creates a partition and appends `blob` to it, framed for
/// the replicator (A3b payload-once proof). Bypasses the batcher — it is raw
/// bytes the writer accepts — so `blob` is exactly what reaches the qlog.
fn magic_push_entry(blob: &[u8]) -> Bytes {
    use crate::rsm::effect::Effect;
    use crate::rsm::entry::{Entry, Outcome};
    let now = 1_000_000i64;
    // A fresh store's counters are 1-based (pid_base = kv_version_base = 1); this
    // entry assigns pid 1 to the partition and no KV version.
    let mut e = Entry::new(now, 1, 1);
    // Create the partition (pid = pid_base + 0 = 1).
    e.add_command(
        super::samples::uuid(1),
        Outcome::Empty,
        vec![Effect::PartitionCreate {
            pid: 1,
            uuid: super::samples::uuid(2),
            tenant: "t".into(),
            queue: "q".into(),
            partition: "p".into(),
            created_at_us: now,
        }],
    )
    .unwrap();
    // Append the distinctive payload (count 1, one 16-byte hash).
    e.add_command(
        super::samples::uuid(3),
        Outcome::Empty,
        vec![Effect::Append {
            pid: 1,
            bucket: 0,
            base_offset: 0,
            count: 1,
            created_at_us: now,
            hashes: super::samples::uuid(9).to_vec(),
            blob: blob.to_vec(),
        }],
    )
    .unwrap();
    Bytes::from(encode_entry(&e).unwrap())
}

/// How many times `needle` occurs as a byte run in the files under `dir`.
fn times_on_disk(dir: &Path, needle: &[u8]) -> usize {
    let mut n = 0;
    for entry in std::fs::read_dir(dir).expect("read_dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            n += times_on_disk(&path, needle);
        } else {
            let bytes = std::fs::read(&path).expect("read file");
            n += bytes.windows(needle.len()).filter(|w| *w == needle).count();
        }
    }
    n
}

/// A payload is written ONCE: in its queue's log, not in the entry record
/// beside it, nor in the store (`ALICE_PGLESS_NEWARCH.md` §5). Proven at the
/// BYTE level, over the whole data directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_payload_is_on_disk_exactly_once_in_its_queues_log() {
    // 4 KiB of a pseudo-random run that cannot occur by chance in the entry
    // metadata — and is incompressible, so the log's zstd codec stores it raw
    // and the byte search below still finds it.
    let mut x: u64 = 0xDEAD_BEEF_CAFE_BABE;
    let magic: Vec<u8> = (0..4096)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect();
    let dir = scratch("repl-payload-once");
    {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let repl = open_repl(&dir, store);
        repl.propose(magic_push_entry(&magic), deadline())
            .await
            .expect("propose");
        assert_eq!(repl.applied_index(), 1);
        let (_stats, store) = repl.shutdown().expect("shutdown");
        Arc::try_unwrap(store)
            .unwrap_or_else(|_| panic!("store still shared"))
            .close();
    }
    assert_eq!(times_on_disk(&dir.join("qlog"), &magic), 1, "in qlog/");
    assert_eq!(times_on_disk(&dir, &magic), 1, "and nowhere else");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The replicated digest is REPLAY-STABLE (`ALICE_PGLESS_NEWARCH.md` §5): the
/// crash-recovery replay of the payload-free entries reproduces the live digest
/// BYTE-FOR-BYTE, including `RetainedBytes`. This is the I2 fix: the entry apply
/// gets carries the payload's record LENGTH (not the payload), so it computes
/// `RetainedBytes` from the same value live and replayed. Before the fix this
/// test FAILS at "counters": live computed `RetainedBytes` from the real
/// payload, replay from an empty blob. The replay reads the entry records of the
/// queue logs, exactly as `LocalReplicator::open` recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_replicated_digest_is_replay_stable() {
    const N: u64 = 60;
    let dir = scratch("repl-replay-stable-live");

    // 1. LIVE: run the workload through the real writer + apply, take a durable
    //    point (shutdown), and read the replicated digest.
    let live = {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let repl = open_repl(&dir, store);
        for e in entry_bytes(N) {
            repl.propose(e, deadline()).await.expect("propose");
        }
        let (_stats, store) = repl.shutdown().expect("shutdown");
        digest_and_close(store)
    };

    // 2. REPLAY: read the PAYLOAD-FREE entry records the live run wrote into the
    //    queue logs the way `LocalReplicator::open` does (`reopen_all`, then
    //    `scan_entries` from the store's durable index + 1), and apply them to a
    //    FRESH store: a crash restart onto an empty one. The payload lives only
    //    in the queue logs; these entries carry the record LENGTH, so apply must
    //    derive `RetainedBytes` from it exactly as the live path did.
    let replay_dir = scratch("repl-replay-stable-fresh");
    let recovered = {
        let store = Arc::new(
            HeedStore::open(&replay_dir.join("store"), &store_opts()).expect("fresh store"),
        );
        let from = store
            .read(|r| r.durable_index())
            .expect("read durable index")
            + 1;
        assert_eq!(from, 1, "a fresh store replays the whole history");

        let mut qlogs = QLogSet::new(dir.join("qlog"), qopts());
        qlogs.reopen_all().expect("reopen the queue logs");
        let mut entries: Vec<(u64, crate::rsm::entry::Entry)> = Vec::new();
        let scan = qlogs
            .scan_entries(from, &mut |rec| {
                entries.push((
                    rec.seq,
                    crate::rsm::entry::decode_entry(&rec.entry).expect("decode replayed entry"),
                ));
                Ok(())
            })
            .expect("scan the queue logs");
        assert_eq!(
            (scan.delivered, scan.next_seq, scan.stopped.as_deref()),
            (N, N + 1, None),
            "every proposed entry is replayable from the queue logs, gapless and complete"
        );
        drop(qlogs);

        {
            let (mut a, _rec) =
                apply::Applier::open(&*store, &replay_dir, cfg(), Arc::new(apply::NoNotify))
                    .expect("open recovery applier");
            // The queue logs carry no term: `LocalReplicator` replays at its
            // single one, as it proposed.
            for (index, entry) in entries {
                a.apply(&apply::Committed {
                    index,
                    term: LOG_TERM,
                    entry: entry.into(),
                })
                .expect("apply replayed entry");
            }
            settle(&mut a);
        }
        digest_and_close(store)
    };

    assert_eq!(
        recovered.whole,
        live.whole,
        "the crash-recovered digest DRIFTS from the live digest, first at {:?} \
         — RetainedBytes must be computed from the record length on both paths (I2)",
        recovered.first_difference(&live),
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_reopen_reproduces_the_state() {
    const N: u64 = 60;
    let want = {
        let node = Node::new("repl-reopen-ref");
        run_workload(&node, SEED, N, 97)
    };

    let dir = scratch("repl-reopen");

    // Run 1: propose, then a graceful shutdown (which takes a durable point).
    {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let repl = open_repl(&dir, store);
        for e in entry_bytes(N) {
            repl.propose(e, deadline()).await.expect("propose");
        }
        let (_s, store) = repl.shutdown().expect("shutdown");
        let d = digest_and_close(store);
        assert_eq!(d.whole, want.whole);
    }

    // Run 2: reopen the SAME data directory. The replicator recovers the log,
    // replays after the store's durable index (nothing, after a clean stop),
    // and comes up at the same state — no proposals.
    {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("reopen"));
        let repl = open_repl(&dir, store);
        assert_eq!(
            repl.applied_index(),
            N,
            "reopened at the same applied index"
        );
        let (_s, store) = repl.shutdown().expect("shutdown");
        let got = digest_and_close(store);
        assert_eq!(
            got.whole,
            want.whole,
            "the reopened state differs, first at {:?}",
            got.first_difference(&want),
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Up to 2.12 a node with `QUEEN_RAFT_QLOG=0` kept its messages in
/// `seg/b*/f*.seg` and its log in `log/r*.qlog`, and every other node left the
/// same files with nothing in them. This build reads neither: it refuses a
/// directory whose old files hold a message, or an entry the store does not,
/// and boots any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_boot_refuses_the_old_storage_only_when_it_holds_something() {
    const N: u64 = 5;
    let dir = scratch("repl-old-storage");
    {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let repl = open_repl(&dir, store);
        for e in entry_bytes(N) {
            repl.propose(e, deadline()).await.expect("propose");
        }
        let (_s, store) = repl.shutdown().expect("shutdown");
        digest_and_close(store);
    }
    // Boot and stop: the index it came up at, or why it did not.
    let boot = || -> Result<u64, String> {
        let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
        let at = match try_open_repl(&dir, store.clone()) {
            Ok(repl) => {
                let at = repl.applied_index();
                repl.shutdown().expect("shutdown");
                Ok(at)
            }
            Err(e) => Err(e.to_string()),
        };
        digest_and_close(store);
        at
    };
    let seg = dir.join("seg/b007/f0000000001.seg");
    let log = dir.join("log/r00000001.qlog");
    for f in [&seg, &log] {
        std::fs::create_dir_all(f.parent().expect("a directory")).expect("mkdir");
    }
    // An old log file holding the entries `1..=upto`.
    let old_log = |upto: u64| {
        let mut b = vec![0u8; 32];
        for i in 1..=upto {
            let body = [7u8; 40];
            b.extend((body.len() as u32).to_le_bytes());
            b.extend(0u64.to_le_bytes());
            b.extend(i.to_le_bytes());
            b.extend(LOG_TERM.to_le_bytes());
            b.extend(body);
        }
        b
    };

    std::fs::write(&seg, b"").expect("write");
    std::fs::write(&log, old_log(0)).expect("write");
    assert_eq!(boot(), Ok(N), "old files that hold nothing");
    std::fs::write(&log, old_log(N)).expect("write");
    assert_eq!(boot(), Ok(N), "the store holds every entry of the old log");
    let one_more = old_log(N + 1);
    std::fs::write(&log, &one_more[..one_more.len() - 1]).expect("write");
    assert_eq!(
        boot(),
        Ok(N),
        "an entry cut by a crash was never acknowledged"
    );

    std::fs::write(&log, &one_more).expect("write");
    let why = boot().expect_err("an entry only the old log holds");
    assert!(
        why.contains("r00000001.qlog") && why.contains("QUEEN_RAFT_QLOG=0"),
        "{why}"
    );
    std::fs::remove_file(&log).expect("remove");
    std::fs::write(&seg, b"m").expect("write");
    let why = boot().expect_err("a message in an old segment file");
    assert!(
        why.contains("f0000000001.seg") && why.contains("QUEEN_RAFT_QLOG=0"),
        "{why}"
    );
    std::fs::remove_file(&seg).expect("remove");
    assert_eq!(boot(), Ok(N), "the refusals changed nothing");
    let _ = std::fs::remove_dir_all(&dir);
}

/// PERF-G: the write/fsync pipeline under GENUINE concurrent load — many
/// proposals in flight AT ONCE, so the writer forms and writes group N+1 while
/// the syncer is still fsyncing group N. This is the overlap the pipeline
/// exists for, and the one [`propose_applies_through_the_real_apply_thread`]
/// does NOT exercise: it awaits each propose, so only one entry is ever in
/// flight and every group holds exactly one entry — the syncer never has a next
/// group to build. Here all N proposals are enqueued before any is answered (propose
/// enqueues on the writer channel before it awaits), so the writer batches them
/// into multi-entry groups and the syncer's fsync of group N overlaps the
/// writer forming group N+1.
///
/// The futures are polled in submission order on ONE task, so the writer (which
/// reads its channel FIFO) still assigns indices 1..=N in that order — the
/// committed log is the natural order, only the group boundaries and the
/// write/fsync overlap change. Over a real `Data` barrier this asserts the
/// overlap is I4/I2-safe: every proposal is answered exactly once with a
/// gapless index, and the committed state is byte-identical to WP-1.4's
/// reference applier — which it would NOT be if the syncer ever handed a later
/// group to apply ahead of an earlier one, or dropped/duplicated a group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_write_fsync_pipeline_holds_under_concurrent_in_flight_groups() {
    use std::future::Future;
    const N: u64 = 200;

    // The reference: WP-1.4's own applier over the same entries, natural order.
    let want = {
        let node = Node::new("repl-wp-conc-ref");
        run_workload(&node, SEED, N, 97)
    };

    // A real Data fsync, so the syncer's barrier actually takes time and the
    // overlap window is real. Small files roll mid-run, so the overlap crosses
    // rolls too.
    let dir = scratch("repl-wp-conc");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let repl = Arc::new(open_repl(&dir, store));

    // One boxed propose future per entry; each owns an Arc clone so the futures
    // are 'static. `poll_fn` drives them all on this task, polling in order, so
    // the first pass enqueues all N on the writer channel (propose enqueues
    // before it awaits) before any resolves — every entry is in flight at once.
    #[allow(clippy::type_complexity)]
    let mut futs: Vec<std::pin::Pin<Box<dyn Future<Output = AppliedAt> + Send>>> = entry_bytes(N)
        .into_iter()
        .map(|e| {
            let r = repl.clone();
            Box::pin(async move { r.propose(e, deadline()).await.expect("propose") })
                as std::pin::Pin<Box<dyn Future<Output = AppliedAt> + Send>>
        })
        .collect();
    let mut index_of: Vec<u64> = vec![0; futs.len()];
    let mut done: Vec<bool> = vec![false; futs.len()];
    std::future::poll_fn(|cx| {
        let mut all = true;
        for i in 0..futs.len() {
            if !done[i] {
                match futs[i].as_mut().poll(cx) {
                    std::task::Poll::Ready(at) => {
                        index_of[i] = at.index;
                        done[i] = true;
                    }
                    std::task::Poll::Pending => all = false,
                }
            }
        }
        if all {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    // Release the Arc clones the completed futures still hold.
    drop(futs);

    // Exactly-once, gapless, in submission order: entry i took index i+1. A
    // lost, duplicated or reordered index breaks this.
    let expected: Vec<u64> = (1..=N).collect();
    assert_eq!(
        index_of, expected,
        "every in-flight proposal took its own gapless index in order",
    );

    let repl = Arc::try_unwrap(repl).unwrap_or_else(|_| panic!("a propose task outlived the join"));
    assert_eq!(repl.applied_index(), N, "every proposal applied");
    let (_s, store) = repl.shutdown().expect("shutdown");
    let pipelined = digest_and_close(store);
    let _ = std::fs::remove_dir_all(&dir);

    // The overlap applied the identical log to the identical state: a syncer
    // that handed a later group to apply before an earlier one would diverge.
    assert_eq!(
        pipelined.whole,
        want.whole,
        "the pipeline's concurrent overlap must build the reference state, \
         first difference at {:?}",
        pipelined.first_difference(&want),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_log_leads_the_durable_store() {
    // With the default durable cadence (1 s / 256 MiB) a short, small run takes
    // no durable point: every entry is acknowledged (applied to the store's
    // page cache and answered) while the store commit that holds it is NOT yet
    // durable. That is the write-ahead-log property the design rests on, and
    // the state a kill -9 leaves for the crash test to replay.
    const N: u64 = 50;
    let dir = scratch("repl-wal");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    let repl = open_repl(&dir, store);
    for e in entry_bytes(N) {
        repl.propose(e, deadline()).await.expect("propose");
    }
    let m = repl.metrics();
    assert_eq!(m.applied_index, N, "everything acknowledged is applied");
    assert_eq!(m.last_log_index, N, "and fsynced in the log");
    assert!(
        m.durable_index < m.applied_index,
        "the store durable point ({}) should lag the acknowledged log ({}) \
         before any durable cadence fires",
        m.durable_index,
        m.applied_index,
    );
    assert!(
        m.inflight == 0,
        "nothing is in flight once every propose returned"
    );
    let (_s, store) = repl.shutdown().expect("shutdown");
    // The graceful shutdown flushed: now the platter holds it all.
    let store = Arc::try_unwrap(store).unwrap_or_else(|_| panic!("shared"));
    store.close();
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// The fake replicator's branches (for WP-1.6b's batcher)
// ---------------------------------------------------------------------------

fn some_entry() -> Bytes {
    let mut w = Workload::new(SEED);
    Bytes::from(encode_entry(&w.next().entry).expect("encode"))
}

#[tokio::test]
async fn fake_commits() {
    let f = FakeReplicator::new(7);
    assert!(f.role().is_leader());
    let at = f.propose(some_entry(), deadline()).await.expect("commit");
    assert_eq!(at.index, 1);
    assert_eq!(f.applied_index(), 1);
    assert_eq!(f.proposals(), vec![some_entry()]);

    // A slow-but-healthy commit still lands.
    f.set_default(Step::After(Duration::from_millis(5)));
    let at = f
        .propose(some_entry(), deadline())
        .await
        .expect("slow commit");
    assert_eq!(at.index, 2);
    assert_eq!(f.applied_index(), 2);
}

#[tokio::test]
async fn fake_fails_and_not_leader() {
    let f = FakeReplicator::new(1);
    f.push_step(Step::Fail(ProposeError::Refused("nope".into())));
    match f.propose(some_entry(), deadline()).await {
        Err(ProposeError::Refused(s)) => assert_eq!(s, "nope"),
        other => panic!("want Refused, got {other:?}"),
    }
    // A scripted failure appends nothing.
    assert_eq!(f.applied_index(), 0);
    assert!(f.proposals().is_empty());

    // Not the leader: refused before the script is even read, with the hint.
    f.step_down(Some(42));
    match f.propose(some_entry(), deadline()).await {
        Err(ProposeError::NotLeader { hint }) => assert_eq!(hint, Some(42)),
        other => panic!("want NotLeader, got {other:?}"),
    }
    assert!(matches!(f.role(), Role::Follower { leader: Some(42) }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fake_times_out_and_keeps_the_entry_in_flight() {
    let f = Arc::new(FakeReplicator::new(1));

    // A pure timeout: the caller sees Timeout, the entry is appended (in
    // flight) but never commits.
    f.push_step(Step::Timeout);
    let short = Instant::now() + Duration::from_millis(30);
    match f.propose(some_entry(), short).await {
        Err(ProposeError::Timeout) => {}
        other => panic!("want Timeout, got {other:?}"),
    }
    assert_eq!(f.applied_index(), 0, "a pure timeout does not commit");
    assert_eq!(f.proposal_count(), 1);

    // The I3 case: Timeout to the caller, then the entry commits anyway.
    f.push_step(Step::TimeoutThenCommit(Duration::from_millis(20)));
    let short = Instant::now() + Duration::from_millis(30);
    match f.propose(some_entry(), short).await {
        Err(ProposeError::Timeout) => {}
        other => panic!("want Timeout, got {other:?}"),
    }
    // The planner kept it in flight; the fake commits it late.
    let target = f.committed_index();
    let end = Instant::now() + Duration::from_secs(2);
    while f.applied_index() < target && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        f.applied_index() >= target,
        "the entry the caller left in flight committed late (applied {} of {target})",
        f.applied_index(),
    );
}

#[tokio::test]
async fn fake_role_gates_propose() {
    let f = FakeReplicator::new(3);
    // read_barrier refuses off the leader, answers on it.
    assert_eq!(f.read_barrier(deadline()).await.expect("barrier"), 0);
    f.step_down(None);
    assert!(matches!(
        f.read_barrier(deadline()).await,
        Err(ProposeError::NotLeader { .. })
    ));
    // transfer puts it back to a follower of the target; a fresh leader term
    // re-enables propose.
    f.set_role(Role::Leader { term: 5 });
    let at = f.propose(some_entry(), deadline()).await.expect("commit");
    assert_eq!(at.term, 5);
}
