//! Replication streams read the leader's log while the purge removes its
//! beginning, both as fast as they go (GH#171).
//!
//! openraft must purge nothing that a stream may read: the log refuses a read
//! of a purged entry (`LogStore::read_for_replication`), and that stops the
//! leader's raft. Here every node is asked to purge all it can every few
//! milliseconds, every read waits a moment between the choice of its range and
//! its look at the log, and meanwhile members go away and come back, with and
//! without their disk, and the leadership moves.

use super::*;

const ROUNDS: u64 = 12;
const N: u64 = 100;

/// Purge what the snapshots cover, on every open node, until `done`.
async fn purge_all(nodes: &[Option<RaftReplicator<HeedStore>>], done: &AtomicU64) {
    while done.load(Ordering::Acquire) == 0 {
        for r in nodes.iter().flatten() {
            r.purge_all_for_test().await;
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
}

/// Wait until every node has applied `index`. A node that received a snapshot
/// is opened again, as the binary's supervisor starts it again: with a log that
/// keeps nothing, any member that is a moment behind needs one.
fn all_apply(
    nodes: &mut [Option<RaftReplicator<HeedStore>>],
    open: impl Fn(usize) -> RaftReplicator<HeedStore>,
    index: u64,
) {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let at = |r: &RaftReplicator<HeedStore>| (r.applied_index(), r.restart_requested());
        let all: Vec<_> = nodes.iter().flatten().map(at).collect();
        assert_eq!(all.len(), nodes.len(), "every node is open");
        if all.iter().all(|(applied, _)| *applied >= index) {
            return;
        }
        assert!(Instant::now() < end, "{index} is not applied: {all:?}");
        for (i, _) in all.iter().enumerate().filter(|(_, n)| n.1.is_some()) {
            let _ = close(nodes[i].take().expect("open"));
            nodes[i] = Some(open(i));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_and_purges_run_together() {
    let _one = serial().await;
    log_init();
    let entries = workload(SEED, (ROUNDS + 1) * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("purge-reads")).collect();
    let ports = free_ports(3);
    let opts = RaftOpts {
        log_keep: 0,
        purge_batch: 1,
        ..test_opts()
    };
    let open = |i: usize| {
        let r = open_node(&dirs[i], i as u64 + 1, &ports, opts.clone());
        r.log_for_test().read_gate().slow(Duration::from_millis(4));
        r
    };
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &vec![opts.clone(); 3]));
    for r in nodes.iter().flatten() {
        r.log_for_test().read_gate().slow(Duration::from_millis(4));
    }
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));
    for r in nodes.iter().flatten() {
        r.snapshot_for_test(first - 1).await;
    }

    let (mut reads, mut purged) = (0, 0);
    for round in 1..=ROUNDS {
        let l = tokio::task::block_in_place(|| leader_of(&nodes));
        let f = (l + 1 + round as usize % 2) % 3;
        let batch = &entries[(round * N) as usize..((round + 1) * N) as usize];
        // Round by round: a member goes away, a member loses its disk, the
        // leadership moves.
        let kind = round % 3;
        if kind != 0 {
            let _ = tokio::task::block_in_place(|| close(nodes[f].take().unwrap()));
        }
        if kind == 2 {
            std::fs::remove_dir_all(&dirs[f]).unwrap();
            std::fs::create_dir_all(&dirs[f]).unwrap();
        }
        let leader = nodes[l].as_ref().unwrap();
        let before = (
            leader.log_for_test().read_gate().reads(),
            leader.purged_index(),
        );
        let done = AtomicU64::new(0);
        let (last, _) = tokio::join!(
            async {
                let half = batch.len() / 2;
                propose_all(leader, &batch[..half]).await;
                let last = propose_all(leader, &batch[half..]).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                done.store(1, Ordering::Release);
                last
            },
            purge_all(&nodes, &done)
        );
        if kind != 0 {
            nodes[f] = Some(tokio::task::block_in_place(|| open(f)));
        }
        // The member that is back is sent what it lacks while the purges go on.
        let done = AtomicU64::new(0);
        let (_, back) = {
            let (nodes, done) = (&nodes, &done);
            tokio::join!(purge_all(nodes, done), async move {
                let end = Instant::now() + Duration::from_secs(30);
                let at = loop {
                    let r = nodes[f].as_ref().unwrap();
                    if r.applied_index() >= last || r.restart_requested().is_some() {
                        break true;
                    }
                    if Instant::now() > end {
                        break false;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                done.store(1, Ordering::Release);
                at
            })
        };
        assert!(back, "round {round}: the member did not come back");
        let leader = nodes[l].as_ref().unwrap();
        assert_ne!(
            leader.role(),
            Role::Stopped,
            "round {round}: a read met a purged entry"
        );
        reads += leader.log_for_test().read_gate().reads() - before.0;
        purged += leader.purged_index() - before.1;
        tokio::task::block_in_place(|| all_apply(&mut nodes, open, last));
        if kind == 0 {
            let to = f as u64 + 1;
            let handed = nodes[l]
                .as_ref()
                .unwrap()
                .transfer_leadership(Some(to), deadline());
            handed.await.expect("transfer");
            let end = Instant::now() + Duration::from_secs(10);
            while !nodes[f].as_ref().unwrap().role().is_leader() {
                assert!(Instant::now() < end, "round {round}: node {to} never led");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
    eprintln!("{reads} reads of the leaders' logs while {purged} entries were purged");
    assert!(
        reads > 100 && purged > 100,
        "{reads} reads, {purged} purged"
    );
    tokio::task::block_in_place(|| converge(nodes, (ROUNDS + 1) * N, "purge-reads"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A leader, a member that is back with less than the leader has, and the third
/// node; the leader's stream to that member is held where it reads the entry
/// after what the member had.
struct Behind {
    nodes: Vec<Option<RaftReplicator<HeedStore>>>,
    dirs: Vec<PathBuf>,
    ports: Vec<u16>,
    entries: Vec<Bytes>,
    leader: usize,
    other: usize,
    /// The openraft index of the last entry the member had.
    had: u64,
}

impl Behind {
    /// `N` entries that every node has, and `N` more that the member lacks,
    /// which the leader has in a snapshot.
    async fn new(tag: &str) -> Behind {
        let entries = workload(SEED, 3 * N);
        let dirs: Vec<PathBuf> = (0..3).map(|_| scratch(tag)).collect();
        let ports = free_ports(3);
        let mut nodes =
            tokio::task::block_in_place(|| open_all(&dirs, &ports, &vec![test_opts(); 3]));
        let l = tokio::task::block_in_place(|| leader_of(&nodes));
        let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
        tokio::task::block_in_place(|| wait_applied(&nodes, first));
        let f = (l + 1) % 3;
        let had = first - 1;
        let end = Instant::now() + Duration::from_secs(30);
        while matched_by(nodes[l].as_ref().unwrap(), f as u64 + 1) != Some(had) {
            assert!(Instant::now() < end, "the member never had it all");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tokio::task::block_in_place(|| close(nodes[f].take().unwrap()));
        let more = &entries[N as usize..2 * N as usize];
        let second = propose_all(nodes[l].as_ref().unwrap(), more).await;
        tokio::task::block_in_place(|| wait_applied(&nodes, second));
        nodes[l].as_ref().unwrap().snapshot_for_test(had + 10).await;
        let mut b = Behind {
            nodes,
            dirs,
            ports,
            entries,
            leader: l,
            other: (l + 2) % 3,
            had,
        };
        b.leader().log_for_test().read_gate().arm(had + 1);
        b.open(f);
        let held = b.leader().log_for_test().read_gate().held();
        let held = tokio::time::timeout(Duration::from_secs(30), held).await;
        assert_eq!(held.expect("the stream to the member reads"), had + 1);
        b
    }

    fn leader(&self) -> &RaftReplicator<HeedStore> {
        self.nodes[self.leader].as_ref().unwrap()
    }

    fn other(&self) -> &RaftReplicator<HeedStore> {
        self.nodes[self.other].as_ref().unwrap()
    }

    fn open(&mut self, i: usize) {
        let r = tokio::task::block_in_place(|| {
            open_node(&self.dirs[i], i as u64 + 1, &self.ports, test_opts())
        });
        self.nodes[i] = Some(r);
    }

    /// The third node leads, and every node gets every entry.
    async fn end(self, tag: &str) {
        let rest = propose_all(self.other(), &self.entries[2 * N as usize..]).await;
        let Behind { nodes, dirs, .. } = self;
        tokio::task::block_in_place(|| {
            wait_applied(&nodes, rest);
            converge(nodes, 3 * N, tag);
        });
        for d in dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

async fn until(what: &str, done: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < end, "{what}: not within 30 s");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A stream of a leadership that has ended: openraft has closed it, and its read
/// goes on. The node is a follower by then, which reads its log for nobody. What
/// it is asked to purge waits for that read all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purge_waits_for_a_stream_this_node_closed() {
    let _one = serial().await;
    log_init();
    let b = Behind::new("closed-stream").await;
    let (old, had) = (b.leader(), b.had);
    let to = b.other as u64 + 1;
    let handed = old.transfer_leadership(Some(to), deadline());
    handed.await.expect("transfer");
    until("the other node leads", || b.other().role().is_leader()).await;

    let raft = old.raft_for_test();
    raft.trigger().purge_log(had + 10).await.expect("purge");
    let purged = || old.log_for_test().purged_log_id().map_or(0, |p| p.index);
    for _ in 0..50 {
        assert_eq!(old.purge_issued_for_test().await, Some(had + 10));
        assert!(
            purged() <= had,
            "the purge passed a stream that still reads"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let gate = old.log_for_test().read_gate();
    gate.open();
    let (from, n) = gate.got().await.expect("the held read gets its entries");
    assert!(from == had + 1 && n > 0, "{n} entries from {from}");
    until("the purge goes on", || purged() == had + 10).await;
    assert_ne!(old.role(), Role::Stopped);
    b.end("closed-stream").await;
}

/// What openraft does not let happen: a stream it counts on asks for entries
/// that are purged. Here the log is purged behind openraft's back. The leader
/// stops, another node leads and brings the member up, and the one that stopped
/// starts again from its own disk. Until 2026-12-30 it went on leading, and sent
/// the member the same heartbeat without end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_asked_for_purged_entries_stops_and_another_node_leads() {
    use openraft::storage::RaftLogStorage;
    let _one = serial().await;
    log_init();
    let mut b = Behind::new("purged-under").await;
    let mut log = b.leader().log_for_test().clone();
    let last = log.last_log_id().expect("entries");
    let upto = crate::rsm::replicator::raft::types::log_id(last.leader_id.term, b.had + 10);
    log.purge(upto).await.expect("purge");
    log.read_gate().open();
    let why = log.read_gate().got().await.expect_err("a purged entry");
    assert!(why.contains("purged below"), "{why}");
    drop(log);
    until("the leader stops", || b.leader().role() == Role::Stopped).await;
    until("the other node leads", || b.other().role().is_leader()).await;

    let l = b.leader;
    let _ = tokio::task::block_in_place(|| close(b.nodes[l].take().unwrap()));
    b.open(l);
    b.end("purged-under").await;
}
