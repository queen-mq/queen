//! Three openraft nodes in one process, talking real HTTP on localhost.
//!
//! What this file proves:
//!
//! - **replication** ([`three_nodes_apply_the_same_entries`]): the entries the
//!   leader commits give every node the same replicated state (log positions
//!   included), and that state is the single-node reference's.
//! - **failover** ([`a_new_leader_takes_over_and_the_old_one_catches_up`]):
//!   the leader stops, another is elected, more entries commit, the old leader
//!   rejoins and catches up.
//! - **catch-up from disk** ([`a_follower_catches_up_from_the_queue_logs`]): a
//!   follower away while the leader's cache let go of its entries catches up
//!   through the queue logs, payloads restored.
//! - **snapshot** ([`a_follower_behind_the_purge_point_gets_a_snapshot`]): a
//!   follower behind the leader's purge point receives a snapshot, restarts on
//!   it, and converges.
//! - **hand-off** ([`a_leader_on_its_way_out_hands_leadership_to_a_live_peer`],
//!   [`a_node_that_handed_off_is_not_handed_leadership_back`]): a leader on its
//!   way out (SIGTERM) hands leadership to a live peer faster than an election
//!   could elect one, and is not handed it back while it drains.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::rsm::apply::{self, state_digest, StateDigest, SystemClock};
use crate::rsm::entry::encode_entry;
use crate::rsm::qlog::{Fsync, QLogOptions};
use crate::rsm::replicator::local::{NoWaker, OpenConfig};
use crate::rsm::replicator::raft::{
    snapshot, ClusterConfig, QuiesceHook, RaftOpts, RaftReplicator,
};
use crate::rsm::replicator::{Replicator, Role};
use crate::rsm::store::{HeedStore, Store};

use super::apply::{cfg, run_workload, store_opts, Node, Workload};
use super::ports::free_ports;
use super::retry::{api_until_answered, until_answered};

mod kv_control;
mod planned_place;
mod purge_reads;
mod taken_port;

static SEQ: AtomicU64 = AtomicU64::new(0);

/// One cluster test at a time: each runs three full nodes (stores, apply
/// threads, runtimes), and the suite runs hundreds of store tests beside them.
/// An async mutex: a test holds its guard across every await of its run, and
/// the tests (each on its own runtime) queue on it. A test that panics drops
/// its guard, so the next one starts (no poisoning to clear).
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn serial() -> tokio::sync::MutexGuard<'static, ()> {
    ONE_AT_A_TIME.lock().await
}

/// `QUEEN_TEST_LOG=<filter>` prints the nodes' logs (one test at a time; the
/// subscriber is the `server` feature's).
fn log_init() {
    #[cfg(feature = "server")]
    if let Ok(f) = std::env::var("QUEEN_TEST_LOG") {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(f))
            .with_test_writer()
            .try_init();
    }
}
const SEED: u64 = 0x0_0C1A_5700_0001;

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-cluster-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn node_config(dir: &Path, id: u64) -> OpenConfig {
    OpenConfig {
        node_id: id,
        data_dir: dir.to_path_buf(),
        // Small queue-log files: catch-up and snapshots cross many of them.
        qopts: QLogOptions::testing_durable(64 << 10, Fsync::Data),
        apply_cfg: cfg(),
        apply_channel_capacity: 64,
        replay_deadline: Duration::from_secs(60),
    }
}

fn cluster_config(ports: &[u16], id: u64) -> ClusterConfig {
    let peers = ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{}=127.0.0.1:{p}/127.0.0.1:1", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    ClusterConfig::parse(
        id,
        &peers,
        Some(&format!("127.0.0.1:{}", ports[id as usize - 1])),
        None,
    )
    .expect("cluster config")
}

fn test_opts() -> RaftOpts {
    RaftOpts {
        exit_on_restart: false,
        purge_hold: Duration::from_secs(600),
        log_keep: 4096,
        purge_batch: 1024,
        cache_cap: 512 << 20,
        join: false,
        force_recover: None,
        apply_skip: Vec::new(),
        promote_max_lag: 1000,
        kinds: Some(crate::rsm::effect::SUPPORTED_KINDS_VERSION),
        link_hold: Duration::from_secs(3600),
        link_hold_disk_pct: 100.0,
        // Off unless a test turns it on: the tests that need a snapshot
        // keep getting one.
        member_hold: Duration::ZERO,
        member_hold_disk_pct: 100.0,
    }
}

/// Open node `id` over `dir`, as the binary does: a pending snapshot first.
fn open_node(dir: &Path, id: u64, ports: &[u16], opts: RaftOpts) -> RaftReplicator<HeedStore> {
    open_node_in(dir, id, cluster_config(ports, id), opts)
}

fn open_node_in(
    dir: &Path,
    id: u64,
    cluster: ClusterConfig,
    opts: RaftOpts,
) -> RaftReplicator<HeedStore> {
    open_node_pausing(dir, id, cluster, opts, None)
}

/// [`open_node_in`], a membership change pausing the node's driver with
/// `quiesce`.
fn open_node_pausing(
    dir: &Path,
    id: u64,
    cluster: ClusterConfig,
    opts: RaftOpts,
    quiesce: Option<QuiesceHook>,
) -> RaftReplicator<HeedStore> {
    let cfg = node_config(dir, id);
    snapshot::apply_pending(dir, cfg.qopts).expect("apply a pending snapshot");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    RaftReplicator::open_with(
        store,
        cfg,
        Some(cluster),
        Arc::new(NoWaker),
        Arc::new(SystemClock),
        opts,
        quiesce,
    )
    .unwrap_or_else(|e| panic!("open node {id}: {e}"))
}

/// Open every node at once (each waits for a leader, which needs a quorum).
fn open_all(
    dirs: &[PathBuf],
    ports: &[u16],
    opts: &[RaftOpts],
) -> Vec<Option<RaftReplicator<HeedStore>>> {
    open_all_in(dirs, opts, |id| cluster_config(ports, id))
}

/// [`open_all`], node `id` with the cluster configuration `cluster(id)`.
fn open_all_in(
    dirs: &[PathBuf],
    opts: &[RaftOpts],
    cluster: impl Fn(u64) -> ClusterConfig + Sync,
) -> Vec<Option<RaftReplicator<HeedStore>>> {
    let cluster = &cluster;
    std::thread::scope(|s| {
        let hs: Vec<_> = dirs
            .iter()
            .enumerate()
            .map(|(i, d)| {
                let o = opts[i].clone();
                let id = i as u64 + 1;
                s.spawn(move || open_node_in(d, id, cluster(id), o))
            })
            .collect();
        hs.into_iter()
            .map(|h| Some(h.join().expect("open thread")))
            .collect()
    })
}

/// The index (into `nodes`) of the one ready leader, waiting for it.
fn leader_of(nodes: &[Option<RaftReplicator<HeedStore>>]) -> usize {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let leaders: Vec<usize> = nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| {
                n.as_ref()
                    .is_some_and(|r| matches!(r.role(), Role::Leader { .. }))
            })
            .map(|(i, _)| i)
            .collect();
        if leaders.len() == 1 {
            return leaders[0];
        }
        assert!(Instant::now() < end, "no single ready leader within 30 s");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn workload(seed: u64, n: u64) -> Vec<Bytes> {
    let mut w = Workload::new(seed);
    (0..n)
        .map(|_| Bytes::from(encode_entry(&w.next().entry).expect("encode")))
        .collect()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

async fn propose_all(r: &RaftReplicator<HeedStore>, entries: &[Bytes]) -> u64 {
    let mut last = 0;
    for e in entries {
        let at = r.propose(e.clone(), deadline()).await.expect("propose");
        assert!(at.index > last, "indexes ascend");
        last = at.index;
    }
    last
}

/// Wait until every open node has applied `index`.
fn wait_applied(nodes: &[Option<RaftReplicator<HeedStore>>], index: u64) {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let behind: Vec<(usize, u64)> = nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| n.as_ref().map(|r| (i, r.applied_index())))
            .filter(|(_, a)| *a < index)
            .collect();
        if behind.is_empty() {
            return;
        }
        assert!(
            Instant::now() < end,
            "nodes {behind:?} did not apply {index} within 60 s"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// [`wait_applied`], restarting node `f` each time it stops to load a
/// snapshot it received, as the binary's supervisor restarts the node. A
/// member can need a second snapshot: a purge that passed the point of its
/// first one before it restarted (a loaded machine restarts it slowly, or a
/// test purges by hand) leaves it short of the leader's log again.
fn wait_applied_restarting(
    nodes: &mut [Option<RaftReplicator<HeedStore>>],
    f: usize,
    reopen: impl Fn() -> RaftReplicator<HeedStore>,
    index: u64,
) {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let behind: Vec<(usize, u64)> = nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| n.as_ref().map(|r| (i, r.applied_index())))
            .filter(|(_, a)| *a < index)
            .collect();
        if behind.is_empty() {
            return;
        }
        assert!(
            Instant::now() < end,
            "nodes {behind:?} did not apply {index} within 60 s"
        );
        if nodes[f]
            .as_ref()
            .is_some_and(|n| n.restart_requested().is_some())
        {
            let _ = close(nodes[f].take().expect("node f is open"));
            nodes[f] = Some(reopen());
            continue;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn close(r: RaftReplicator<HeedStore>) -> StateDigest {
    let (_s, store) = r.shutdown().expect("shutdown");
    let store = Arc::try_unwrap(store).unwrap_or_else(|_| panic!("the store is still shared"));
    let d = store
        .read(|r| Ok(state_digest(r).expect("digest")))
        .expect("read");
    store.close();
    d
}

/// Every keyspace but `meta` (its durable indexes are node-local timing).
fn replicated(d: &StateDigest) -> Vec<(&'static str, u128, u64)> {
    d.per_keyspace
        .iter()
        .filter(|(name, _, _)| *name != "meta")
        .cloned()
        .collect()
}

/// Every keyspace but the two that record log positions, for the single-node
/// reference (openraft's own entries shift the indexes).
fn beyond_log_positions(d: &StateDigest) -> Vec<(&'static str, u128, u64)> {
    d.per_keyspace
        .iter()
        .filter(|(name, _, _)| *name != "meta" && *name != "groups")
        .cloned()
        .collect()
}

/// Close every node, check they all hold the same state, and that it is the
/// single-node run of `total` workload entries.
fn converge(nodes: Vec<Option<RaftReplicator<HeedStore>>>, total: u64, tag: &str) {
    let digests: Vec<StateDigest> = nodes.into_iter().flatten().map(close).collect();
    for (i, d) in digests.iter().enumerate().skip(1) {
        assert_eq!(
            replicated(d),
            replicated(&digests[0]),
            "{tag}: node {} built different state from node 1",
            i + 1
        );
    }
    let want = run_workload(&Node::new(&format!("cluster-ref-{tag}")), SEED, total, 97);
    assert_eq!(
        beyond_log_positions(&digests[0]),
        beyond_log_positions(&want),
        "{tag}: the cluster's state differs from the single-node run"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_apply_the_same_entries() {
    let _one = serial().await;
    const N: u64 = 300;
    let entries = workload(SEED, N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("replicate")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let last = propose_all(nodes[l].as_ref().unwrap(), &entries).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, N, "replicate"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_takes_over_and_the_old_one_catches_up() {
    let _one = serial().await;
    const N: u64 = 150;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("failover")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let first = tokio::task::block_in_place(|| leader_of(&nodes));
    propose_all(nodes[first].as_ref().unwrap(), &entries[..N as usize]).await;

    // The leader stops; the other two elect a new one and go on.
    let old = nodes[first].take().unwrap();
    let old_term = match old.role() {
        Role::Leader { term } => term,
        r => panic!("the old leader is {r:?}"),
    };
    let _ = close(old);
    let second = tokio::task::block_in_place(|| leader_of(&nodes));
    assert_ne!(second, first);
    let Role::Leader { term } = nodes[second].as_ref().unwrap().role() else {
        unreachable!()
    };
    assert!(term > old_term, "the new leader has a newer term");
    let last = propose_all(nodes[second].as_ref().unwrap(), &entries[N as usize..]).await;

    // The old leader comes back as a follower and catches up.
    let id = first as u64 + 1;
    let (d, p, o) = (dirs[first].clone(), ports.clone(), test_opts());
    nodes[first] = Some(tokio::task::block_in_place(move || {
        open_node(&d, id, &p, o)
    }));
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    assert!(
        !matches!(nodes[first].as_ref().unwrap().role(), Role::Leader { .. }),
        "the rejoining node does not depose the leader"
    );
    tokio::task::block_in_place(|| converge(nodes, 2 * N, "failover"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// When `member` was last heard from as `node` knows it — the leader's figure
/// plus the age of the copy — and how old that copy is.
fn heard(r: &RaftReplicator<HeedStore>, member: u64) -> Option<(u64, u64)> {
    let cm = r.members();
    let age = cm.view_age?.as_millis() as u64;
    let seen = cm.view?.members.into_iter().find(|m| m.id == member)?;
    Some((seen.last_ack_ms? + age, age))
}

/// Liveness from raft (`GET /api/v1/raft/liveness`): the leader reports every
/// member heard from within a few heartbeats, and each follower serves a fresh
/// copy of the leader's view — carried on the leader's own appends. A member
/// that stops is reported silent, by the leader AND by the other follower
/// through its copy (one authority, so every node agrees), and heard again once
/// back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_reports_the_leaders_view_of_who_is_live() {
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("members")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let (f, other) = ((l + 1) % 3, (l + 2) % 3);
    let (lid, fid) = (l as u64 + 1, f as u64 + 1);

    // Everyone heard from recently, as every node reports it.
    type Nodes = [Option<RaftReplicator<HeedStore>>];
    let poll = |nodes: &Nodes, want: &dyn Fn(&Nodes) -> bool, what: &str| {
        let end = Instant::now() + Duration::from_secs(20);
        while !want(nodes) {
            assert!(Instant::now() < end, "{what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    tokio::task::block_in_place(|| {
        poll(
            &nodes,
            &|nodes| {
                nodes.iter().flatten().all(|r| {
                    (1..=3)
                        .all(|m| heard(r, m).is_some_and(|(ack, age)| ack < 1_000 && age < 1_000))
                })
            },
            "not every node reported every member heard from",
        )
    });
    // A follower's copy names the leader that took it.
    let cm = nodes[f].as_ref().unwrap().members();
    assert_eq!(cm.view.as_ref().unwrap().leader, lid);
    assert_eq!(cm.node_id, fid);

    // A follower stops: the leader, and the other follower through its copy,
    // report it silent while the copy itself stays fresh.
    let _ = close(nodes[f].take().unwrap());
    tokio::task::block_in_place(|| {
        poll(
            &nodes,
            &|nodes| {
                let at_leader = heard(nodes[l].as_ref().unwrap(), fid);
                let at_other = heard(nodes[other].as_ref().unwrap(), fid);
                at_leader.is_some_and(|(ack, _)| ack >= 2_000)
                    && at_other.is_some_and(|(ack, age)| ack >= 2_000 && age < 1_500)
            },
            "the stopped follower was not reported silent everywhere",
        )
    });
    // The two that are up are still heard from.
    for m in [lid, other as u64 + 1] {
        let (ack, _) = heard(nodes[other].as_ref().unwrap(), m).unwrap();
        assert!(ack < 1_500, "member {m} silent for {ack} ms");
    }

    // Back: heard again.
    let (d, p, o) = (dirs[f].clone(), ports.clone(), test_opts());
    nodes[f] = Some(tokio::task::block_in_place(move || {
        open_node(&d, fid, &p, o)
    }));
    tokio::task::block_in_place(|| {
        poll(
            &nodes,
            &|nodes| heard(nodes[l].as_ref().unwrap(), fid).is_some_and(|(ack, _)| ack < 1_000),
            "the restarted follower was not heard from again",
        )
    });

    // The LEADER stops. Its successor has never heard from it in its own
    // term, and still counts its silence from the last append it received
    // from it — from the stop, not from its own election.
    let stopped = Instant::now();
    let _ = close(nodes[l].take().unwrap());
    let next = tokio::task::block_in_place(|| leader_of(&nodes));
    let (ack, _) = heard(nodes[next].as_ref().unwrap(), lid).expect("the old leader is listed");
    let floor = stopped.elapsed().as_millis() as u64;
    assert!(
        ack + 250 >= floor,
        "the dead leader's silence ({ack} ms) counts from the election, not from its stop \
         ({floor} ms ago)"
    );
    for n in nodes.into_iter().flatten() {
        let _ = close(n);
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_catches_up_from_the_queue_logs() {
    let _one = serial().await;
    const N: u64 = 200;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("disk")).collect();
    let ports = free_ports(3);
    // A tiny cache: once applied, entries leave memory at once, and a follower
    // that is away reads them back from the queue logs.
    let tiny = RaftOpts {
        cache_cap: 1,
        ..test_opts()
    };
    let opts = vec![tiny.clone(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;

    let f = (l + 1) % 3;
    let away = nodes[f].take().unwrap();
    let _ = close(away);
    let last = propose_all(nodes[l].as_ref().unwrap(), &entries[N as usize..]).await;
    let (cached, _) = nodes[l].as_ref().unwrap().log_cache();
    assert!(
        cached < N as usize,
        "the leader's cache let go of the entries the follower misses ({cached} cached)"
    );

    let id = f as u64 + 1;
    let (d, p) = (dirs[f].clone(), ports.clone());
    nodes[f] = Some(tokio::task::block_in_place(move || {
        open_node(&d, id, &p, tiny)
    }));
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, 2 * N, "disk"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_behind_the_purge_point_gets_a_snapshot() {
    let _one = serial().await;
    log_init();
    const N: u64 = 200;
    let entries = workload(SEED, 3 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("snapshot")).collect();
    let ports = free_ports(3);
    // Purge eagerly, and wait only 2 s for a follower that stopped making
    // progress (one that is catching up keeps the log it needs).
    let eager = RaftOpts {
        purge_hold: Duration::from_secs(2),
        log_keep: 0,
        purge_batch: 1,
        ..test_opts()
    };
    let opts = vec![eager.clone(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;

    let f = (l + 1) % 3;
    let away = nodes[f].take().unwrap();
    let away_last = away.applied_index();
    let _ = close(away);
    let last = propose_all(
        nodes[l].as_ref().unwrap(),
        &entries[N as usize..2 * N as usize],
    )
    .await;

    // The leader's log is purged past everything the follower has.
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let m = nodes[l].as_ref().unwrap().metrics();
        let purged = nodes[l].as_ref().unwrap().purged_index();
        // Durable points need activity to move: keep the log growing a little.
        let _ = m;
        if purged > away_last + 1 {
            break;
        }
        assert!(
            Instant::now() < end,
            "the leader did not purge past {away_last} (purged {purged}, applied {})",
            m.applied_index
        );
        // Durable points need activity to move.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // The follower returns, receives a snapshot, and stops to load it.
    let id = f as u64 + 1;
    let (d, p, o) = (dirs[f].clone(), ports.clone(), eager.clone());
    let back = tokio::task::block_in_place(move || open_node(&d, id, &p, o));
    let end = Instant::now() + Duration::from_secs(60);
    while back.restart_requested().is_none() {
        assert!(
            Instant::now() < end,
            "the follower never asked to restart on a snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        dirs[f].join(snapshot::PENDING).exists(),
        "the snapshot is staged"
    );
    // The follower's log reached `away_last`: it was sent only what lies
    // above (a delta), not the leader's whole log.
    let pending = std::fs::read_to_string(dirs[f].join(snapshot::PENDING)).unwrap();
    let marker: serde_json::Value = serde_json::from_str(&pending).unwrap();
    let basis = marker["basis"].as_u64().expect("a delta");
    assert!(
        basis >= away_last && basis < last,
        "basis {basis}, away at {away_last}, leader at {last}"
    );
    let _ = close(back);

    // It restarts on the snapshot and catches up.
    let reopen = || {
        let node = open_node(&dirs[f], id, &ports, eager.clone());
        assert!(
            !dirs[f].join(snapshot::PENDING).exists(),
            "the snapshot was swapped in"
        );
        node
    };
    nodes[f] = Some(tokio::task::block_in_place(&reopen));
    let more = propose_all(nodes[l].as_ref().unwrap(), &entries[2 * N as usize..]).await;
    assert!(more > last);
    // The hold here is 2 s: a loaded machine can restart the follower slower
    // than that, the leader purges past it again and sends it another
    // snapshot, and it asks to restart once more. It is restarted, as a node
    // is, until every node has applied everything.
    tokio::task::block_in_place(|| wait_applied_restarting(&mut nodes, f, &reopen, more));
    tokio::task::block_in_place(|| converge(nodes, 3 * N, "snapshot"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A member away for longer than the purge hold keeps the leader's log: its
/// HOLD ([`RaftOpts::member_hold`]) stays at the entry it had, the leader
/// purges no further, and the member returns to catch up from the log — no
/// snapshot, however long it was gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_away_past_the_purge_hold_catches_up_from_the_log() {
    let _one = serial().await;
    log_init();
    const N: u64 = 200;
    let entries = workload(SEED, 3 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("member-hold")).collect();
    let ports = free_ports(3);
    // The eager purge of the snapshot test, with members held for 10 minutes.
    let held = RaftOpts {
        purge_hold: Duration::from_secs(2),
        log_keep: 0,
        purge_batch: 1,
        member_hold: Duration::from_secs(600),
        ..test_opts()
    };
    let opts = vec![held.clone(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    let f = (l + 1) % 3;
    tokio::task::block_in_place(|| {
        wait_applied(&nodes, nodes[l].as_ref().unwrap().applied_index())
    });
    let away = nodes[f].take().unwrap();
    let away_last = away.applied_index();
    let _ = close(away);

    // Far past the purge hold, with the log growing: the leader purges, but
    // never past what the absent member had.
    let last = propose_all(
        nodes[l].as_ref().unwrap(),
        &entries[N as usize..2 * N as usize],
    )
    .await;
    let until = Instant::now() + Duration::from_secs(6);
    while Instant::now() < until {
        let purged = nodes[l].as_ref().unwrap().purged_index();
        assert!(
            purged <= away_last,
            "the leader purged to {purged}, past the absent member's {away_last}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // It returns, and catches up from the log.
    let id = f as u64 + 1;
    let (d, p, o) = (dirs[f].clone(), ports.clone(), held.clone());
    nodes[f] = Some(tokio::task::block_in_place(move || {
        open_node(&d, id, &p, o)
    }));
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    assert!(
        nodes[f].as_ref().unwrap().restart_requested().is_none(),
        "the member was sent a snapshot"
    );
    assert!(!dirs[f].join(snapshot::PENDING).exists());
    let more = propose_all(nodes[l].as_ref().unwrap(), &entries[2 * N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, more));
    tokio::task::block_in_place(|| converge(nodes, 3 * N, "member-hold"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A member whose data directory is gone has nothing to build a delta on: it
/// is sent the whole state, its sealed files' indexes with it, so it does not
/// read every file again to rebuild them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_member_gets_the_whole_state_with_its_indexes() {
    let _one = serial().await;
    log_init();
    const N: u64 = 200;
    let entries = workload(SEED, 3 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("empty-member")).collect();
    let ports = free_ports(3);
    let eager = RaftOpts {
        purge_hold: Duration::from_secs(2),
        log_keep: 0,
        purge_batch: 1,
        ..test_opts()
    };
    let opts = vec![eager.clone(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));

    // The member loses its data, and the leader its early log.
    let f = (l + 1) % 3;
    let _ = close(nodes[f].take().unwrap());
    std::fs::remove_dir_all(&dirs[f]).unwrap();
    std::fs::create_dir_all(&dirs[f]).unwrap();
    propose_all(
        nodes[l].as_ref().unwrap(),
        &entries[N as usize..2 * N as usize],
    )
    .await;
    let end = Instant::now() + Duration::from_secs(60);
    while nodes[l].as_ref().unwrap().purged_index() < 2 {
        assert!(Instant::now() < end, "the leader never purged");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let id = f as u64 + 1;
    let (d, p, o) = (dirs[f].clone(), ports.clone(), eager.clone());
    let back = tokio::task::block_in_place(move || open_node(&d, id, &p, o));
    let end = Instant::now() + Duration::from_secs(60);
    while back.restart_requested().is_none() {
        assert!(
            Instant::now() < end,
            "the empty member never asked to restart on a snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let pending = std::fs::read_to_string(dirs[f].join(snapshot::PENDING)).unwrap();
    let marker: serde_json::Value = serde_json::from_str(&pending).unwrap();
    assert!(
        marker.get("basis").is_none(),
        "an empty member got a delta: {pending}"
    );
    // The sealed files came with their indexes.
    let staged = dirs[f].join(marker["staged"].as_str().unwrap());
    let count = |ext: &str| -> usize {
        fn walk(d: &Path, ext: &str) -> usize {
            std::fs::read_dir(d)
                .map(|rd| {
                    rd.flatten()
                        .map(|e| {
                            let p = e.path();
                            if p.is_dir() {
                                walk(&p, ext)
                            } else {
                                usize::from(p.extension().is_some_and(|x| x == ext))
                            }
                        })
                        .sum()
                })
                .unwrap_or(0)
        }
        walk(&staged.join("qlog"), ext)
    };
    let (logs, indexes) = (count("qlog"), count("qidx"));
    assert!(
        indexes > 0 && indexes < logs,
        "{indexes} indexes for {logs} files"
    );
    let _ = close(back);

    // Restarted on its snapshot, and again if it receives another.
    let reopen = || open_node(&dirs[f], id, &ports, eager.clone());
    nodes[f] = Some(tokio::task::block_in_place(&reopen));
    let more = propose_all(nodes[l].as_ref().unwrap(), &entries[2 * N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied_restarting(&mut nodes, f, &reopen, more));
    tokio::task::block_in_place(|| converge(nodes, 3 * N, "empty-member"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// The leader's view of what `member` holds: openraft's matched index.
fn matched_by(leader: &RaftReplicator<HeedStore>, member: u64) -> Option<u64> {
    leader
        .raft_metrics_for_test()
        .and_then(|m| m.replication)
        .and_then(|r| r.get(&member).copied())
        .flatten()
        .map(|l| l.index)
}

/// openraft purges nothing that a replication stream may still read, also when
/// it has given that stream up: a heartbeat that finds a member's log gone (a
/// member back with an empty data directory, after `allow_next_revert`) makes it
/// forget what the member had and plan a snapshot, while the stream it had sent
/// the member still reads. Here that read is held across a purge of what it
/// reads: the purge waits, and the read gets every entry.
///
/// Before openraft 0.10.2 the purge passed the read, which got the entries after
/// the purge point (openraft sent them as a hole: "nodes [(2, 402)] did not apply
/// 602"), and later none.
///
/// The snapshot openraft plans for the member goes out once the read has ended.
/// A purge that passes the point of that snapshot leaves the member short of the
/// leader's log once it restarts, so it receives a second one and restarts
/// again, as a node does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purge_waits_for_a_stream_that_still_reads() {
    let _one = serial().await;
    log_init();
    const N: u64 = 100;
    let entries = workload(SEED, 3 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("overtaken")).collect();
    let ports = free_ports(3);
    // The purge driver keeps what the absent member had (the purge hold) and
    // purges everything below it.
    let opts = RaftOpts {
        log_keep: 0,
        purge_batch: 1,
        ..test_opts()
    };
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &vec![opts.clone(); 3]));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));

    // The member stops with what it had (openraft index `had`) and loses it.
    let f = (l + 1) % 3;
    let id = f as u64 + 1;
    let end = Instant::now() + Duration::from_secs(30);
    while matched_by(nodes[l].as_ref().unwrap(), id) < Some(first - 1) {
        assert!(
            Instant::now() < end,
            "the leader never saw the member caught up"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = close(nodes[f].take().unwrap());
    let had = matched_by(nodes[l].as_ref().unwrap(), id).expect("matched");
    // Heartbeats to the member wait until its stream has read. The stream to a
    // member that was down connects only after its reopen pause, up to a
    // second, and reads only then; a heartbeat goes every 100 ms. One that
    // reached the member first would find its log gone: the leader forgets
    // `had` at once and never reads after it (CI, 2026-11-26: "the stream to
    // the member reads within 30 s"). Held from here, no heartbeat that left
    // before the hold is still on its way when the member comes back.
    let beats = nodes[l].as_ref().unwrap().log_for_test().heartbeat_gate();
    beats.arm(id);
    std::fs::remove_dir_all(&dirs[f]).unwrap();
    std::fs::create_dir_all(&dirs[f]).unwrap();
    let second = propose_all(
        nodes[l].as_ref().unwrap(),
        &entries[N as usize..2 * N as usize],
    )
    .await;
    tokio::task::block_in_place(|| wait_applied(&nodes, second));
    // The purge driver purges up to `had`, the member's hold, but a step of it
    // purges only more than `purge_batch` entries: one that stopped right
    // below `had` never takes `had` alone. The rest is purged here.
    nodes[l]
        .as_ref()
        .unwrap()
        .snapshot_and_purge_for_test(had)
        .await;
    let end = Instant::now() + Duration::from_secs(60);
    while nodes[l].as_ref().unwrap().purged_index() < had + 1 {
        assert!(
            Instant::now() < end,
            "the leader never purged up to the member"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The member comes back empty. The leader's stream to it reads right
    // after what it had, and is held there.
    let gate = nodes[l].as_ref().unwrap().log_for_test().read_gate();
    gate.arm(had + 1);
    let (d, p, o) = (dirs[f].clone(), ports.clone(), opts.clone());
    let back = tokio::task::block_in_place(move || open_node(&d, id, &p, o));
    let held = tokio::time::timeout(Duration::from_secs(30), gate.held())
        .await
        .expect("the stream to the member reads within 30 s");
    assert_eq!(
        held,
        had + 1,
        "the stream reads right after what the member had"
    );
    beats.open();
    // A heartbeat finds the member empty: the leader forgets what it had (its
    // matched index leaves `had`) and plans a snapshot, which may be installed
    // already, at `had` itself, by the time this looks...
    let end = Instant::now() + Duration::from_secs(30);
    while matched_by(nodes[l].as_ref().unwrap(), id) == Some(had)
        && back.restart_requested().is_none()
    {
        assert!(
            Instant::now() < end,
            "the leader never saw the member empty"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Everything up to `had + 10` may go now, for all that anyone needs it: only
    // the held read keeps it.
    nodes[l]
        .as_ref()
        .unwrap()
        .snapshot_and_purge_for_test(had + 10)
        .await;
    for _ in 0..50 {
        assert_eq!(
            nodes[l].as_ref().unwrap().purge_issued_for_test().await,
            Some(had),
            "openraft purges what a stream still reads"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(nodes[l].as_ref().unwrap().purged_index(), had + 1);
    gate.open();
    let (from, n) = gate.got().await.expect("the held read gets its entries");
    assert_eq!(from, had + 1, "from where it asked");
    assert!(n > 0);
    let end = Instant::now() + Duration::from_secs(30);
    while nodes[l].as_ref().unwrap().purged_index() < had + 11 {
        assert!(
            Instant::now() < end,
            "the purge did not go on once the stream had read"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The member gets the whole state, restarts on it, and is replicated to.
    let end = Instant::now() + Duration::from_secs(60);
    while back.restart_requested().is_none() {
        assert!(
            Instant::now() < end,
            "the empty member never got a snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = close(back);
    let reopen = || open_node(&dirs[f], id, &ports, opts.clone());
    nodes[f] = Some(tokio::task::block_in_place(&reopen));
    let more = propose_all(nodes[l].as_ref().unwrap(), &entries[2 * N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied_restarting(&mut nodes, f, &reopen, more));
    tokio::task::block_in_place(|| converge(nodes, 3 * N, "overtaken"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A stream openraft planned for a member before it found the member's log
/// gone, and that connects only once the member is back, still empty: it asks
/// for what followed the member's old log. openraft has given it up since. It
/// must end, so that the snapshot openraft planned, and the stream after it,
/// start.
///
/// Before openraft 0.10.2 such a stream went on without end: it asked for
/// entries the purge had passed, got none, and sent a heartbeat at the old
/// `prev_log_id` again and again, which the member answered with success once it
/// was back on its snapshot. The member never got another entry ("nodes [(1,
/// 385)] did not apply 602": CI, and on Linux one run in seven under load), and
/// the transport ended such a session until 2026-12-30.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_planned_before_the_member_was_wiped_ends_and_the_next_one_starts() {
    let _one = serial().await;
    log_init();
    const N: u64 = 100;
    let entries = workload(SEED, 3 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("stale-stream")).collect();
    let ports = free_ports(3);
    let opts = RaftOpts {
        log_keep: 0,
        purge_batch: 1,
        ..test_opts()
    };
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &vec![opts.clone(); 3]));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));

    // The member stops with what it had (openraft index `had`) and loses it.
    // The leader's next stream to it, planned to send what follows `had`,
    // waits before it connects.
    let f = (l + 1) % 3;
    let id = f as u64 + 1;
    let end = Instant::now() + Duration::from_secs(30);
    while matched_by(nodes[l].as_ref().unwrap(), id) < Some(first - 1) {
        assert!(
            Instant::now() < end,
            "the leader never saw the member caught up"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let leader_log = nodes[l].as_ref().unwrap().log_for_test().clone();
    let gate = leader_log.stream_gate();
    gate.arm(id);
    let _ = close(nodes[f].take().unwrap());
    let had = matched_by(nodes[l].as_ref().unwrap(), id).expect("matched");
    std::fs::remove_dir_all(&dirs[f]).unwrap();
    std::fs::create_dir_all(&dirs[f]).unwrap();
    // The first session after the member stopped is most often the commit
    // point openraft sends when a session ends (one request): it goes, to a
    // member that is not there, and the next one is the stream after `had`.
    // Nothing is proposed meanwhile, so no other commit point comes first.
    tokio::time::timeout(Duration::from_secs(30), gate.waited(1))
        .await
        .expect("the leader starts a session to the member within 30 s");
    gate.release_one();
    tokio::time::timeout(Duration::from_secs(30), gate.waited(2))
        .await
        .expect("the leader plans a stream to the member within 30 s");
    let second = propose_all(
        nodes[l].as_ref().unwrap(),
        &entries[N as usize..2 * N as usize],
    )
    .await;
    tokio::task::block_in_place(|| wait_applied(&nodes, second));
    // The leader's log is purged up to `had`: a member found without it is
    // sent a snapshot (with it, openraft would probe for what it holds, and
    // the probe would wait behind the held stream). openraft counts a member
    // sent a snapshot at the index the snapshot was built at, and plans its
    // next stream from there: one is built after the second batch, so that
    // stream holds back no purge near `had`.
    nodes[l]
        .as_ref()
        .unwrap()
        .snapshot_and_purge_for_test(had)
        .await;
    let end = Instant::now() + Duration::from_secs(60);
    while nodes[l].as_ref().unwrap().purged_index() < had + 1 {
        assert!(
            Instant::now() < end,
            "the leader never purged up to the member"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    nodes[l]
        .as_ref()
        .unwrap()
        .snapshot_for_test(second - 1)
        .await;

    // The member comes back empty. A heartbeat finds its log gone: the
    // leader forgets what it had, sends it the whole state, and plans a new
    // stream after it. The member restarts on that snapshot.
    let (d, p, o) = (dirs[f].clone(), ports.clone(), opts.clone());
    let back = tokio::task::block_in_place(move || open_node(&d, id, &p, o));
    // The stream planned before connects now, to a member that is empty. The
    // snapshot waits for it: openraft starts nothing else for a member before
    // the stream it gave up reads no more.
    gate.open();
    let end = Instant::now() + Duration::from_secs(60);
    while back.restart_requested().is_none() {
        assert!(
            Instant::now() < end,
            "the empty member never got a snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = close(back);
    let reopen = || open_node(&dirs[f], id, &ports, opts.clone());
    nodes[f] = Some(tokio::task::block_in_place(&reopen));
    let end = Instant::now() + Duration::from_secs(30);
    while matched_by(nodes[l].as_ref().unwrap(), id).is_none_or(|m| m <= had) {
        assert!(
            Instant::now() < end,
            "the leader never counted the member's snapshot"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Nothing holds the leader's log after `had` for the member any more:
    // the purge passes it.
    nodes[l]
        .as_ref()
        .unwrap()
        .snapshot_and_purge_for_test(had + 10)
        .await;
    let end = Instant::now() + Duration::from_secs(30);
    while nodes[l].as_ref().unwrap().purged_index() < had + 11 {
        assert!(
            Instant::now() < end,
            "the purge never passed what the member had"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let more = propose_all(nodes[l].as_ref().unwrap(), &entries[2 * N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied_restarting(&mut nodes, f, &reopen, more));
    tokio::task::block_in_place(|| converge(nodes, 3 * N, "stale-stream"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A leader on its way out (the binary's SIGTERM) hands leadership to a live
/// peer: another node leads well within the election timeout (1 s — an
/// election after the leader stops takes at least that), never the member that
/// stopped answering, and the cluster goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_on_its_way_out_hands_leadership_to_a_live_peer() {
    let _one = serial().await;
    log_init();
    const N: u64 = 100;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("handoff")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));

    // The follower with the higher id stops, caught up: its matched index
    // ties the live one's, so only its silence tells them apart.
    let followers: Vec<usize> = (0..3).filter(|i| *i != l).collect();
    let (live, gone) = (followers[0], followers[1]);
    let _ = close(nodes[gone].take().unwrap());
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let t0 = Instant::now();
    let to = nodes[l]
        .as_ref()
        .unwrap()
        .hand_off_leadership(Duration::from_secs(3))
        .await;
    let took = t0.elapsed();
    assert_eq!(to, Some(live as u64 + 1), "handed to the live follower");
    assert!(
        took < Duration::from_millis(800),
        "a transfer, not an election timeout: {took:?}"
    );
    assert_eq!(tokio::task::block_in_place(|| leader_of(&nodes)), live);
    // The old leader, now following, has nothing left to hand.
    assert_eq!(
        nodes[l]
            .as_ref()
            .unwrap()
            .hand_off_leadership(Duration::from_secs(3))
            .await,
        None
    );

    let last = propose_all(nodes[live].as_ref().unwrap(), &entries[N as usize..]).await;
    let id = gone as u64 + 1;
    let (d, p) = (dirs[gone].clone(), ports.clone());
    nodes[gone] = Some(tokio::task::block_in_place(move || {
        open_node(&d, id, &p, test_opts())
    }));
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, 2 * N, "handoff"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// With a preferred leader (group 0 prefers node 1,
/// [`ClusterConfig::for_group`]), the preferred node that handed leadership
/// away on its way out is not handed it back while it drains: that would end
/// in an election when it exits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_handed_off_is_not_handed_leadership_back() {
    let _one = serial().await;
    log_init();
    const N: u64 = 100;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("handback")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = tokio::task::block_in_place(|| {
        open_all_in(&dirs, &opts, |id| {
            cluster_config(&ports, id).for_group(0).expect("group 0")
        })
    });
    let end = Instant::now() + Duration::from_secs(30);
    while tokio::task::block_in_place(|| leader_of(&nodes)) != 0 {
        assert!(Instant::now() < end, "node 1, the preferred one, never led");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    propose_all(nodes[0].as_ref().unwrap(), &entries[..N as usize]).await;

    let to = nodes[0]
        .as_ref()
        .unwrap()
        .hand_off_leadership(Duration::from_secs(3))
        .await
        .expect("node 1 hands off");
    let new = to as usize - 1;
    // The new leader checks its preference every 500 ms: without the hold it
    // hands node 1 its leadership back at the first check.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(
        tokio::task::block_in_place(|| leader_of(&nodes)),
        new,
        "node {to} still leads"
    );
    let last = propose_all(nodes[new].as_ref().unwrap(), &entries[N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, 2 * N, "handback"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

// ---------------------------------------------------------------------------
// Whole nodes: the facade (batcher, client offload) over openraft
// ---------------------------------------------------------------------------

use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::Rsm;

/// A whole cluster node over `dir`: the facade with its batcher, the
/// openraft replicator of `cluster`, `opts`.
fn open_facade(dir: &Path, cluster: ClusterConfig, opts: RaftOpts) -> RaftFacade {
    open_facade_raising(dir, cluster, opts, 0)
}

/// [`open_facade`], whose leader raises the catalogue version every
/// `version_every_ms` (0: never) once every member reads it.
fn open_facade_raising(
    dir: &Path,
    cluster: ClusterConfig,
    opts: RaftOpts,
    version_every_ms: u64,
) -> RaftFacade {
    let ctx = crate::rsm::facade::RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    };
    let batcher = crate::rsm::batcher::BatcherConfig {
        maintenance_every_ms: 0,
        // The cluster stays at the baseline catalogue version: these tests add
        // learners that are not running (the config entry is what they
        // exercise), and above the baseline a leader first asks a learner
        // what it reads (D20) — `cluster_version.rs` and
        // `every_member_says_what_it_reads_and_one_that_reads_less_is_refused`
        // cover that. A test of what needs a newer version raises it.
        cluster_version_every_ms: version_every_ms,
        ..crate::rsm::batcher::BatcherConfig::from_env()
    };
    let id = cluster.node_id;
    RaftFacade::open_cluster_node_for_test(&ctx, batcher, cluster, opts)
        .unwrap_or_else(|e| panic!("open facade {id}: {e}"))
}

/// Open every facade at once (each waits for a leader, which needs a quorum).
async fn open_facades(
    dirs: &[PathBuf],
    opts: &[RaftOpts],
    cluster: impl Fn(u64) -> ClusterConfig,
) -> Vec<Option<Arc<RaftFacade>>> {
    let mut hs = Vec::new();
    for (i, d) in dirs.iter().enumerate() {
        let (d, c, o) = (d.clone(), cluster(i as u64 + 1), opts[i].clone());
        hs.push(tokio::task::spawn_blocking(move || open_facade(&d, c, o)));
    }
    let mut out = Vec::new();
    for h in hs {
        out.push(Some(Arc::new(h.await.expect("open task"))));
    }
    out
}

/// The index of the one facade whose node leads (I13: ready), waiting for it.
async fn facade_leader(nodes: &[Option<Arc<RaftFacade>>]) -> usize {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let leaders: Vec<usize> = nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| n.as_ref().is_some_and(|f| f.health().role == "leader"))
            .map(|(i, _)| i)
            .collect();
        if leaders.len() == 1 {
            return leaders[0];
        }
        assert!(Instant::now() < end, "no single ready leader within 30 s");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn close_facade(f: Arc<RaftFacade>) {
    let end = Instant::now() + Duration::from_secs(10);
    let mut f = f;
    loop {
        match Arc::try_unwrap(f) {
            Ok(f) => return f.shutdown().await,
            Err(still) => {
                assert!(Instant::now() < end, "a facade is still shared at close");
                f = still;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

fn push_body(n: u64) -> Vec<u8> {
    format!(
        "{{\"items\":[{{\"queue\":\"handoff\",\"partition\":\"p{}\",\"payload\":{{\"n\":{n}}}}}]}}",
        n % 4
    )
    .into_bytes()
}

/// The pushes numbered `0..total` were all answered: each is in the queue
/// [`push_body`] writes to, once.
async fn assert_each_push_is_there_once(nodes: &[Option<Arc<RaftFacade>>], total: u64) {
    use crate::rsm::facade::{Deadline, PopOptions, PopReq, ReqCtx};
    let leader = nodes[facade_leader(nodes).await].clone().expect("open");
    let ctx = || {
        ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_secs(10)),
        )
    };
    let read = PopReq {
        queue: "handoff".into(),
        group: None,
        batch: 1000,
        auto_ack: true,
        wait: false,
        timeout_ms: 1000,
        options: PopOptions {
            max_parts: 16,
            ..Default::default()
        },
    };
    let mut times = vec![0u32; total as usize];
    let (mut got, mut empty) = (0, 0);
    let end = Instant::now() + Duration::from_secs(60);
    // To the end, and a little longer: one written twice comes last.
    while empty < 10 && Instant::now() < end {
        let out = until_answered(ctx(), |cx| leader.pop_wildcard(cx, read.clone()))
            .await
            .expect("pop");
        if out.empty {
            empty += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        empty = 0;
        let v: serde_json::Value = serde_json::from_str(&out.body).expect("pop body");
        for m in v["messages"].as_array().into_iter().flatten() {
            times[m["data"]["n"].as_u64().expect("a push of the test") as usize] += 1;
            got += 1;
        }
    }
    let wrong: Vec<_> = times.iter().enumerate().filter(|(_, n)| **n != 1).collect();
    assert!(
        wrong.is_empty(),
        "{total} pushes answered, {got} messages read; not there once (number, times): {wrong:?}"
    );
}

/// A request in flight while leadership moves (the preferred-leader step, the
/// quorum-loss step-down and the SIGTERM hand-off all transfer it) gets its
/// answer — or a retry the facade takes to the new leader — within about the
/// transfer, never by waiting out its deadline. Clients push on every node
/// (a follower offloads its commands to the leader over `/raft/v1/submit`)
/// while leadership is handed around three times.
///
/// The hang this pins: a node that stopped leading kept every command that
/// reached its batcher afterwards (a follower still forwarding to it, a local
/// command already past the role check), and every command queued at the
/// step-down, until it led again — each caller waited out its whole deadline
/// (Jepsen P8 smokes: KV puts 10 s, a push 5 s whose entry had committed).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_request_in_flight_across_a_leader_transfer_is_answered_quickly() {
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("transfer")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
    facade_leader(&nodes).await;

    const DEADLINE: Duration = Duration::from_secs(10);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seq = Arc::new(AtomicU64::new(0));
    let mut clients = Vec::new();
    for node in nodes.iter().flatten() {
        for _ in 0..4 {
            let (node, stop, seq) = (node.clone(), stop.clone(), seq.clone());
            clients.push(tokio::spawn(async move {
                let mut worst = Duration::ZERO;
                let (mut ok, mut failed) = (0u64, Vec::new());
                while !stop.load(Ordering::Relaxed) {
                    let n = seq.fetch_add(1, Ordering::Relaxed);
                    let ctx = crate::rsm::facade::ReqCtx::new(
                        crate::config::DEFAULT_TENANT,
                        crate::rsm::facade::Deadline::after(DEADLINE),
                    );
                    let t0 = Instant::now();
                    let r = node
                        .push(ctx, crate::rsm::facade::PushReq { raw: push_body(n) })
                        .await;
                    worst = worst.max(t0.elapsed());
                    match r {
                        Ok(_) => ok += 1,
                        Err(e) => failed.push((t0.elapsed(), e.to_string())),
                    }
                }
                (worst, ok, failed)
            }));
        }
    }

    // Leadership moves three times while the clients push.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for _ in 0..3 {
        let l = facade_leader(&nodes).await;
        let to = ((l + 1) % 3) as u64 + 1;
        let repl = nodes[l].as_ref().unwrap().repl_for_test();
        crate::rsm::replicator::Replicator::transfer_leadership(
            &*repl,
            Some(to),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("transfer");
        drop(repl);
        let end = Instant::now() + Duration::from_secs(10);
        while facade_leader(&nodes).await != to as usize - 1 {
            assert!(Instant::now() < end, "node {to} never took over");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;
    }
    stop.store(true, Ordering::Relaxed);

    let mut worst = Duration::ZERO;
    let (mut ok, mut failed) = (0u64, Vec::new());
    for c in clients {
        let (w, o, f) = c.await.expect("client");
        worst = worst.max(w);
        ok += o;
        failed.extend(f);
    }
    eprintln!("pushes answered: {ok}; the slowest across three transfers: {worst:?}");
    assert!(ok > 100, "the clients pushed ({ok} answered)");
    assert!(
        worst < Duration::from_secs(3),
        "a push waited {worst:?} across a leader transfer (deadline {DEADLINE:?}); failures: {failed:?}"
    );
    assert!(
        failed.is_empty(),
        "every push is answered (a retry is taken to the new leader): {failed:?}"
    );
    assert_each_push_is_there_once(&nodes, ok).await;
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Routing across a cluster (PLAN_ROUTING.md §12): pushes made on every node,
/// while leadership moves, reach a reading queue once each, every match and
/// nothing else; and a dead letter acked on a follower keeps its headers, which
/// travel after the forwarded command (`facade/remote.rs`, `QDH1`).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn routing_holds_across_nodes_and_a_leader_transfer() {
    use crate::rsm::facade::{
        AckReq, ApiReq, Deadline, PopOptions, PopReq, PushReq, ReqCtx, RsmError,
    };
    use serde_json::{json, Value};
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("routing")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut hs = Vec::new();
    for (i, d) in dirs.iter().enumerate() {
        let (d, c, o) = (
            d.clone(),
            cluster_config(&ports, i as u64 + 1),
            opts[i].clone(),
        );
        hs.push(tokio::task::spawn_blocking(move || {
            open_facade_raising(&d, c, o, 50)
        }));
    }
    let mut nodes = Vec::new();
    for h in hs {
        nodes.push(Some(Arc::new(h.await.expect("open task"))));
    }
    let ctx = || {
        ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_secs(10)),
        )
    };
    let push = |f: Arc<RaftFacade>, items: Value| async move {
        f.push(
            ctx(),
            PushReq {
                raw: json!({ "items": items }).to_string().into_bytes(),
            },
        )
        .await
    };
    let api = |f: Arc<RaftFacade>,
               method: &'static str,
               path: String,
               query: Option<String>,
               body: Value| async move {
        let req = ApiReq {
            method: method.into(),
            path,
            query,
            body: if body.is_null() {
                Vec::new()
            } else {
                body.to_string().into_bytes()
            },
        };
        match api_until_answered(&*f, ctx(), req).await {
            Ok(o) => (
                o.status,
                serde_json::from_str(&o.body).unwrap_or(Value::String(o.body)),
            ),
            Err(e) => (500, json!({ "error": e.to_string() })),
        }
    };

    // Every node reads catalogue version 8 (a write runs the leader's cycle,
    // which raises it once every member says it reads it).
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        if nodes
            .iter()
            .flatten()
            .all(|f| f.cluster_allows(crate::rsm::effect::VERSION_8))
        {
            break;
        }
        assert!(Instant::now() < end, "the cluster never reached version 8");
        let l = facade_leader(&nodes).await;
        let _ = push(
            nodes[l].clone().unwrap(),
            json!([{ "queue": "warmup", "payload": {} }]),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let l = facade_leader(&nodes).await;
    let leader = nodes[l].clone().unwrap();
    let (s, v) = api(
        leader.clone(),
        "POST",
        "/api/v1/configure".into(),
        None,
        json!({"queue": "orders", "options": {}}),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let (s, v) = api(
        leader.clone(),
        "POST",
        "/api/v1/configure".into(),
        None,
        json!({"queue": "orders-it", "options": {"from": "orders", "where": "data.country = 'IT'"}}),
    )
    .await;
    assert_eq!(s, 200, "{v}");

    // Every node pushes, ten messages a round, half of them Italian; leadership
    // moves between the rounds. A push that fails is sent again, the same
    // transaction ids: the dedup window makes that safe.
    let mut want = std::collections::BTreeSet::new();
    for round in 0..3u64 {
        for (n, node) in nodes.iter().flatten().enumerate() {
            let items: Vec<Value> = (0..10u64)
                .map(|i| {
                    let txn = format!("r{round}-n{n}-{i}");
                    let country = if i % 2 == 0 { "IT" } else { "FR" };
                    if country == "IT" {
                        want.insert(txn.clone());
                    }
                    json!({"queue": "orders", "partition": format!("c{}", i % 3),
                           "transactionId": txn, "payload": {"country": country, "i": i}})
                })
                .collect();
            let mut tries = 0;
            loop {
                match push(node.clone(), Value::Array(items.clone())).await {
                    Ok(_) => break,
                    Err(
                        RsmError::Retry { .. }
                        | RsmError::NoLeader
                        | RsmError::Timeout
                        | RsmError::InDoubt,
                    ) if tries < 50 => {
                        tries += 1;
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(e) => panic!("push on node {n}: {e}"),
                }
            }
        }
        let l = facade_leader(&nodes).await;
        let to = ((l + 1) % 3) as u64 + 1;
        let repl = nodes[l].as_ref().unwrap().repl_for_test();
        crate::rsm::replicator::Replicator::transfer_leadership(
            &*repl,
            Some(to),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("transfer");
        drop(repl);
        let end = Instant::now() + Duration::from_secs(10);
        while facade_leader(&nodes).await != to as usize - 1 {
            assert!(Instant::now() < end, "node {to} never took over");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // The reading queue holds every Italian order once, and nothing else.
    drop(leader);
    let l = facade_leader(&nodes).await;
    let leader = nodes[l].clone().unwrap();
    let mut got: Vec<String> = Vec::new();
    let read = PopReq {
        queue: "orders-it".into(),
        group: None,
        batch: 100,
        auto_ack: true,
        wait: false,
        timeout_ms: 1000,
        options: PopOptions {
            max_parts: 16,
            ..Default::default()
        },
    };
    let end = Instant::now() + Duration::from_secs(60);
    while got.len() < want.len() {
        assert!(
            Instant::now() < end,
            "the reader got {} of {}",
            got.len(),
            want.len()
        );
        let out = until_answered(ctx(), |cx| leader.pop_wildcard(cx, read.clone()))
            .await
            .expect("pop");
        if out.empty {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        let v: Value = serde_json::from_str(&out.body).expect("pop body");
        for m in v["messages"].as_array().into_iter().flatten() {
            assert_eq!(m["data"]["country"], "IT", "{m}");
            got.push(m["transactionId"].as_str().unwrap().to_string());
        }
    }
    let unique: std::collections::BTreeSet<String> = got.iter().cloned().collect();
    assert_eq!(unique.len(), got.len(), "a message came twice: {got:?}");
    assert_eq!(unique, want);

    // A dead letter acked on a follower keeps its headers.
    let (s, v) = api(
        leader.clone(),
        "POST",
        "/api/v1/configure".into(),
        None,
        json!({"queue": "jobs", "options": {"deadLetterQueue": true, "retryLimit": 0}}),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    let job = json!([{"queue": "jobs", "partition": "p", "transactionId": "j1",
        "payload": {"n": 1}, "headers": {"type": "job"}}]);
    until_answered(ctx(), |_| push(leader.clone(), job.clone()))
        .await
        .expect("push");
    let f = (l + 1) % 3;
    let follower = nodes[f].clone().unwrap();
    let take = PopReq {
        queue: "jobs".into(),
        group: None,
        batch: 10,
        auto_ack: false,
        wait: false,
        timeout_ms: 1000,
        options: PopOptions {
            max_parts: 4,
            ..Default::default()
        },
    };
    let end = Instant::now() + Duration::from_secs(60);
    let m = loop {
        let out = until_answered(ctx(), |cx| follower.pop_wildcard(cx, take.clone()))
            .await
            .expect("pop on a follower");
        if !out.empty {
            let v: Value = serde_json::from_str(&out.body).expect("pop body");
            break v["messages"][0].clone();
        }
        assert!(Instant::now() < end, "the follower never popped the job");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let ack = AckReq {
        queue: None,
        group: "__QUEUE_MODE__".into(),
        raw: json!({"acknowledgments": [{"transactionId": "j1", "partitionId": m["partitionId"],
            "leaseId": m["leaseId"], "status": "dlq", "error": "poison"}],
            "consumerGroup": "__QUEUE_MODE__"})
        .to_string()
        .into_bytes(),
    };
    until_answered(ctx(), |cx| follower.ack(cx, ack.clone()))
        .await
        .expect("ack on a follower");
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let (_, d) = api(
            leader.clone(),
            "GET",
            "/api/v1/dlq".into(),
            Some("queue=jobs".into()),
            Value::Null,
        )
        .await;
        if let Some(row) = d["messages"].as_array().and_then(|a| a.first()) {
            assert_eq!(row["headers"], json!({"type": "job"}), "{d}");
            break;
        }
        assert!(Instant::now() < end, "no dead letter: {d}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    drop((leader, follower));
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// `POST /api/v1/feed` is read from followers, so its readers cost the leader
/// nothing: the leader of the tenant's group answers 421 and names the two
/// followers, and a follower answers the pushes in log order once it has
/// applied them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_feed_is_served_by_followers_and_refused_by_the_leader() {
    use crate::rsm::facade::{ApiReq, Deadline, PushReq, ReqCtx};
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("feed")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
    let l = facade_leader(&nodes).await;
    let ctx = || {
        ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_secs(10)),
        )
    };
    let leader = nodes[l].clone().expect("leader");
    for n in 0..5u64 {
        until_answered(ctx(), |cx| leader.push(cx, PushReq { raw: push_body(n) }))
            .await
            .expect("push");
    }
    let feed = |f: Arc<RaftFacade>, body: serde_json::Value| async move {
        let req = ApiReq {
            method: "POST".into(),
            path: "/api/v1/feed".into(),
            query: None,
            body: body.to_string().into_bytes(),
        };
        let out = api_until_answered(&*f, ctx(), req).await.expect("feed");
        let v: serde_json::Value = serde_json::from_str(&out.body).expect("json");
        (out.status, v)
    };

    let (status, v) = feed(leader.clone(), serde_json::json!({"from": "earliest"})).await;
    assert_eq!(status, 421, "{v}");
    assert_eq!(v["code"], "feed_on_leader", "{v}");
    assert_eq!(v["followers"].as_array().map(Vec::len), Some(2), "{v}");

    let follower = nodes[(l + 1) % 3].clone().expect("follower");
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let (status, v) = feed(follower.clone(), serde_json::json!({"from": "earliest"})).await;
        assert_eq!(status, 200, "{v}");
        let ns: Vec<u64> = v["entries"]
            .as_array()
            .expect("entries")
            .iter()
            .map(|e| e["payload"]["n"].as_u64().expect("n"))
            .collect();
        if ns.len() == 5 {
            assert_eq!(ns, vec![0, 1, 2, 3, 4], "{v}");
            break;
        }
        assert!(
            Instant::now() < end,
            "the follower never applied the pushes: {v}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop((leader, follower));
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A caller that cannot reach the followers (anything behind the proxy, which
/// talks to one node) asks to be relayed (`x-queen-feed-relay`): the leader's
/// router hands the read to a follower over HTTP and passes the follower's
/// answer back. The relay names the tenant the LEADER resolved, never the one
/// the caller sent: on a router with tenancy off, a caller's tenant header is
/// replaced by the default tenant, and the follower serves that tenant's feed
/// (a relay that carried the caller's header would be refused there,
/// `tenant_unverified`). Without the header the leader still answers 421.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_feed_read_that_asks_is_relayed_by_the_leader_to_a_follower() {
    use crate::rsm::facade::{Deadline, PushReq, ReqCtx};
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("feed-relay")).collect();
    let raft = free_ports(3);
    let http = free_ports(3);
    // The harness's members answer no HTTP (`127.0.0.1:1`); these do, below.
    let cluster = |id: u64| {
        let peers = raft
            .iter()
            .zip(&http)
            .enumerate()
            .map(|(i, (r, h))| format!("{}=127.0.0.1:{r}/127.0.0.1:{h}", i + 1))
            .collect::<Vec<_>>()
            .join(",");
        ClusterConfig::parse(
            id,
            &peers,
            Some(&format!("127.0.0.1:{}", raft[id as usize - 1])),
            None,
        )
        .expect("cluster config")
    };
    let nodes = open_facades(&dirs, &vec![test_opts(); 3], cluster).await;
    let l = facade_leader(&nodes).await;
    let leader = nodes[l].clone().expect("leader");
    for n in 0..5u64 {
        let cx = ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_secs(10)),
        );
        until_answered(cx, |cx| leader.push(cx, PushReq { raw: push_body(n) }))
            .await
            .expect("push");
    }

    let cfg_dir = scratch("feed-relay-cfg");
    std::env::set_var("QUEEN_RAFT_DIR", cfg_dir.display().to_string());
    let cfg = crate::config::load();
    let auth = || {
        crate::auth::Authenticator::new(crate::config::AuthConfig {
            enabled: false,
            report_only: false,
            algorithm: "HS256".into(),
            secret: String::new(),
            public_key: String::new(),
            jwks_url: String::new(),
            jwks_refresh_interval_seconds: 3600,
            jwks_request_timeout_ms: 5000,
            issuer: String::new(),
            audience: String::new(),
            clock_skew_seconds: 30,
            skip_paths: Vec::new(),
            roles_claim: "role".into(),
            roles_array_claim: "roles".into(),
            role_admin: "admin".into(),
            role_read_write: "read-write".into(),
            role_read_only: "read-only".into(),
            role_write_only: "write-only".into(),
        })
    };
    // Each follower serves its router on its HTTP address, tenancy off: a
    // broker's PORT behind the single binary's proxy.
    let mut servers = Vec::new();
    for (i, node) in nodes.iter().enumerate() {
        if i == l {
            continue;
        }
        let rsm: Arc<dyn Rsm> = node.clone().expect("follower");
        let state = crate::handlers::raft::build_raft_state_with(&cfg, Some(rsm)).expect("state");
        let router = crate::handlers::raft::build_raft_router(state, auth(), false);
        let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{}", http[i]))
            .await
            .expect("bind");
        // Shut down gracefully at the end: the relay's pooled connections stay
        // open otherwise, and their tasks hold the facade past its close.
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = stopped.await;
                })
                .await;
        });
        servers.push((stop, task));
    }
    let rsm: Arc<dyn Rsm> = leader.clone();
    let state = crate::handlers::raft::build_raft_state_with(&cfg, Some(rsm)).expect("state");
    let router = crate::handlers::raft::build_raft_router(state, auth(), false);
    let call = |relay: bool, tenant: Option<&'static str>| {
        let router = router.clone();
        async move {
            let mut req = Request::builder()
                .method(Method::POST)
                .uri("/api/v1/feed")
                .header("content-type", "application/json");
            if relay {
                req = req.header(crate::handlers::raft::FEED_RELAY_HEADER, "1");
            }
            if let Some(t) = tenant {
                req = req.header(crate::config::TENANT_HEADER, t);
            }
            let req = req
                .body(axum::body::Body::from(r#"{"from":"earliest"}"#))
                .expect("request");
            let resp = router.oneshot(req).await.expect("answer");
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .expect("body");
            let v: serde_json::Value =
                serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
            (status, v)
        }
    };

    let (s, v) = call(false, None).await;
    assert_eq!(s, StatusCode::MISDIRECTED_REQUEST, "{v}");
    assert_eq!(v["code"], "feed_on_leader", "{v}");

    for tenant in [None, Some("00000000-0000-0000-0000-000000000042")] {
        let end = Instant::now() + Duration::from_secs(60);
        loop {
            let (s, v) = call(true, tenant).await;
            assert_eq!(s, StatusCode::OK, "relayed, tenant header {tenant:?}: {v}");
            let ns: Vec<u64> = v["entries"]
                .as_array()
                .expect("entries")
                .iter()
                .map(|e| e["payload"]["n"].as_u64().expect("n"))
                .collect();
            if ns.len() == 5 {
                assert_eq!(ns, vec![0, 1, 2, 3, 4], "{v}");
                break;
            }
            assert!(
                Instant::now() < end,
                "the followers never served the pushes: {v}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    for (stop, task) in servers {
        let _ = stop.send(());
        let _ = tokio::time::timeout(Duration::from_secs(10), task).await;
    }
    drop((leader, router));
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
    let _ = std::fs::remove_dir_all(cfg_dir);
}

/// A call that entered behind the proxy (its router has tenancy on and asks
/// for no token: the proxy checked the caller and took the credential off)
/// and that another node serves is served there, by a PORT that does ask for
/// tokens, for the caller's tenant: the stream claim a follower hands to the
/// leader, the feed read the leader hands to a follower. A client that sends
/// the same calls to a PORT needs its token, and its token goes with them.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_call_from_behind_the_proxy_passes_a_port_that_asks_for_tokens() {
    use crate::config::{AuthConfig, DEFAULT_TENANT, TENANT_HEADER};
    use crate::handlers::raft::{build_raft_router, build_raft_state_with, FEED_RELAY_HEADER};
    use crate::rsm::facade::{ApiReq, Deadline, PushReq, ReqCtx};
    use axum::http::{Method, Request, StatusCode};
    use serde_json::{json, Value};
    use tower::ServiceExt;

    const ACME: &str = "00000000-0000-0000-0000-000000000042";
    crate::peerclient::test_token();
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("behind-proxy")).collect();
    let (raft, http) = (free_ports(3), free_ports(3));
    let cluster = |id: u64| {
        let peers = (0..3)
            .map(|i| format!("{}=127.0.0.1:{}/127.0.0.1:{}", i + 1, raft[i], http[i]))
            .collect::<Vec<_>>()
            .join(",");
        let me = format!("127.0.0.1:{}", raft[id as usize - 1]);
        ClusterConfig::parse(id, &peers, Some(&me), None).expect("cluster config")
    };
    let nodes = open_facades(&dirs, &vec![test_opts(); 3], cluster).await;
    let l = facade_leader(&nodes).await;
    let f = (l + 1) % 3;
    let leader = nodes[l].clone().expect("leader");
    let cx = |tenant: &str| ReqCtx::new(tenant, Deadline::after(Duration::from_secs(10)));
    let ask = |tenant: &'static str, path: &str, body: Value| {
        let req = ApiReq {
            method: "POST".into(),
            path: path.into(),
            query: None,
            body: body.to_string().into_bytes(),
        };
        let leader = leader.clone();
        async move {
            let out = api_until_answered(&*leader, cx(tenant), req).await;
            let out = out.expect("an answer");
            assert_eq!(out.status, 200, "{}", out.body);
            serde_json::from_str::<Value>(&out.body).expect("json")
        }
    };
    // A stream of each tenant, on a queue of its own five messages.
    let grant = json!({"tenant": ACME, "kind": "streams", "enabled": true});
    ask(DEFAULT_TENANT, "/api/v1/resources/quota", grant).await;
    let mut claims = Vec::new();
    for tenant in [ACME, DEFAULT_TENANT] {
        for n in 0..5u64 {
            until_answered(cx(tenant), |cx| {
                leader.push(cx, PushReq { raw: push_body(n) })
            })
            .await
            .expect("push");
        }
        let stream = json!({"name": "s", "source_queue": "handoff", "config_hash": "h"});
        let v = ask(tenant, "/streams/v1/queries", stream).await;
        claims.push(json!({"query_id": v["query_id"], "partition_ids": ["999999"]}).to_string());
    }

    let cfg_dir = scratch("behind-proxy-cfg");
    std::env::set_var("QUEEN_RAFT_DIR", cfg_dir.display().to_string());
    let cfg = crate::config::load();
    let router = |i: usize, behind_the_proxy: bool| {
        let rsm: Arc<dyn Rsm> = nodes[i].clone().expect("node");
        let auth = crate::auth::Authenticator::new(AuthConfig {
            enabled: !behind_the_proxy,
            secret: "secret".into(),
            ..cfg.auth.clone()
        });
        let state = build_raft_state_with(&cfg, Some(rsm)).expect("state");
        build_raft_router(state, auth, behind_the_proxy)
    };
    let mut ports = Vec::new();
    for (i, port) in http.iter().enumerate() {
        let at = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}")).await;
        let (at, app) = (at.expect("bind"), router(i, false));
        // Closed in order at the end: a connection the relay keeps open would
        // hold the facade past its close.
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = axum::serve(at, app)
                .with_graceful_shutdown(async move {
                    let _ = stopped.await;
                })
                .await;
        });
        ports.push((stop, task));
    }
    // Asked again while the answer is "retry": a leader hands out leases once
    // a majority heard from it.
    async fn post(
        app: axum::Router,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (StatusCode, Value) {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let mut req = Request::builder().method(Method::POST).uri(path);
            req = req.header("content-type", "application/json");
            for (k, v) in headers {
                req = req.header(*k, *v);
            }
            let req = req.body(axum::body::Body::from(body.to_string()));
            let resp = app.clone().oneshot(req.expect("request")).await;
            let resp = resp.expect("answer");
            let status = resp.status();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await;
            let v: Value = serde_json::from_slice(&body.expect("body")).unwrap_or_default();
            if status != StatusCode::SERVICE_UNAVAILABLE || Instant::now() > end {
                return (status, v);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    const CLAIM: &str = "/streams/v1/claim";
    const FEED: &str = "/api/v1/feed";
    const FROM_THE_START: &str = r#"{"from":"earliest"}"#;

    // Behind the proxy of a follower: the leader answers, for ACME.
    let acme = (TENANT_HEADER, ACME);
    let (s, v) = post(router(f, true), CLAIM, &[acme], &claims[0]).await;
    assert_eq!((s, &v["success"]), (StatusCode::OK, &json!(true)), "{v}");
    assert_eq!(v["partitions"][0]["status"], "missing", "{v}");
    // Behind the proxy of the leader: a follower answers, for ACME.
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let relayed = [acme, (FEED_RELAY_HEADER, "1")];
        let (s, v) = post(router(l, true), FEED, &relayed, FROM_THE_START).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        if v["entries"].as_array().map(Vec::len) == Some(5) {
            break;
        }
        assert!(Instant::now() < end, "never ACME's five messages: {v}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // A client of a PORT, with its token or without.
    let sign = |secret: &str| {
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &json!({"sub": "apps", "role": "read-write"}),
            &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
        );
        format!("Bearer {}", token.expect("sign"))
    };
    let (good, foreign) = (sign("secret"), sign("another secret"));
    let mark = (crate::peerclient::FWD_HEADER, "1");
    for (headers, want) in [
        (vec![("authorization", good.as_str())], StatusCode::OK),
        (
            vec![("authorization", foreign.as_str())],
            StatusCode::UNAUTHORIZED,
        ),
        (vec![], StatusCode::UNAUTHORIZED),
        (vec![mark, acme], StatusCode::UNAUTHORIZED),
    ] {
        for node in [f, l] {
            let (s, v) = post(router(node, false), CLAIM, &headers, &claims[1]).await;
            assert_eq!(s, want, "node {node}, {headers:?}: {v}");
        }
        let (s, v) = post(router(f, false), FEED, &headers, FROM_THE_START).await;
        assert_eq!(s, want, "{headers:?}: {v}");
    }

    for (stop, task) in ports {
        let _ = stop.send(());
        let _ = tokio::time::timeout(Duration::from_secs(10), task).await;
    }
    drop(leader);
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
    let _ = std::fs::remove_dir_all(cfg_dir);
}

/// A node behind where a pop's answer last came too late sends no pop to the
/// leader until it has applied that far: its callers' pops fail without taking
/// a lease, and the partition stays for consumers of nodes that can deliver it.
/// (Jepsen P12 W5: a follower with a slow disk took one partition, released it
/// at its callers' deadline and took it again first, over and over.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_behind_its_last_late_answer_takes_no_lease() {
    use crate::rsm::facade::{Deadline, PopOptions, PopReq, PushReq, ReqCtx, RsmError};
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("popgate")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
    let l = facade_leader(&nodes).await;
    let leader = nodes[l].clone().expect("leader");
    let follower = nodes[(l + 1) % 3].clone().expect("follower");
    let ctx = |ms: u64| {
        ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_millis(ms)),
        )
    };
    let pop = |wait: bool| PopReq {
        queue: "gate".into(),
        group: Some("g".into()),
        batch: 1,
        auto_ack: false,
        wait,
        timeout_ms: 300,
        options: PopOptions {
            lease_seconds: 30,
            subscription_mode: "all".into(),
            ..PopOptions::default()
        },
    };
    let raw = br#"{"items":[{"queue":"gate","partition":"p","payload":{"n":1}}]}"#;
    until_answered(ctx(5_000), |cx| {
        leader.push(cx, PushReq { raw: raw.to_vec() })
    })
    .await
    .expect("push");
    let t0 = Instant::now();
    follower.hold_pops_until_for_test(u64::MAX / 2);
    let r = follower.pop_wildcard(ctx(300), pop(true)).await;
    assert!(
        matches!(r, Err(RsmError::Timeout)),
        "a node that cannot catch up in time answers a timeout: {r:?}"
    );
    assert!(t0.elapsed() < Duration::from_secs(2), "within its deadline");

    // No lease was taken: a consumer of the leader gets the message at once,
    // on its first delivery.
    let out = until_answered(ctx(5_000), |cx| leader.pop_wildcard(cx, pop(false)))
        .await
        .expect("pop");
    assert!(!out.empty, "the message is still there: {}", out.body);
    assert!(
        out.body.contains("\"deliveryAttempt\":1"),
        "delivered for the first time: {}",
        out.body
    );
    drop((leader, follower));
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// `/health` on a node that lost its quorum (F8 in `test/recovery`). With two
/// of three nodes gone the survivor cannot commit, yet it keeps the id of the
/// last leader it knew and its apply lag is 0: it answered `200 healthy` for
/// as long as it ran, so a readiness probe kept sending it clients whose
/// requests waited out their deadlines. A node is ready only while the leader
/// it follows (itself, when it leads) heard from a majority within the
/// window, and ready again once a majority is back. Both survivors are
/// covered: one that did not lead when the others stopped, and the leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_node_without_its_quorum_stops_reporting_ready() {
    const LAG_MS: u64 = 2_000;
    const QUORUM_MS: u64 = 2_000;
    let _one = serial().await;
    log_init();
    let ready = |f: &RaftFacade| f.health().ready(LAG_MS, QUORUM_MS);
    async fn until(what: &str, secs: u64, mut ok: impl FnMut() -> bool) {
        let end = Instant::now() + Duration::from_secs(secs);
        while !ok() {
            assert!(Instant::now() < end, "{what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    for survivor_leads in [false, true] {
        let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("health")).collect();
        let ports = free_ports(3);
        let opts = vec![test_opts(); 3];
        let mut nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
        let l = facade_leader(&nodes).await;
        until("not every node of a whole cluster became ready", 20, || {
            nodes.iter().flatten().all(|f| ready(f))
        })
        .await;

        let s = if survivor_leads { l } else { (l + 1) % 3 };
        let stopped: Vec<usize> = (0..3).filter(|i| *i != s).collect();
        for i in &stopped {
            close_facade(nodes[*i].take().expect("a running node")).await;
        }
        let survivor = nodes[s].clone().expect("the survivor");
        until("a node without its quorum still reports ready", 20, || {
            !ready(&survivor)
        })
        .await;
        // The window turned off is the rule as it was, which the survivor
        // may well still pass: that was the finding.
        let h = survivor.health();
        assert!(
            h.quorum_ack_ms.is_none_or(|ms| ms > QUORUM_MS),
            "the survivor's quorum figure: {h:?}"
        );

        // One node back makes a majority: the survivor is ready again.
        let i = stopped[0];
        let (d, c) = (dirs[i].clone(), cluster_config(&ports, i as u64 + 1));
        let back = tokio::task::spawn_blocking(move || open_facade(&d, c, test_opts()))
            .await
            .expect("open task");
        nodes[i] = Some(Arc::new(back));
        until("a node with its quorum back is not ready", 30, || {
            ready(&survivor)
        })
        .await;

        drop(survivor);
        for n in nodes.into_iter().flatten() {
            close_facade(n).await;
        }
        for d in dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

// ---------------------------------------------------------------------------
// Membership changes, the single-survivor recovery, the apply skip
// ---------------------------------------------------------------------------

use crate::rsm::replicator::raft::{MembershipStatus, SkipSpec};
use crate::rsm::replicator::{MembershipChange, ReplError};

/// [`open_node_in`], answering the error instead of panicking on it (the
/// store is closed again, so the directory reopens in this process).
fn try_open_node_in(
    dir: &Path,
    id: u64,
    cluster: ClusterConfig,
    opts: RaftOpts,
) -> std::io::Result<RaftReplicator<HeedStore>> {
    let cfg = node_config(dir, id);
    snapshot::apply_pending(dir, cfg.qopts)?;
    let store = Arc::new(
        HeedStore::open(&dir.join("store"), &store_opts())
            .map_err(|e| std::io::Error::other(e.to_string()))?,
    );
    let keep = store.clone();
    match RaftReplicator::open_with(
        store,
        cfg,
        Some(cluster),
        Arc::new(NoWaker),
        Arc::new(SystemClock),
        opts,
        None,
    ) {
        Ok(r) => Ok(r),
        Err(e) => {
            close_store(keep);
            Err(e)
        }
    }
}

fn close_store(store: Arc<HeedStore>) {
    let end = Instant::now() + Duration::from_secs(10);
    let mut s = store;
    loop {
        match Arc::try_unwrap(s) {
            Ok(s) => return s.close(),
            Err(still) => {
                assert!(Instant::now() < end, "the store is still shared");
                s = still;
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

/// Close a node whose apply thread may have stopped on an error.
fn close_stopped(r: RaftReplicator<HeedStore>) {
    let store = r.store_for_test();
    let _ = r.shutdown();
    close_store(store);
}

fn node_addr(ports: &[u16], id: u64) -> String {
    format!("127.0.0.1:{}", ports[id as usize - 1])
}

async fn change(
    r: &RaftReplicator<HeedStore>,
    c: MembershipChange,
) -> Result<MembershipStatus, ReplError> {
    r.admin_change(c, Instant::now() + Duration::from_secs(20))
        .await
}

fn refused_code(r: Result<MembershipStatus, ReplError>) -> String {
    match r {
        Err(ReplError::Refused { code, .. }) => code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Wait until the leader `r` reports member `id` silent.
async fn until_silent(r: &RaftReplicator<HeedStore>, id: u64) {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let st = r.membership_status(deadline()).await;
        if st.members.iter().any(|m| m.node_id == id && !m.live) {
            return;
        }
        assert!(
            Instant::now() < end,
            "member {id} was never reported silent: {st:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A voter whose disk is gone for good is removed — asked on a FOLLOWER,
/// which forwards the change to the leader — after the change that would have
/// cost the quorum is refused; the two left keep writing, and removing it
/// again changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_voter_is_removed_and_the_cluster_keeps_writing() {
    let _one = serial().await;
    log_init();
    const N: u64 = 100;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("remove")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    let (dead, live) = ((l + 1) % 3, (l + 2) % 3);
    let (lid, did, fid) = (l as u64 + 1, dead as u64 + 1, live as u64 + 1);
    let _ = close(nodes[dead].take().unwrap());
    until_silent(nodes[l].as_ref().unwrap(), did).await;

    // Removing the LIVE follower would leave the leader and the dead voter:
    // one live voter of two, no quorum.
    let r = change(
        nodes[l].as_ref().unwrap(),
        MembershipChange::Remove { node: fid },
    )
    .await;
    assert_eq!(refused_code(r), "no_quorum");
    // The dead one goes, asked on the follower.
    let st = change(
        nodes[live].as_ref().unwrap(),
        MembershipChange::Remove { node: did },
    )
    .await
    .expect("remove the dead voter");
    let mut want = vec![lid, fid];
    want.sort_unstable();
    assert_eq!(st.voters, want, "{st:?}");
    assert!(st.members.iter().all(|m| m.node_id != did), "{st:?}");
    assert!(!st.change_in_flight, "{st:?}");
    assert_eq!(st.source, "leader");
    // Again: nothing to do.
    let again = change(
        nodes[l].as_ref().unwrap(),
        MembershipChange::Remove { node: did },
    )
    .await
    .expect("remove again");
    assert_eq!(again.voters, want);

    let last = propose_all(nodes[l].as_ref().unwrap(), &entries[N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));

    // The follower restarts with the SAME peer list, which still names the
    // removed node: the membership in its log wins.
    let _ = close(nodes[live].take().unwrap());
    let (d, p) = (dirs[live].clone(), ports.clone());
    nodes[live] = Some(tokio::task::block_in_place(move || {
        open_node(&d, fid, &p, test_opts())
    }));
    let st = nodes[live]
        .as_ref()
        .unwrap()
        .membership_status(deadline())
        .await;
    assert_eq!(st.voters, want, "{st:?}");
    assert!(st.members.iter().all(|m| m.node_id != did), "{st:?}");
    // Its own membership, not only the leader's view it fetches.
    let own = nodes[live].as_ref().unwrap().membership().await;
    let mut own_voters = own.voters.clone();
    own_voters.sort_unstable();
    assert_eq!(own_voters, want, "{own:?}");
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, 2 * N, "remove"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A new node joins a running cluster: it starts empty with `join` (no
/// initialize of its own), the leader adds it as a learner, it receives a
/// snapshot (the founders purge eagerly) and restarts on it, catches up, and
/// is promoted; the four converge. Promoting before it is a member, or while
/// it holds nothing, is refused; adding it again is a no-op, with other
/// addresses a refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_node_joins_as_a_learner_catches_up_and_is_promoted() {
    let _one = serial().await;
    log_init();
    const N: u64 = 150;
    let entries = workload(SEED, 3 * N);
    let dirs: Vec<PathBuf> = (0..4).map(|_| scratch("join")).collect();
    let ports = free_ports(4);
    let eager = RaftOpts {
        purge_hold: Duration::from_secs(2),
        log_keep: 0,
        purge_batch: 1,
        ..test_opts()
    };
    let founders = |id| cluster_config(&ports[..3], id);
    let mut nodes =
        tokio::task::block_in_place(|| open_all_in(&dirs[..3], &vec![eager.clone(); 3], founders));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let leader = nodes[l].as_ref().unwrap();
    propose_all(leader, &entries[..N as usize]).await;
    let end = Instant::now() + Duration::from_secs(60);
    while leader.purged_index() < 2 {
        assert!(Instant::now() < end, "the leader never purged its log");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Node 4: an empty directory, joining.
    let joiner = RaftOpts {
        join: true,
        ..eager.clone()
    };
    let (d4, c4, j4) = (dirs[3].clone(), cluster_config(&ports, 4), joiner.clone());
    let four = tokio::task::block_in_place(move || open_node_in(&d4, 4, c4, j4));
    let leader = nodes[l].as_ref().unwrap();
    let promote = |force| MembershipChange::Promote {
        nodes: vec![4],
        force,
    };
    assert_eq!(
        refused_code(change(leader, promote(false)).await),
        "not_a_learner"
    );
    let add = MembershipChange::AddLearner {
        node: 4,
        raft: node_addr(&ports, 4),
        http: "127.0.0.1:1".into(),
    };
    let st = change(leader, add.clone()).await.expect("add the learner");
    assert!(st.learners.contains(&4), "{st:?}");
    assert_eq!(
        refused_code(change(leader, promote(false)).await),
        "learner_behind"
    );
    change(leader, add)
        .await
        .expect("adding it again is a no-op");
    let elsewhere = MembershipChange::AddLearner {
        node: 4,
        raft: "127.0.0.1:9".into(),
        http: "127.0.0.1:1".into(),
    };
    assert_eq!(
        refused_code(change(leader, elsewhere).await),
        "address_mismatch"
    );

    // It receives a snapshot, stops to load it, and comes back on it.
    let end = Instant::now() + Duration::from_secs(60);
    while four.restart_requested().is_none() {
        assert!(
            Instant::now() < end,
            "the learner never received a snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = close(four);
    let (d4, c4) = (dirs[3].clone(), cluster_config(&ports, 4));
    nodes.push(Some(tokio::task::block_in_place(move || {
        open_node_in(&d4, 4, c4, joiner)
    })));
    let mid = propose_all(
        nodes[l].as_ref().unwrap(),
        &entries[N as usize..2 * N as usize],
    )
    .await;
    tokio::task::block_in_place(|| wait_applied(&nodes, mid));
    let st = change(nodes[l].as_ref().unwrap(), promote(false))
        .await
        .expect("promote the caught-up learner");
    assert_eq!(st.voters, vec![1, 2, 3, 4], "{st:?}");
    assert!(st.learners.is_empty(), "{st:?}");

    let last = propose_all(nodes[l].as_ref().unwrap(), &entries[2 * N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, 3 * N, "join"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A change whose caller is gone between openraft's two steps still finishes.
/// openraft takes the second step (from the joint configuration to the
/// uniform one) in the future that asked for the change; run inside the
/// request, a caller that went away (the deadline passed, the operator's
/// connection closed, the follower that forwarded the change stopped: a
/// learner restarting to load its snapshot, in a local smoke of 2026-11-13)
/// left the group joint, refusing every later change `in_flight`. Here the
/// promotion is asked with its deadline already passed: the change gets one
/// poll (openraft hands the joint entry to its core), and its caller is
/// answered `timeout`. The group must still end uniform with node 2 a voter,
/// take the next change, and commit with both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_whose_caller_is_gone_between_its_two_steps_still_finishes() {
    let _one = serial().await;
    log_init();
    const N: u64 = 60;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..2).map(|_| scratch("caller-gone")).collect();
    let ports = free_ports(2);
    // Node 1 founds a cluster of its own; node 2 starts empty and joins it.
    let mut nodes = tokio::task::block_in_place(|| {
        open_all_in(&dirs[..1], &[test_opts()], |id| {
            cluster_config(&ports[..1], id)
        })
    });
    // Until node 1 has elected itself a proposal is answered NotLeader (on
    // a loaded machine, often): wait for it to lead, as every test here does.
    assert_eq!(tokio::task::block_in_place(|| leader_of(&nodes)), 0);
    propose_all(nodes[0].as_ref().unwrap(), &entries[..N as usize]).await;
    let joiner = RaftOpts {
        join: true,
        ..test_opts()
    };
    let (d2, c2) = (dirs[1].clone(), cluster_config(&ports, 2));
    nodes.push(Some(tokio::task::block_in_place(move || {
        open_node_in(&d2, 2, c2, joiner)
    })));
    let leader = nodes[0].as_ref().unwrap();
    let st = change(
        leader,
        MembershipChange::AddLearner {
            node: 2,
            raft: node_addr(&ports, 2),
            http: "127.0.0.1:1".into(),
        },
    )
    .await
    .expect("add the learner");
    assert!(st.learners.contains(&2), "{st:?}");

    // The promotion, its deadline passed before it is asked: refused until
    // the learner has caught up, then accepted and answered `timeout`.
    let promote = MembershipChange::Promote {
        nodes: vec![2],
        force: false,
    };
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        match leader.admin_change(promote.clone(), Instant::now()).await {
            Err(ReplError::Timeout) => break,
            Err(ReplError::Refused { code, .. }) if code == "learner_behind" => {
                assert!(Instant::now() < end, "the learner never caught up");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            other => panic!("expected the promotion to answer timeout, got {other:?}"),
        }
    }

    // It finishes all the same: uniform, node 2 a voter.
    let end = Instant::now() + Duration::from_secs(20);
    let st = loop {
        let st = leader.membership_status(deadline()).await;
        if st.joint.is_none() && !st.change_in_flight && st.voters == vec![1, 2] {
            break st;
        }
        assert!(
            Instant::now() < end,
            "the change never left its joint configuration: {st:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(st.learners.is_empty(), "{st:?}");
    // The next change is taken (once the change's own task has let go of
    // the one-change lock, a moment after its last entry committed).
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        match change(leader, promote.clone()).await {
            Ok(st) => {
                assert_eq!(st.voters, vec![1, 2], "{st:?}");
                break;
            }
            Err(ReplError::Refused { code, .. }) if code == "in_flight" && Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("the change after it: {e:?}"),
        }
    }

    let last = propose_all(leader, &entries[N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, 2 * N, "caller-gone"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Two of three disks are gone for good. The survivor, restarted with
/// `force_recover` naming itself, becomes its only voter in a new term and
/// serves; two new nodes on empty directories join it (learner, catch up,
/// promote) and the three converge on everything the survivor held plus what
/// came after. The setting refuses another node's id, refuses to leave no
/// voter, and — left on after members were added — refuses to recover again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_survivor_is_force_recovered_and_two_new_nodes_join_it() {
    let _one = serial().await;
    log_init();
    const N: u64 = 100;
    let entries = workload(SEED, 3 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("recover")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));
    for n in nodes.iter_mut() {
        let _ = close(n.take().unwrap());
    }
    // Nodes 2 and 3 lose their disks.
    for d in &dirs[1..] {
        std::fs::remove_dir_all(d).expect("remove");
        std::fs::create_dir_all(d).expect("recreate");
    }

    let wrong = RaftOpts {
        force_recover: Some(2),
        ..test_opts()
    };
    let (d1, c1) = (dirs[0].clone(), cluster_config(&ports, 1));
    let e = tokio::task::block_in_place(move || try_open_node_in(&d1, 1, c1, wrong))
        .err()
        .expect("another node's id is refused");
    assert!(e.to_string().contains("QUEEN_RAFT_FORCE_RECOVER=2"), "{e}");

    let recover = RaftOpts {
        force_recover: Some(1),
        ..test_opts()
    };
    let (d1, c1, r1) = (dirs[0].clone(), cluster_config(&ports, 1), recover.clone());
    let one = tokio::task::block_in_place(move || open_node_in(&d1, 1, c1, r1));
    let st = one.membership_status(deadline()).await;
    assert_eq!(st.voters, vec![1], "{st:?}");
    assert!(st.learners.is_empty(), "{st:?}");
    assert!(dirs[0].join("raft").join("force_recovered.json").exists());
    let mid = propose_all(&one, &entries[N as usize..2 * N as usize]).await;
    assert_eq!(
        refused_code(change(&one, MembershipChange::Remove { node: 1 }).await),
        "last_voter"
    );

    // Two new nodes join it.
    let join = RaftOpts {
        join: true,
        ..test_opts()
    };
    let mut nodes = vec![Some(one), None, None];
    for id in [2u64, 3] {
        let (d, c, j) = (
            dirs[id as usize - 1].clone(),
            cluster_config(&ports, id),
            join.clone(),
        );
        nodes[id as usize - 1] = Some(tokio::task::block_in_place(move || {
            open_node_in(&d, id, c, j)
        }));
        change(
            nodes[0].as_ref().unwrap(),
            MembershipChange::AddLearner {
                node: id,
                raft: node_addr(&ports, id),
                http: "127.0.0.1:1".into(),
            },
        )
        .await
        .expect("add a learner");
    }
    tokio::task::block_in_place(|| wait_applied(&nodes, mid));
    let st = change(
        nodes[0].as_ref().unwrap(),
        MembershipChange::Promote {
            nodes: vec![2, 3],
            force: false,
        },
    )
    .await
    .expect("promote both");
    assert_eq!(st.voters, vec![1, 2, 3], "{st:?}");

    // Left on after members were added, the setting refuses to recover again.
    let _ = close(nodes[0].take().unwrap());
    let (d1, c1) = (dirs[0].clone(), cluster_config(&ports, 1));
    let e = tokio::task::block_in_place(move || try_open_node_in(&d1, 1, c1, recover))
        .err()
        .expect("a second recovery is refused");
    assert!(e.to_string().contains("already recovered"), "{e}");
    let (d1, c1) = (dirs[0].clone(), cluster_config(&ports, 1));
    nodes[0] = Some(tokio::task::block_in_place(move || {
        open_node_in(&d1, 1, c1, test_opts())
    }));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let last = propose_all(nodes[l].as_ref().unwrap(), &entries[2 * N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    tokio::task::block_in_place(|| converge(nodes, 3 * N, "recover"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Cloning a survivor's data directory onto the two nodes that lost theirs —
/// the replacements keeping their ids and addresses, every node stopped
/// during the copy — gives back a working three-node cluster with no file
/// removed or rewritten: each clone starts from the survivor's log, vote and
/// commit point, and the old membership needs two of the three, which the
/// clones now are. What is lost is the same as with a forced recovery:
/// whatever the survivor did not hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_survivors_directory_cloned_onto_two_new_nodes_forms_the_cluster_again() {
    let _one = serial().await;
    log_init();
    const N: u64 = 100;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("clone")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));
    for n in nodes.iter_mut() {
        let _ = close(n.take().unwrap());
    }
    fn copy_dir(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).expect("mkdir");
        for e in std::fs::read_dir(from).expect("read_dir") {
            let e = e.expect("entry");
            let (src, dst) = (e.path(), to.join(e.file_name()));
            if e.file_type().expect("type").is_dir() {
                copy_dir(&src, &dst);
            } else {
                std::fs::copy(&src, &dst).expect("copy");
            }
        }
    }
    for d in &dirs[1..] {
        std::fs::remove_dir_all(d).expect("remove");
        copy_dir(&dirs[0], d);
    }
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let last = propose_all(nodes[l].as_ref().unwrap(), &entries[N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    // Every clone answers for itself (its own id), not as the survivor.
    for (i, n) in nodes.iter().enumerate() {
        assert_eq!(n.as_ref().unwrap().node_id(), i as u64 + 1);
    }
    let _ = nodes.iter_mut();
    tokio::task::block_in_place(|| converge(nodes, 2 * N, "clone"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// The request id of the entry the apply-skip test poisons.
const POISON: [u8; 16] = *b"poisoned-entry!!";

/// The workload's first appended partition (pid, bucket) and its next offset
/// after `entries`.
fn next_append_slot(entries: &[Bytes]) -> (u64, u16, u64) {
    use crate::rsm::effect::Effect;
    let mut first = None;
    let mut next = std::collections::HashMap::new();
    for b in entries {
        let e = crate::rsm::entry::decode_entry(b).expect("decode");
        for eff in &e.effects {
            if let Effect::Append {
                pid,
                bucket,
                base_offset,
                count,
                ..
            } = eff
            {
                first.get_or_insert((*pid, *bucket));
                let n = next.entry(*pid).or_insert(0u64);
                *n = (*n).max(base_offset + *count as u64);
            }
        }
    }
    let (pid, bucket) = first.expect("an append");
    (pid, bucket, next[&pid])
}

/// An entry that appends three messages to `pid` at `base` — the offsets the
/// workload's next append to it takes — right after `after`, under the
/// poisoned request id: its payload is 0xEE bytes, the workload's 0xAB.
fn poisoned_entry(
    after: &Bytes,
    pid: u64,
    bucket: u16,
    base: u64,
) -> (Bytes, crate::rsm::entry::Entry) {
    use crate::rsm::effect::Effect;
    use crate::rsm::entry::{Entry, Outcome};
    let prev = crate::rsm::entry::decode_entry(after).expect("decode");
    let mut e = Entry::new(prev.now_us, prev.pid_base, prev.kv_version_base);
    e.add_command(
        POISON,
        Outcome::Empty,
        vec![Effect::Append {
            pid,
            bucket,
            base_offset: base,
            count: 3,
            created_at_us: prev.now_us,
            hashes: super::apply::hashes(0xBAD, 3),
            blob: vec![0xEE; 72],
        }],
    )
    .expect("add command");
    (Bytes::from(encode_entry(&e).expect("encode")), e)
}

/// An entry every node refuses to apply (a deterministic bug, injected) stops
/// every node that applies it, with the index, term, effect, command and
/// digest in the failure; restarted as they are they stop on it again. With
/// `apply_skip` naming it (and its digest) on every node they resume: the
/// entry is a no-op everywhere, the digests agree, and its records are gone —
/// the partition's next messages take its offsets, and every read of them
/// (pop payload, dedup hashes, the entry record) finds the new ones. A wrong
/// digest is refused at boot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_every_node_refuses_is_skipped_and_leaves_nothing_behind() {
    let _one = serial().await;
    log_init();
    const K: u64 = 60;
    const N: u64 = 160;
    let entries = workload(SEED, N);
    let (pid, bucket, base) = next_append_slot(&entries[..K as usize]);
    let (x, x_entry) = poisoned_entry(&entries[K as usize - 1], pid, bucket, base);
    let x_digest = crate::rsm::entry::entry_digest(&x_entry);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("skip")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let before = propose_all(nodes[l].as_ref().unwrap(), &entries[..K as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, before));

    crate::rsm::faults::refuse_apply_of(POISON);
    let res = nodes[l]
        .as_ref()
        .unwrap()
        .propose(x.clone(), Instant::now() + Duration::from_secs(10))
        .await;
    assert!(res.is_err(), "the poisoned entry never applies: {res:?}");
    // Every node that applies it stops on it (at least a quorum does: the
    // last one may never learn that it committed).
    let failures = tokio::task::block_in_place(|| {
        let end = Instant::now() + Duration::from_secs(30);
        loop {
            let f: Vec<(usize, apply::ApplyFailure)> = nodes
                .iter()
                .enumerate()
                .filter_map(|(i, n)| {
                    let v = n.as_ref()?.apply_status();
                    let f = v.get("failure").filter(|f| !f.is_null())?;
                    Some((i, serde_json::from_value(f.clone()).expect("a failure")))
                })
                .collect();
            if f.len() >= 2 {
                return f;
            }
            assert!(
                Instant::now() < end,
                "the poisoned entry did not stop two nodes"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    });
    let index = failures[0].1.index;
    for (i, f) in &failures {
        assert_eq!(f.index, index, "node {}: {f:?}", i + 1);
        assert_eq!(
            f.digest,
            format!("{x_digest:016x}"),
            "node {}: {f:?}",
            i + 1
        );
        assert_eq!(f.class, "deterministic", "{f:?}");
        assert!(
            f.effect.as_deref().is_some_and(|e| e.contains("append")),
            "{f:?}"
        );
        let id: String = POISON.iter().map(|b| format!("{b:02x}")).collect();
        assert!(
            f.command.as_deref().is_some_and(|c| c.contains(&id)),
            "{f:?}"
        );
        // The stop follows the recorded failure: the apply thread unwinds (its
        // checkpoint thread first), its notify releases the waiters, and
        // openraft stops on the error — a moment later under load.
        tokio::task::block_in_place(|| {
            let end = Instant::now() + Duration::from_secs(10);
            while nodes[*i].as_ref().unwrap().role() != Role::Stopped {
                assert!(Instant::now() < end, "node {} did not stop", i + 1);
                std::thread::sleep(Duration::from_millis(20));
            }
        });
    }
    for n in nodes.iter_mut() {
        close_stopped(n.take().unwrap());
    }

    // Restarted as they are, they stop on it again: nobody gets past it.
    let reopened: Vec<std::io::Result<RaftReplicator<HeedStore>>> =
        tokio::task::block_in_place(|| {
            std::thread::scope(|s| {
                let hs: Vec<_> = (0..3u64)
                    .map(|i| {
                        let (d, c) = (dirs[i as usize].clone(), cluster_config(&ports, i + 1));
                        s.spawn(move || try_open_node_in(&d, i + 1, c, test_opts()))
                    })
                    .collect();
                hs.into_iter().map(|h| h.join().expect("open")).collect()
            })
        });
    tokio::time::sleep(Duration::from_secs(3)).await;
    for r in reopened.into_iter().flatten() {
        assert!(
            r.applied_index() < index,
            "a node applied past the poisoned entry"
        );
        close_stopped(r);
    }

    // A digest that is not the entry's is refused at boot.
    let holder = failures[0].0;
    let wrong = RaftOpts {
        apply_skip: vec![SkipSpec {
            group: 0,
            index,
            digest: Some(x_digest ^ 1),
        }],
        ..test_opts()
    };
    let (d, c) = (
        dirs[holder].clone(),
        cluster_config(&ports, holder as u64 + 1),
    );
    let e = tokio::task::block_in_place(move || try_open_node_in(&d, holder as u64 + 1, c, wrong))
        .err()
        .expect("a wrong digest is refused");
    assert!(
        e.to_string().contains("is not the entry that failed"),
        "{e}"
    );

    // With the skip on every node, they resume.
    let skip = RaftOpts {
        apply_skip: vec![SkipSpec {
            group: 0,
            index,
            digest: Some(x_digest),
        }],
        ..test_opts()
    };
    let nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &vec![skip; 3]));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let last = propose_all(nodes[l].as_ref().unwrap(), &entries[K as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    let qid =
        crate::rsm::qlog::set::QLogSet::queue_id_of(super::apply::TENANT, super::apply::QUEUE);
    let x_hash = super::apply::hash_at(0xBAD, 0);
    for (i, n) in nodes.iter().enumerate() {
        let n = n.as_ref().unwrap();
        let st = n.apply_status();
        let skipped = st["skipped"].as_array().expect("skipped");
        assert!(
            skipped.iter().any(|s| s["index"].as_u64() == Some(index)),
            "node {} lists the skip: {st}",
            i + 1
        );
        let qr = n.qlog_reader();
        let mut reread = 0;
        for o in base..base + 3 {
            if let Some(rec) = qr.read_owned(qid, pid, o).expect("read") {
                assert_ne!(
                    rec.seq,
                    index,
                    "node {}: offset {o} reads the skipped record",
                    i + 1
                );
                assert!(
                    rec.payload.iter().all(|b| *b == 0xAB),
                    "node {}: offset {o} holds a payload that is not the workload's",
                    i + 1
                );
                reread += 1;
            }
        }
        assert!(
            reread > 0,
            "node {}: the workload re-used the skipped offsets",
            i + 1
        );
        for f in qr
            .committed_frames(qid, pid, 0, u64::MAX, true)
            .expect("frames")
        {
            assert!(
                !f.hashes.chunks(16).any(|h| h == x_hash),
                "node {}: the skipped entry's dedup hashes are still readable",
                i + 1
            );
        }
        let recs = qr
            .entry_records_range(index, index + 1)
            .expect("entry record");
        assert_eq!(recs.len(), 1, "node {}", i + 1);
        let e = crate::rsm::entry::decode_entry(&recs[0].0.entry).expect("decode");
        assert!(apply::is_skip_marker(&e), "node {}: {e:?}", i + 1);
    }
    crate::rsm::faults::stop_refusing_apply_of(POISON);
    tokio::task::block_in_place(|| converge(nodes, N, "skip"));
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// The operator endpoints end to end, on a FOLLOWER's router (auth off,
/// tenancy on): the membership read (the leader's view, fetched), a tenant
/// refused, malformed calls refused, and — once a member dies — the change
/// that would cost the quorum refused (409 `no_quorum`), an empty voter set
/// refused (409 `last_voter`), and the dead member removed (200, forwarded to
/// the leader).
#[cfg(all(feature = "server", feature = "kafka"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn the_membership_endpoints_answer_through_the_router() {
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("endpoints")).collect();
    let ports = free_ports(3);
    let mut nodes = open_facades(&dirs, &vec![test_opts(); 3], |id| {
        cluster_config(&ports, id)
    })
    .await;
    let l = facade_leader(&nodes).await;
    let (f, dead) = ((l + 1) % 3, (l + 2) % 3);
    let (lid, fid, did) = (l as u64 + 1, f as u64 + 1, dead as u64 + 1);

    let cfg_dir = scratch("endpoints-cfg");
    std::env::set_var("QUEEN_RAFT_DIR", cfg_dir.display().to_string());
    let cfg = crate::config::load();
    let rsm: Arc<dyn Rsm> = nodes[f].clone().unwrap();
    let state = crate::handlers::raft::build_raft_state_with(&cfg, Some(rsm)).expect("state");
    let auth = crate::auth::Authenticator::new(crate::config::AuthConfig {
        enabled: false,
        report_only: false,
        algorithm: "HS256".into(),
        secret: String::new(),
        public_key: String::new(),
        jwks_url: String::new(),
        jwks_refresh_interval_seconds: 3600,
        jwks_request_timeout_ms: 5000,
        issuer: String::new(),
        audience: String::new(),
        clock_skew_seconds: 30,
        skip_paths: Vec::new(),
        roles_claim: "role".into(),
        roles_array_claim: "roles".into(),
        role_admin: "admin".into(),
        role_read_write: "read-write".into(),
        role_read_only: "read-only".into(),
        role_write_only: "write-only".into(),
    });
    let router = crate::handlers::raft::build_raft_router(state, auth, true);
    let call =
        |method: Method, path: String, body: Option<String>, tenant: Option<&'static str>| {
            let router = router.clone();
            async move {
                let mut req = Request::builder().method(method).uri(path);
                if let Some(t) = tenant {
                    req = req.header(crate::config::TENANT_HEADER, t);
                }
                let req = req
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body.unwrap_or_default()))
                    .expect("request");
                let resp = router.oneshot(req).await.expect("answer");
                let status = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .expect("body");
                let v: serde_json::Value =
                    serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
                (status, v)
            }
        };
    const M: &str = "/api/v1/system/raft/membership";

    let (s, v) = call(Method::GET, M.into(), None, None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(
        v["membership"]["voters"],
        serde_json::json!([1, 2, 3]),
        "{v}"
    );
    assert_eq!(v["membership"]["source"], "leader", "{v}");
    assert_eq!(v["membership"]["leader"], lid, "{v}");
    let (s, v) = call(
        Method::GET,
        M.into(),
        None,
        Some("00000000-0000-0000-0000-000000000042"),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    let (s, v) = call(
        Method::POST,
        format!("{M}/learners"),
        Some("{}".into()),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{v}");
    let (s, v) = call(Method::DELETE, format!("{M}/members/abc"), None, None).await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{v}");

    // A member dies.
    close_facade(nodes[dead].take().unwrap()).await;
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let (_, v) = call(Method::GET, M.into(), None, None).await;
        let silent = v["membership"]["members"]
            .as_array()
            .is_some_and(|ms| ms.iter().any(|m| m["nodeId"] == did && m["live"] == false));
        if silent {
            break;
        }
        assert!(
            Instant::now() < end,
            "the dead member was never reported silent: {v}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (s, v) = call(Method::DELETE, format!("{M}/members/{lid}"), None, None).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(v["code"], "no_quorum", "{v}");
    let (s, v) = call(
        Method::PUT,
        format!("{M}/voters"),
        Some(r#"{"voters":[]}"#.into()),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(v["code"], "last_voter", "{v}");
    let (s, v) = call(Method::DELETE, format!("{M}/members/{did}"), None, None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let mut want = vec![lid, fid];
    want.sort_unstable();
    assert_eq!(v["membership"]["voters"], serde_json::json!(want), "{v}");
    assert_eq!(v["ok"], true, "{v}");
    // A learner comes and goes (a learner is not counted for the quorum).
    let body = format!(
        r#"{{"id":{did},"raft":"{}","http":"127.0.0.1:1"}}"#,
        node_addr(&ports, did)
    );
    let (s, v) = call(Method::POST, format!("{M}/learners"), Some(body), None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["membership"]["learners"], serde_json::json!([did]), "{v}");
    let (s, v) = call(Method::DELETE, format!("{M}/members/{did}"), None, None).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["membership"]["learners"], serde_json::json!([]), "{v}");
    assert_eq!(v["membership"]["voters"], serde_json::json!(want), "{v}");

    drop(router);
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
    let _ = std::fs::remove_dir_all(cfg_dir);
}

/// Writes go on while the membership changes: openraft appends a change's
/// config entries itself, between two entries the leader's batcher proposed
/// at PREDICTED indexes. The batcher pauses around the change
/// (`batcher::QuiesceReq`) and plans again from the log's end. Every push that
/// was answered is there once. Before, the
/// next entry landed two indexes late, the batcher stopped for good, and
/// every write answered 500 ("planner channel closed") until leadership moved
/// (Jepsen membership nemesis, 2026-09-25).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn writes_go_on_across_membership_changes() {
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("member-writes")).collect();
    let ports = free_ports(4);
    let opts = vec![test_opts(); 3];
    let nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports[..3], id)).await;
    facade_leader(&nodes).await;

    const DEADLINE: Duration = Duration::from_secs(10);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seq = Arc::new(AtomicU64::new(0));
    let mut clients = Vec::new();
    for node in nodes.iter().flatten() {
        for _ in 0..4 {
            let (node, stop, seq) = (node.clone(), stop.clone(), seq.clone());
            clients.push(tokio::spawn(async move {
                let mut worst = Duration::ZERO;
                let (mut ok, mut failed) = (0u64, Vec::new());
                while !stop.load(Ordering::Relaxed) {
                    let n = seq.fetch_add(1, Ordering::Relaxed);
                    let ctx = crate::rsm::facade::ReqCtx::new(
                        crate::config::DEFAULT_TENANT,
                        crate::rsm::facade::Deadline::after(DEADLINE),
                    );
                    let t0 = Instant::now();
                    let r = node
                        .push(ctx, crate::rsm::facade::PushReq { raw: push_body(n) })
                        .await;
                    worst = worst.max(t0.elapsed());
                    match r {
                        Ok(_) => ok += 1,
                        Err(e) => failed.push((t0.elapsed(), e.to_string())),
                    }
                }
                (worst, ok, failed)
            }));
        }
    }

    // Twice: a learner joins (a config entry) and leaves (another).
    tokio::time::sleep(Duration::from_millis(500)).await;
    for _ in 0..2 {
        for change in [
            MembershipChange::AddLearner {
                node: 4,
                raft: format!("127.0.0.1:{}", ports[3]),
                http: "127.0.0.1:1".into(),
            },
            MembershipChange::Remove { node: 4 },
        ] {
            let l = facade_leader(&nodes).await;
            let repl = nodes[l].as_ref().unwrap().repl_for_test();
            let crate::rsm::replicator::node::NodeReplicator::Raft(r) = &*repl else {
                panic!("an openraft node");
            };
            r.admin_change(change, Instant::now() + Duration::from_secs(10))
                .await
                .expect("membership change");
            drop(repl);
            tokio::time::sleep(Duration::from_millis(700)).await;
        }
    }
    stop.store(true, Ordering::Relaxed);

    let mut worst = Duration::ZERO;
    let (mut ok, mut failed) = (0u64, Vec::new());
    for c in clients {
        let (w, o, f) = c.await.expect("client");
        worst = worst.max(w);
        ok += o;
        failed.extend(f);
    }
    eprintln!("pushes answered: {ok}; the slowest across four membership changes: {worst:?}");
    assert!(ok > 100, "the clients pushed ({ok} answered)");
    assert!(
        failed.is_empty(),
        "every push is answered across the membership changes: {failed:?}"
    );
    assert!(
        worst < Duration::from_secs(3),
        "a push waited {worst:?} across a membership change"
    );
    assert_each_push_is_there_once(&nodes, ok).await;
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Fresh nodes without `QUEEN_RAFT_JOIN` do not found a cluster while the node
/// that holds the data is silent (review 2026-09-28). Nodes 2 and 3 lose their
/// disks and start while node 1 is down: their open waits, where the old 1.5 s
/// probe let them elect a leader over an empty log. Node 1 comes back: both
/// find its state and join, and the cluster's state is node 1's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_nodes_wait_while_the_node_with_the_data_is_silent() {
    let _one = serial().await;
    log_init();
    const N: u64 = 60;
    let entries = workload(SEED, 2 * N);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("found")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = tokio::task::block_in_place(|| open_all(&dirs, &ports, &opts));
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let first = propose_all(nodes[l].as_ref().unwrap(), &entries[..N as usize]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, first));
    for n in nodes.iter_mut() {
        let _ = close(n.take().unwrap());
    }
    for d in &dirs[1..] {
        std::fs::remove_dir_all(d).expect("remove");
        std::fs::create_dir_all(d).expect("recreate");
    }

    // Nodes 2 and 3 start empty, without QUEEN_RAFT_JOIN, while node 1 is down.
    let (tx, rx) = std::sync::mpsc::channel();
    for id in [2u64, 3] {
        let (d, c, tx) = (
            dirs[id as usize - 1].clone(),
            cluster_config(&ports, id),
            tx.clone(),
        );
        std::thread::spawn(move || {
            let _ = tx.send((id, open_node_in(&d, id, c, test_opts())));
        });
    }
    assert!(
        tokio::task::block_in_place(|| rx.recv_timeout(Duration::from_secs(5))).is_err(),
        "an empty node founded a cluster while the node with the data was silent"
    );

    // Node 1 comes back: both find its state and join it.
    let (d1, p1) = (dirs[0].clone(), ports.clone());
    let one = tokio::task::block_in_place(move || open_node(&d1, 1, &p1, test_opts()));
    let mut nodes = vec![Some(one), None, None];
    for _ in 0..2 {
        let (id, r) = tokio::task::block_in_place(|| rx.recv_timeout(Duration::from_secs(60)))
            .expect("the fresh nodes join once node 1 answers");
        nodes[id as usize - 1] = Some(r);
    }
    let l = tokio::task::block_in_place(|| leader_of(&nodes));
    let last = propose_all(nodes[l].as_ref().unwrap(), &entries[N as usize..]).await;
    tokio::task::block_in_place(|| wait_applied(&nodes, last));
    converge(nodes, 2 * N, "found");
}

/// An entry raising the cluster version to `version` (D20), as a leader's
/// batcher plans one, on a cluster that has planned nothing else (the bases
/// are the store's first ones).
fn cluster_version_entry(version: u32) -> Bytes {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_micros() as i64;
    let mut e = crate::rsm::entry::Entry::new(now, 1, 1);
    e.add_command(
        [0xC5; 16],
        crate::rsm::entry::Outcome::Empty,
        vec![crate::rsm::effect::Effect::ClusterVersionSet { version }],
    )
    .expect("a command");
    Bytes::from(encode_entry(&e).expect("encode"))
}

/// The catalogue version each member reads (§12.8, D20), end to end over the
/// Raft RPCs: every member answers the leader's appends with what it reads
/// (`x-queen-raft-kinds`), and the leader's floor is the lowest of them — a
/// member that says nothing (a node older than this build) at the baseline.
/// On a cluster at version 4, a node that reads less is refused: added as a
/// learner (the leader asks it first, and asks a node that does not answer in
/// vain), or restarted on a store at that version (its own boot refuses).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_member_says_what_it_reads_and_one_that_reads_less_is_refused() {
    use crate::rsm::replicator::MembershipChange;
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..4).map(|_| scratch("kinds")).collect();
    let ports = free_ports(4);
    let reads = |kinds: Option<u32>| RaftOpts {
        kinds,
        ..test_opts()
    };
    let founders = |id| cluster_config(&ports[..3], id);
    // Nodes 1 and 2 read 4; node 3 says nothing, as a 2.0.0-beta.1 node.
    let opts = vec![reads(Some(4)), reads(Some(4)), reads(None)];
    let mut nodes = tokio::task::block_in_place(|| open_all_in(&dirs[..3], &opts, founders));

    // The leader hears every member: the floor is the baseline, held down by
    // node 3, whatever node leads.
    let floor_is = |nodes: &[Option<RaftReplicator<HeedStore>>], want: Option<u32>| {
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let l = leader_of(nodes);
            let got = nodes[l].as_ref().unwrap().kinds_floor();
            if got == want {
                return l;
            }
            assert!(
                Instant::now() < end,
                "the leader's floor stayed {got:?}, want {want:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let l = tokio::task::block_in_place(|| floor_is(&nodes, Some(3)));
    let st = nodes[l]
        .as_ref()
        .unwrap()
        .membership_status(deadline())
        .await;
    let kinds: Vec<(u64, Option<u32>)> = st.members.iter().map(|m| (m.node_id, m.kinds)).collect();
    assert_eq!(kinds, vec![(1, Some(4)), (2, Some(4)), (3, None)], "{st:?}");

    // Node 3 restarts reading 4: the floor rises to 4.
    let _ = close(nodes[2].take().unwrap());
    let (d3, c3) = (dirs[2].clone(), founders(3));
    nodes[2] = Some(tokio::task::block_in_place(move || {
        open_node_in(&d3, 3, c3, reads(Some(4)))
    }));
    let l = tokio::task::block_in_place(|| floor_is(&nodes, Some(4)));

    // The cluster at version 4 (as a leader's batcher raises it).
    let at = nodes[l]
        .as_ref()
        .unwrap()
        .propose(cluster_version_entry(4), deadline())
        .await
        .expect("propose");
    tokio::task::block_in_place(|| wait_applied(&nodes, at.index));
    for n in nodes.iter().flatten() {
        let v = n
            .store_for_test()
            .read(|r| {
                use crate::rsm::store::TypedReads;
                r.cluster_version()
            })
            .expect("read");
        assert_eq!(v, 4);
    }

    // Node 4 joins reading 3: the leader asks it first, and refuses it.
    let joiner = |kinds| RaftOpts {
        join: true,
        ..reads(kinds)
    };
    let add = MembershipChange::AddLearner {
        node: 4,
        raft: node_addr(&ports, 4),
        http: "127.0.0.1:1".into(),
    };
    let (d4, c4) = (dirs[3].clone(), cluster_config(&ports, 4));
    let four = tokio::task::block_in_place(move || open_node_in(&d4, 4, c4, joiner(Some(3))));
    let leader = nodes[l].as_ref().unwrap();
    assert_eq!(
        refused_code(change(leader, add.clone()).await),
        "kinds_behind"
    );
    let _ = close(four);
    // Down, it cannot say: refused too.
    assert_eq!(
        refused_code(change(leader, add.clone()).await),
        "kinds_unknown"
    );
    // Up again, reading 4: added.
    let (d4, c4) = (dirs[3].clone(), cluster_config(&ports, 4));
    let four = tokio::task::block_in_place(move || open_node_in(&d4, 4, c4, joiner(Some(4))));
    let st = change(leader, add).await.expect("add the learner");
    assert!(st.learners.contains(&4), "{st:?}");
    assert_eq!(st.cluster_version, Some(4), "{st:?}");
    let _ = close(four);

    // A founder restarted on a build that reads 3 (or says nothing) refuses
    // to start on its store at version 4; it starts again reading 4.
    let _ = close(nodes[0].take().unwrap());
    for older in [Some(3), None] {
        let (d1, c1) = (dirs[0].clone(), founders(1));
        let refused =
            tokio::task::block_in_place(move || try_open_node_in(&d1, 1, c1, reads(older)));
        let e = refused.err().expect("an older build is refused at boot");
        assert!(e.to_string().contains("writes version 4"), "{e}");
    }
    let (d1, c1) = (dirs[0].clone(), founders(1));
    nodes[0] = Some(tokio::task::block_in_place(move || {
        open_node_in(&d1, 1, c1, reads(Some(4)))
    }));
    tokio::task::block_in_place(|| leader_of(&nodes));
    for n in nodes.iter_mut() {
        let _ = close(n.take().unwrap());
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// 2.12: the leader asks every other voter its storage health over
/// `/raft/v1/state` (`raft/health.rs`), and each answers its own report.
/// Here every node shares one process, so each reports the same state;
/// what is pinned is the route and the shape the write gate's quorum
/// verdict counts on. A follower asked does not answer for the cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_leader_hears_every_voters_storage_health() {
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("health")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
    let leader = facade_leader(&nodes).await;
    let ask = |i: usize| {
        let repl = nodes[i].as_ref().unwrap().repl_for_test();
        async move {
            let crate::rsm::replicator::node::NodeReplicator::Raft(r) = &*repl else {
                panic!("a raft node");
            };
            r.member_storage(Duration::from_secs(2)).await
        }
    };
    let (voters, reports) = ask(leader).await.expect("the leader asks");
    assert_eq!(voters, 3);
    assert_eq!(reports.len(), 2, "every other voter");
    // One process: every node measures the same disk and memory.
    let own = crate::rsm::facade::gate::local_report();
    for r in &reports {
        assert_eq!(*r, Some(own), "{reports:?}");
    }
    let follower = (leader + 1) % 3;
    assert!(ask(follower).await.is_none(), "a follower asks nobody");
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// 2.12 W1: a follower's forward whose answer was lost after the leader ran
/// it, then refused for lack of room on every retry (the leader's admission
/// refuses before its request-id lookup), is answered `outcome_unknown`
/// (`InDoubt`) at the deadline, never "not stored" (`429`); and the command
/// is stored exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_then_refused_forward_is_in_doubt_and_stored_once() {
    use crate::rsm::facade::{Deadline, KvFailure, KvReq, ReqCtx, RsmError};
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("lost-refused")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
    let leader = facade_leader(&nodes).await;
    let follower = nodes[(leader + 1) % 3].as_ref().unwrap().clone();
    let incr = || KvReq {
        ops: vec![serde_json::json!({"op":"incr","ns":"s","key":"n","delta":1,"forever":true})],
    };
    let ctx = ReqCtx::new("default", Deadline::after(Duration::from_secs(3)));
    let id = ctx.request_id;
    crate::rsm::facade::fwd_faults::lose_then_refuse(id);
    let got = follower.kv(ctx, incr()).await;
    assert!(
        matches!(got, Err(KvFailure::Rsm(RsmError::InDoubt))),
        "expected outcome_unknown, got {:?}",
        got.as_ref().map(|o| o.results.clone())
    );
    assert!(
        crate::rsm::facade::fwd_faults::seen(&id) >= 2,
        "lost once, then refused"
    );
    // Stored once: the next increment reads 2.
    let ctx = ReqCtx::new("default", Deadline::after(Duration::from_secs(10)));
    let next = until_answered(ctx, |cx| follower.kv(cx, incr()))
        .await
        .expect("the next increment");
    assert_eq!(next.results[0]["value"], 2, "{:?}", next.results);
    drop(follower);
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// The dashboard's seven views over three nodes go through their window in
/// slices: every node is asked for each of them and its answer is read within
/// the room that the read has paid for. A node that is down is named, and
/// nothing of it is left in the answer. Every node of one process has the same
/// dashboard rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_week_of_three_nodes_is_read_in_slices() {
    use super::facade::{a_week_of_node_rows, busy_minutes, make_queues, window, WEEK_END_S};
    use crate::membudget::ByteBudget;
    use crate::rsm::facade::{pop_stream, ApiReq, Deadline, ReqCtx};
    use crate::rsm::replicator::raft::AnswerInRoom;
    use serde_json::{json, Value};
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("dash-week")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let mut nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
    let leader = facade_leader(&nodes).await;
    let (asked, other) = ((leader + 1) % 3, (leader + 2) % 3);

    const TENANT: &str = "dash-week";
    let ctx = || ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(20)));
    let (host, hours) = a_week_of_node_rows();
    let queues: Vec<String> = (0..20).map(|i| format!("orders-{i:02}")).collect();
    make_queues(nodes[leader].as_ref().unwrap(), TENANT, &queues).await;
    busy_minutes(TENANT, &queues);

    // The same window for every read.
    let week = window(-7 * 24 * 3_600, -WEEK_END_S);
    let week = format!("{week}&hostname={host}");
    let soon = window(0, 3_600);
    let read = |facade: Arc<RaftFacade>, path: &'static str, query: String| async move {
        // As a broker of 1 GiB has, and less.
        let budget = ByteBudget::new("t", 8 << 20);
        let paid = ReqCtx {
            answers: Some(pop_stream::Budget(budget.clone())),
            ..ctx()
        };
        let req = ApiReq {
            method: "GET".into(),
            path: path.into(),
            query: Some(query),
            body: Vec::new(),
        };
        let out = facade.api(paid, req).await.expect(path);
        assert_eq!(out.status, 200, "{path}: {}", out.body);
        let v: Value = serde_json::from_str(&out.body).expect("json");
        let paid = out.permit.as_ref().map_or(0, |p| p.bytes());
        assert_eq!(budget.stats().held_bytes, paid, "{path}");
        assert!(paid >= out.body.len() as u64 || out.body.len() < 16 << 10);
        assert_eq!(budget.stats().refused_total, 0, "{path}");
        drop(out);
        assert_eq!(budget.stats().held_bytes, 0, "{path}");
        v
    };
    let views = [
        ("/api/v1/analytics/system-metrics", &week),
        ("/api/v1/analytics/worker-metrics", &week),
        ("/api/v1/status", &week),
        ("/api/v1/analytics/queue-ops", &soon),
        ("/api/v1/analytics/workload", &soon),
        ("/api/v1/analytics/queue-lag", &soon),
        ("/api/v1/analytics/queue-parked-replicas", &soon),
    ];
    let follower = || nodes[asked].as_ref().unwrap().clone();
    // The follower has the queues a moment after the leader.
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let v = read(follower(), "/api/v1/analytics/queue-ops", soon.clone()).await;
        if v["series"].as_array().map(Vec::len) == Some(30 * queues.len()) {
            break;
        }
        assert!(
            Instant::now() < end,
            "the follower has not every queue: {v}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut all = Vec::new();
    for (path, query) in views {
        let v = read(follower(), path, query.clone()).await;
        if path.ends_with("queue-lag") {
            assert_eq!(v.as_array().map(Vec::len), Some(30 * queues.len()));
        } else {
            assert_eq!(v["nodesMissing"], json!([]), "{path}");
        }
        all.push(v);
    }
    // Three nodes said the same rows. What one says of itself counts once: one
    // replica, and each row once. What it says of a queue is added to what the
    // others say of it: 60 pops a minute each.
    let pops = |path: &str, v: &Value| -> Option<Vec<i64>> {
        let (list, key) = match path.rsplit('/').next()? {
            "queue-ops" => (&v["series"], "popMessages"),
            "queue-lag" => (v, "popCount"),
            _ => return None,
        };
        let points = list.as_array().expect("points").iter();
        Some(points.map(|p| p[key].as_i64().expect("a count")).collect())
    };
    for ((path, _), v) in views.iter().zip(&all) {
        let of_three = pops(path, v).is_none_or(|n| n == vec![3 * 60; 30 * queues.len()]);
        assert!(of_three, "{path}: {v}");
    }
    assert_eq!(all[0]["replicaCount"], 1);
    assert_eq!(all[0]["pointCount"], hours);
    let lags: i64 = all[1]["timeSeries"]
        .as_array()
        .expect("points")
        .iter()
        .map(|p| p["lagCount"].as_i64().unwrap_or(0))
        .sum();
    assert_eq!(lags, 7 * 165 * 60);

    // A node of an earlier release sends all it has of an hour, whatever it is
    // asked for. What its asker has no room for is not read.
    let repl = follower().repl_for_test();
    let members = repl.cluster_view().expect("a cluster").members;
    let peer = members.iter().find(|m| m.node_id == other as u64 + 1);
    let peer = peer.expect("a member").raft_addr.clone();
    let from = (crate::util::now_epoch_ms() - 100 * 3_600_000) * 1_000;
    let hour = json!({"kind": "rows", "fromUs": from, "toUs": from + 3_600_000_000i64});
    let call = |max: u64| {
        let (body, ttl) = (hour.to_string().into(), Duration::from_secs(20));
        repl.call_peer_max(&peer, "/raft/v1/local", body, ttl, max)
    };
    let len = match call(u64::MAX).await.expect("an answer") {
        AnswerInRoom::Whole(text) => text.len() as u64,
        AnswerInRoom::TooLarge(n) => panic!("{n} bytes are too many"),
    };
    assert!(len > 60 * 2_000, "{len}");
    let short = call(len - 1).await.expect("an answer");
    assert!(matches!(short, AnswerInRoom::TooLarge(n) if n == len));
    let fits = call(len).await.expect("an answer");
    assert!(matches!(fits, AnswerInRoom::Whole(_)));
    drop(repl);

    let down = nodes[other].take().expect("the other follower");
    close_facade(down).await;
    let follower = nodes[asked].as_ref().unwrap();
    for ((path, query), before) in views.into_iter().zip(all) {
        let mut v = read(follower.clone(), path, query.clone()).await;
        if let Some(o) = v.as_object_mut() {
            let missing = o.insert("nodesMissing".into(), json!([]));
            assert_eq!(missing, Some(json!([other + 1])), "{path}");
        }
        if let Some(n) = pops(path, &v) {
            assert_eq!(n, vec![2 * 60; 30 * queues.len()], "{path}");
            continue;
        }
        for k in ["replicas", "timeSeries", "throughput", "series", "buckets"] {
            assert_eq!(v.get(k), before.get(k), "{path}: {k}");
        }
    }
    for n in nodes.into_iter().flatten() {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
