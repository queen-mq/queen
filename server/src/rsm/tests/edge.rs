//! A follower serving its own clients (`QUEEN_RAFT_CLIENT_OFFLOAD`): what it
//! waits for before it answers, and how its commands reach the leader.
//!
//! - **answer at commit** ([`a_follower_knows_a_reply_committed_with_its_term_or_superseded`],
//!   [`only_what_renders_from_its_outcome_is_answered_at_commit`]):
//!   a push, an ack or a pop that found nothing, answered by the leader, is
//!   answered by the follower once it knows the entry committed with the
//!   reply's term — a reply whose index holds another term's entry (Jepsen
//!   W3c) is `Superseded`, never answered; pops with claims and duplicate
//!   pushes still wait for the follower's own apply.
//! - **batched forwarding** ([`a_follower_serves_push_pop_ack_over_its_streams`]):
//!   the follower's commands travel over its streams to the leader, and the
//!   whole push/pop/ack round trip works through them, duplicate included.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::encryption::Encryption;
use crate::rsm::apply::SystemClock;
use crate::rsm::batcher::{Command, Reply};
use crate::rsm::entry::{
    encode_entry, AckOutcome, Outcome, PopClaim, PopOutcome, PushOutcome, PushVerdict,
};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{AckReq, Deadline, PopReq, PushReq, ReqCtx, Rsm};
use crate::rsm::qlog::{Fsync, QLogOptions};
use crate::rsm::replicator::local::{NoWaker, OpenConfig};
use crate::rsm::replicator::raft::{
    snapshot, ClusterConfig, Landed, RaftOpts, RaftReplicator, ReadPoint,
};
use crate::rsm::replicator::{AppliedAt, ProposeError, Replicator, Role};
use crate::rsm::store::HeedStore;

use super::apply::{cfg, store_opts, Workload};
use super::apply_held::ApplyHeld;
use super::ports::free_ports;

static SEQ: AtomicU64 = AtomicU64::new(0);

/// One cluster at a time from this file (each runs three full nodes).
pub(super) static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-edge-{tag}-{}-{}",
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

fn open_node(dir: &Path, id: u64, ports: &[u16]) -> RaftReplicator<HeedStore> {
    let cfg = node_config(dir, id);
    snapshot::apply_pending(dir, cfg.qopts).expect("apply a pending snapshot");
    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("store"));
    RaftReplicator::open_with(
        store,
        cfg,
        Some(cluster_config(ports, id)),
        Arc::new(NoWaker),
        Arc::new(SystemClock),
        test_opts(),
        None,
    )
    .unwrap_or_else(|e| panic!("open node {id}: {e}"))
}

fn close_node(r: RaftReplicator<HeedStore>) {
    let (_s, store) = r.shutdown().expect("shutdown");
    if let Ok(store) = Arc::try_unwrap(store) {
        store.close();
    }
}

/// Three openraft nodes on localhost, and the index of the one that leads.
async fn three_nodes(tag: &str) -> (Vec<RaftReplicator<HeedStore>>, Vec<PathBuf>, usize) {
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch(tag)).collect();
    let ports = free_ports(3);
    let nodes: Vec<RaftReplicator<HeedStore>> = std::thread::scope(|s| {
        let hs: Vec<_> = dirs
            .iter()
            .enumerate()
            .map(|(i, d)| {
                let ports = &ports;
                s.spawn(move || open_node(d, i as u64 + 1, ports))
            })
            .collect();
        hs.into_iter().map(|h| h.join().expect("open")).collect()
    });
    let end = Instant::now() + Duration::from_secs(30);
    let l = loop {
        if let Some(l) = nodes
            .iter()
            .position(|r| matches!(r.role(), Role::Leader { .. }))
        {
            break l;
        }
        assert!(Instant::now() < end, "no leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    (nodes, dirs, l)
}

/// Propose `n` workload entries on the leader; the last one's `(index, term)`.
async fn propose(leader: &RaftReplicator<HeedStore>, seed: u64, n: usize) -> AppliedAt {
    propose_from(leader, &mut Workload::new(seed), n).await
}

/// The next `n` entries of `w`: a cluster takes one workload, whose entries
/// follow from one another.
async fn propose_from(leader: &RaftReplicator<HeedStore>, w: &mut Workload, n: usize) -> AppliedAt {
    let mut last = None;
    for _ in 0..n {
        let e = bytes::Bytes::from(encode_entry(&w.next().entry).expect("encode"));
        last = Some(
            leader
                .propose(e, Instant::now() + Duration::from_secs(30))
                .await
                .expect("propose"),
        );
    }
    last.expect("proposed")
}

fn close_all(nodes: Vec<RaftReplicator<HeedStore>>, dirs: Vec<PathBuf>) {
    for n in nodes {
        close_node(n);
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A follower's own view decides: the entry at the reply's index is
/// committed there with the reply's term (`Committed`), or with another
/// (`Superseded`: the reply's entry never committed), or not known committed
/// by the deadline (`NotYet`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_knows_a_reply_committed_with_its_term_or_superseded() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_nodes("landed").await;
    let f = (l + 1) % 3;
    let at = propose(&nodes[l], 0xED6E, 50).await;
    let soon = || Instant::now() + Duration::from_secs(10);

    assert_eq!(
        nodes[f].wait_committed(at.index, at.term, soon()).await,
        Landed::Committed,
        "the leader's entry, with its term"
    );
    assert_eq!(
        nodes[f].wait_committed(at.index, at.term + 1, soon()).await,
        Landed::Superseded,
        "another term at that index: the reply's entry never committed"
    );
    let t0 = Instant::now();
    assert_eq!(
        nodes[f]
            .wait_committed(
                at.index + 10_000,
                at.term,
                Instant::now() + Duration::from_millis(200)
            )
            .await,
        Landed::NotYet,
        "never committed: the deadline answers"
    );
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert!(
        nodes[f].wait_applied(at.index, soon()).await,
        "the applied waiters wake"
    );
    close_all(nodes, dirs);
}

/// A follower's concurrent read barriers share their read-index calls to the
/// leader, and each still reads at least every write committed before it
/// started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_read_barriers_on_a_follower_share_their_calls() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_nodes("reads").await;
    let f = (l + 1) % 3;
    let at = propose(&nodes[l], 0xBEAD, 20).await;
    let nodes = Arc::new(nodes);
    let calls0 = nodes[f].read_index_calls_for_test();
    let mut ts = Vec::new();
    for _ in 0..300 {
        let nodes = nodes.clone();
        ts.push(tokio::spawn(async move {
            nodes[f]
                .read_barrier(Instant::now() + Duration::from_secs(10))
                .await
        }));
    }
    for t in ts {
        let index = t.await.expect("task").expect("read barrier");
        assert!(
            index >= at.index,
            "a barrier started after {} committed read {index}",
            at.index
        );
        assert!(
            nodes[f].applied_index() >= index,
            "and applied that far here"
        );
    }
    let calls = nodes[f].read_index_calls_for_test() - calls0;
    assert!(
        (1..=60).contains(&calls),
        "300 barriers, {calls} read-index calls"
    );
    let nodes = Arc::try_unwrap(nodes).unwrap_or_else(|_| panic!("still shared"));
    close_all(nodes, dirs);
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < end, "{what}: not within 20 s");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// What a follower's read waits for is a whole log id: the entry the leader
/// named, or any entry of a later term, and never the index alone (GH#172).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_waits_for_the_log_id_the_leader_named() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_nodes("read-point").await;
    let (f, next) = ((l + 1) % 3, (l + 2) % 3);
    let AppliedAt { index, term } = propose(&nodes[l], 0x5EAD, 20).await;
    let within = |s| Instant::now() + Duration::from_secs(s);

    let told = nodes[f].leader_read_index(Duration::from_secs(10)).await;
    let told = told.expect("the leader's answer");
    assert_eq!(told.term, Some(term), "the leader's own term");
    assert!(told.index >= index, "{told:?} after a write at {index}");
    assert!(nodes[f].wait_read_for_test(told, within(10)).await);
    assert!(nodes[f].applied_index() >= index);

    // An entry that a later leader's shorter log has no place for; and one whose
    // index is reached here, with an entry of an earlier term.
    let replaced = ReadPoint {
        index: index + 1000,
        term: Some(term),
    };
    let not_yet = ReadPoint {
        index,
        term: Some(term + 1),
    };
    let nodes = Arc::new(nodes);
    let waits: Vec<_> = [replaced, not_yet]
        .into_iter()
        .map(|at| {
            let nodes = nodes.clone();
            tokio::spawn(async move { nodes[f].wait_read_for_test(at, within(20)).await })
        })
        .collect();
    let by_index = ReadPoint {
        term: None,
        ..replaced
    };
    let t0 = Instant::now();
    let soon = t0 + Duration::from_millis(500);
    assert!(!nodes[f].wait_read_for_test(by_index, soon).await);
    assert!(!nodes[f].wait_read_for_test(not_yet, soon).await);
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "the deadline ends it"
    );
    assert!(waits.iter().all(|w| !w.is_finished()), "nothing moved yet");

    nodes[l]
        .transfer_leadership(Some(next as u64 + 1), within(5))
        .await
        .expect("transfer");
    let t0 = Instant::now();
    for w in waits {
        assert!(w.await.expect("wait"), "the next leader's entry covers it");
    }
    assert!(t0.elapsed() < Duration::from_secs(10), "{:?}", t0.elapsed());
    let nodes = Arc::try_unwrap(nodes).unwrap_or_else(|_| panic!("still shared"));
    close_all(nodes, dirs);
}

/// A follower that is behind serves no read until it has applied what the
/// leader named.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_on_a_follower_that_is_behind_waits() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_nodes("behind").await;
    let f = (l + 1) % 3;
    let mut w = Workload::new(0xBE41);
    let before = propose_from(&nodes[l], &mut w, 5).await;
    let soon = || Instant::now() + Duration::from_secs(10);
    assert!(nodes[f].wait_applied(before.index, soon()).await);

    let held = ApplyHeld::of(nodes[f].store_for_test());
    let last = propose_from(&nodes[l], &mut w, 50).await;
    let nodes = Arc::new(nodes);
    let read = tokio::spawn({
        let nodes = nodes.clone();
        async move {
            nodes[f]
                .read_barrier(soon() + Duration::from_secs(20))
                .await
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!read.is_finished(), "a read before its state is there");
    assert!(nodes[f].applied_index() < last.index);
    drop(held);
    let index = read.await.expect("read").expect("the read is served");
    assert!(index >= last.index, "{index} after a write at {last:?}");
    let nodes = Arc::try_unwrap(nodes).unwrap_or_else(|_| panic!("still shared"));
    close_all(nodes, dirs);
}

/// A read asks a leader whose first entry is never committed: it was elected
/// with entries that nobody else has, and the next leader puts its own in their
/// place, at smaller indexes. The read ends with that leader's entry, on a
/// cluster nobody writes to. By the index alone it waited out its deadline
/// (GH#172).
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_follower_read_ends_when_the_leader_it_asked_is_replaced() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, a) = three_nodes("replaced").await;
    let (b, c) = ((a + 1) % 3, (a + 2) % 3);
    let last = propose(&nodes[a], 0x4E91, 20).await;
    for n in &nodes {
        let applied = n.wait_applied(last.index, Instant::now() + Duration::from_secs(10));
        assert!(applied.await);
        n.raft_for_test().runtime_config().elect(false);
    }
    let nodes = Arc::new(nodes);
    let term = |i: usize| nodes[i].metrics().term;
    let leads = |i: usize| {
        let m = nodes[i].raft_metrics_for_test().expect("metrics");
        m.state == openraft::ServerState::Leader
    };
    let log_end = |i: usize| nodes[i].log_for_test().last_log_id();
    let end_of_log = |i: usize| log_end(i).map_or(0, |l| l.index);
    let shared = end_of_log(a);

    // Entries that only node a has.
    let entries_of_a = nodes[a].log_for_test().read_gate();
    entries_of_a.arm(u64::MAX);
    let alone: Vec<_> = (0..5)
        .map(|i| {
            let nodes = nodes.clone();
            tokio::spawn(async move {
                let mut w = Workload::new(0x4E92 + i);
                let e = bytes::Bytes::from(encode_entry(&w.next().entry).expect("encode"));
                let by = Instant::now() + Duration::from_secs(5);
                let _ = nodes[a].propose(e, by).await;
            })
        })
        .collect();
    until("a logs five more", || end_of_log(a) == shared + 5).await;

    // It loses the leadership and wins it back: its first entry in the new
    // term comes after those, and reaches nobody either.
    let was = term(a);
    let elect = |i: usize| {
        let nodes = nodes.clone();
        async move { nodes[i].raft_for_test().trigger().elect(false).await }
    };
    elect(b).await.expect("elect b");
    until("a steps down", || !leads(a)).await;
    elect(a).await.expect("elect a");
    until("a leads again", || leads(a) && term(a) > was).await;
    let again = term(a);
    until("c follows a", || {
        term(c) == again && nodes[c].metrics().leader == Some(a as u64 + 1)
    })
    .await;
    assert_eq!(end_of_log(a), shared + 6);

    let asked = nodes[c].read_index_calls_for_test();
    let read = tokio::spawn({
        let nodes = nodes.clone();
        async move {
            let by = Instant::now() + Duration::from_secs(20);
            nodes[c].read_barrier(by).await
        }
    });
    until("c asks a", || nodes[c].read_index_calls_for_test() > asked).await;
    until("c waits for a's entry", || {
        nodes[c].waiting_for_applied_for_test() > 0
    })
    .await;

    // Node b leads next, without any of that.
    nodes[a].raft_for_test().runtime_config().heartbeat(false);
    let end = Instant::now() + Duration::from_secs(20);
    while !leads(b) {
        assert!(Instant::now() < end, "b never led");
        elect(b).await.expect("elect b");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let t0 = Instant::now();
    let index = read.await.expect("read").expect("the read is served");
    assert!(t0.elapsed() < Duration::from_secs(10), "{:?}", t0.elapsed());
    assert!(index >= last.index && index < shared + 6, "{index}");

    // Node a drops what only it had. The streams it has closed read there next,
    // and that stops nothing: it serves reads as a follower.
    until("a has b's log", || log_end(a) == log_end(b)).await;
    entries_of_a.open();
    let by = Instant::now() + Duration::from_secs(10);
    nodes[a].read_barrier(by).await.expect("a read on a");
    assert!(!matches!(nodes[a].role(), Role::Stopped));
    for t in alone {
        t.await.expect("propose");
    }
    let nodes = Arc::try_unwrap(nodes).unwrap_or_else(|_| panic!("still shared"));
    close_all(nodes, dirs);
}

/// A read is asked again while the leadership moves, and what it is answered
/// when nobody leads is "no leader" (`503`, come back). Until 2026-12-22 a
/// follower that asked the node that had just stopped leading handed its
/// caller that node's refusal as an internal error: a `500` with the
/// cluster's addresses in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_read_barrier_across_a_hand_over_is_no_internal_error() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, mut l) = three_nodes("handover").await;
    propose(&nodes[l], 0x4A4D, 20).await;
    let nodes = Arc::new(nodes);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers: Vec<_> = (0..12)
        .map(|i| {
            let (nodes, stop) = (nodes.clone(), stop.clone());
            tokio::spawn(async move {
                let (mut read, mut refused) = (0u64, Vec::new());
                while !stop.load(Ordering::Relaxed) {
                    let within = Instant::now() + Duration::from_secs(10);
                    match nodes[i % 3].read_barrier(within).await {
                        Ok(_) => read += 1,
                        Err(e) => refused.push(e),
                    }
                }
                (read, refused)
            })
        })
        .collect();
    for _ in 0..6 {
        let to = (l + 1) % 3;
        nodes[l]
            .transfer_leadership(Some(to as u64 + 1), Instant::now() + Duration::from_secs(5))
            .await
            .expect("transfer");
        let end = Instant::now() + Duration::from_secs(10);
        while !matches!(nodes[to].role(), Role::Leader { .. }) {
            assert!(Instant::now() < end, "node {} never led", to + 1);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        l = to;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let (mut read, mut refused) = (0, Vec::new());
    for r in readers {
        let (n, no) = r.await.expect("reader");
        read += n;
        refused.extend(no);
    }
    assert!(read > 100, "{read} reads across six hand-overs");
    refused.retain(|e| !matches!(e, ProposeError::NotLeader { .. }));
    assert!(refused.is_empty(), "{read} answered, and: {refused:?}");
    let nodes = Arc::try_unwrap(nodes).unwrap_or_else(|_| panic!("still shared"));
    close_all(nodes, dirs);
}

/// A leader no majority confirms any more does not know whether it leads: a
/// read there is answered "no leader" too, never an internal error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_on_a_leader_without_its_quorum_is_answered_no_leader() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (mut nodes, dirs, l) = three_nodes("alone").await;
    propose(&nodes[l], 0xA10E, 5).await;
    let leader = nodes.swap_remove(l);
    for n in nodes {
        close_node(n);
    }
    let t0 = Instant::now();
    let answer = leader.read_barrier(t0 + Duration::from_secs(8)).await;
    assert!(
        matches!(answer, Err(ProposeError::NotLeader { .. })),
        "after {:?}: {answer:?}",
        t0.elapsed()
    );
    close_all(vec![leader], dirs);
}

fn push_cmd() -> Command {
    Command::Push(crate::rsm::planner::PushCommand {
        request_id: [1; 16],
        tenant: "t".into(),
        queue: "q".into(),
        partition: "p".into(),
        items: Vec::new(),
        create_cfg: crate::rsm::planner::timers::implicit_queue_config_for("q"),
        links: Default::default(),
    })
}

/// The three ways to pop.
fn pop_cmds() -> [Command; 3] {
    let c = crate::rsm::planner::PopCommand {
        request_id: [6; 16],
        tenant: "t".into(),
        queue: "q".into(),
        partition: None,
        group: "g".into(),
        worker: "w".into(),
        budget: 1,
        max_parts: 1,
        lease_seconds: 60,
        auto_ack: false,
        conflate: false,
        sub: Default::default(),
        skip_window_debounce: false,
        namespace: String::new(),
        task: String::new(),
        create_cfg: None,
        deadline_us: 0,
        wait: true,
        wait_us: None,
        wait_until_us: None,
    };
    [
        Command::PopWildcard(c.clone()),
        Command::PopPinned(c.clone()),
        Command::PopDiscover(c),
    ]
}

fn done(outcome: Outcome) -> Reply {
    Reply::Done {
        outcome,
        at: Some(AppliedAt { index: 9, term: 2 }),
    }
}

#[test]
fn only_what_renders_from_its_outcome_is_answered_at_commit() {
    let created = PushVerdict::Created {
        pid: 1,
        offset: 0,
        created_at_us: 0,
    };
    let dup = PushVerdict::Duplicate { pid: 1, offset: 0 };
    let push = |items: Vec<PushVerdict>| {
        done(Outcome::Push(PushOutcome {
            items,
            compact: false,
        }))
    };
    assert!(RaftFacade::answers_at_commit(
        &push_cmd(),
        &push(vec![created.clone(), created.clone()])
    ));
    assert!(
        !RaftFacade::answers_at_commit(&push_cmd(), &push(vec![created.clone(), dup.clone()])),
        "a duplicate's answer reads the original id from this node's queue log"
    );
    let multi = Command::MultiPush(crate::rsm::batcher::MultiPushCommand {
        request_id: [2; 16],
        pushes: Vec::new(),
    });
    assert!(RaftFacade::answers_at_commit(
        &multi,
        &push(vec![created.clone()])
    ));
    assert!(!RaftFacade::answers_at_commit(&multi, &push(vec![dup])));
    let ack = Command::Ack(crate::rsm::planner::AckCommand {
        request_id: [3; 16],
        targets: Vec::new(),
    });
    assert!(RaftFacade::answers_at_commit(
        &ack,
        &done(Outcome::Ack(AckOutcome {
            results: Vec::new()
        }))
    ));
    let nack = Command::Nack(crate::rsm::planner::NackCommand {
        request_id: [4; 16],
        pid: 1,
        tenant: String::new(),
        queue: String::new(),
        group: "g".into(),
        worker: "w".into(),
    });
    assert!(
        !RaftFacade::answers_at_commit(&nack, &done(Outcome::Empty)),
        "anything else waits for this node's apply"
    );
    // The engine's consumption answers render from their outcome alone.
    assert!(RaftFacade::answers_at_commit(
        &nack,
        &done(Outcome::Ack(AckOutcome {
            results: Vec::new()
        }))
    ));
    let renew = Command::Renew(crate::rsm::planner::RenewCommand {
        request_id: [5; 16],
        tenant: None,
        worker: "w".into(),
        seconds: 30,
    });
    assert!(RaftFacade::answers_at_commit(
        &renew,
        &done(Outcome::Renew(crate::rsm::entry::RenewOutcome {
            renewed: 1,
            min_expires_at_us: Some(1),
        }))
    ));
    assert!(
        !RaftFacade::answers_at_commit(
            &renew,
            &done(Outcome::Ack(AckOutcome {
                results: Vec::new()
            }))
        ),
        "an outcome of another kind: no"
    );
    let found = |claims: Vec<PopClaim>, conflation: Option<bool>| {
        done(Outcome::Pop(PopOutcome { claims, conflation }))
    };
    assert!(
        !RaftFacade::answers_at_commit(&push_cmd(), &found(Vec::new(), Some(false))),
        "an outcome of another kind: no"
    );
    // A pop that found nothing reads nothing here either.
    for pop in pop_cmds() {
        for says in [Some(false), Some(true)] {
            assert!(RaftFacade::answers_at_commit(
                &pop,
                &found(Vec::new(), says)
            ));
        }
        assert!(
            !RaftFacade::answers_at_commit(&pop, &found(Vec::new(), None)),
            "an older leader does not say whether the group conflates: read here"
        );
        let claim = PopClaim {
            pid: 1,
            start_offset: 0,
            end_offset: 0,
            worker: "w".into(),
            lease_expires_at_us: Some(1),
            delivery_attempt: 1,
            conflated: false,
        };
        assert!(
            !RaftFacade::answers_at_commit(&pop, &found(vec![claim], None)),
            "a claim's messages are read from this node's queue log"
        );
    }
    assert!(!RaftFacade::answers_at_commit(
        &push_cmd(),
        &Reply::Retry { hint: None }
    ));
}

/// A refusal of the whole cycle while the batcher's pipeline changed is taken
/// to the leader again; a client error or another retryable code is answered.
#[test]
fn only_an_unavailable_refusal_is_retried_by_the_facade() {
    use crate::rsm::planner::Refusal;
    assert!(RaftFacade::retries_refusal(&Refusal::retry(
        "unavailable",
        "the pipeline changed while this cycle planned"
    )));
    assert!(!RaftFacade::retries_refusal(&Refusal::retry(
        "internal",
        "entry build"
    )));
    assert!(!RaftFacade::retries_refusal(&Refusal::client(
        "unavailable",
        "not retryable"
    )));
}

fn open_facade(dir: &Path, cluster: ClusterConfig) -> RaftFacade {
    open_facade_with(dir, cluster, Encryption::from_env())
}

/// [`open_facade`], with the key of the queues that encrypt.
fn open_facade_with(dir: &Path, cluster: ClusterConfig, key: Arc<Encryption>) -> RaftFacade {
    let ctx = crate::rsm::facade::RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    };
    let mut batcher = crate::rsm::batcher::BatcherConfig {
        maintenance_every_ms: 0,
        ..crate::rsm::batcher::BatcherConfig::from_env()
    };
    batcher.plan.encryption = key;
    let id = cluster.node_id;
    RaftFacade::open_cluster_node_for_test(&ctx, batcher, cluster, test_opts())
        .unwrap_or_else(|e| panic!("open facade {id}: {e}"))
}

pub(super) async fn close_facade(f: Arc<RaftFacade>) {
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

pub(super) fn parse(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|e| panic!("bad JSON body: {e}\n{body}"))
}

/// Three facades of one cluster, and the index of the one that leads.
pub(super) async fn three_facades(tag: &str) -> (Vec<Arc<RaftFacade>>, Vec<PathBuf>, usize) {
    three_facades_with(tag, Encryption::from_env()).await
}

/// [`three_facades`], each with the key of the queues that encrypt.
pub(super) async fn three_facades_with(
    tag: &str,
    key: Arc<Encryption>,
) -> (Vec<Arc<RaftFacade>>, Vec<PathBuf>, usize) {
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch(tag)).collect();
    let ports = free_ports(3);
    let mut hs = Vec::new();
    for (i, d) in dirs.iter().enumerate() {
        let (d, c) = (d.clone(), cluster_config(&ports, i as u64 + 1));
        let key = key.clone();
        hs.push(tokio::task::spawn_blocking(move || {
            open_facade_with(&d, c, key)
        }));
    }
    let mut nodes = Vec::new();
    for h in hs {
        nodes.push(Arc::new(h.await.expect("open")));
    }
    let end = Instant::now() + Duration::from_secs(30);
    let l = loop {
        let leaders: Vec<usize> = (0..3)
            .filter(|i| nodes[*i].health().role == "leader")
            .collect();
        if leaders.len() == 1 {
            break leaders[0];
        }
        assert!(Instant::now() < end, "no single ready leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    (nodes, dirs, l)
}

/// Push (several partitions, then a duplicate), pop and ack through a
/// follower: every command reaches the leader over the follower's streams,
/// and every answer is the one the leader's own client would get.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_follower_serves_push_pop_ack_over_its_streams() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("streams").await;
    let follower = nodes[(l + 1) % 3].clone();
    let leader = nodes[l].clone();
    let ctx = || {
        ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_secs(10)),
        )
    };
    let sent0 = crate::rsm::replicator::raft::forward::sent_for_test();

    // Three partitions in one push, through the follower.
    let push = follower
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[
                    {"queue":"edge","partition":"a","payload":{"n":1},"transactionId":"t1"},
                    {"queue":"edge","partition":"b","payload":{"n":2},"transactionId":"t2"},
                    {"queue":"edge","partition":"c","payload":{"n":3},"transactionId":"t3"}
                ]}"#
                .to_vec(),
            },
        )
        .await
        .expect("push through the follower");
    let items = parse(&push.body);
    let first_id = items[0]["message_id"].as_str().expect("id").to_string();
    for it in items.as_array().expect("array") {
        assert_eq!(it["status"], "queued", "{it}");
    }
    assert!(
        crate::rsm::replicator::raft::forward::sent_for_test() > sent0,
        "the follower's commands went over its streams"
    );

    // The same message again: a duplicate, answered with the ORIGINAL id
    // (read from the follower's own queue log once it applied).
    let again = follower
        .push(
            ctx(),
            PushReq {
                raw: br#"{"items":[{"queue":"edge","partition":"a","payload":{"n":1},"transactionId":"t1"}]}"#
                    .to_vec(),
            },
        )
        .await
        .expect("duplicate push");
    let again = parse(&again.body);
    assert_eq!(again[0]["status"], "duplicate", "{again}");
    assert_eq!(again[0]["message_id"].as_str(), Some(first_id.as_str()));

    // Pop and ack through the follower.
    let mut acked = 0;
    let t0 = Instant::now();
    while acked < 3 {
        assert!(t0.elapsed() < Duration::from_secs(20), "drained in time");
        let popped = follower
            .pop_wildcard(
                ctx(),
                PopReq {
                    queue: "edge".into(),
                    group: None,
                    batch: 10,
                    auto_ack: false,
                    wait: false,
                    timeout_ms: 2000,
                    options: Default::default(),
                },
            )
            .await
            .expect("pop through the follower");
        if popped.empty {
            continue;
        }
        let pop = parse(&popped.body);
        let pid = pop["partitionId"]
            .as_str()
            .expect("partitionId")
            .to_string();
        let lease = pop["leaseId"].as_str().expect("leaseId").to_string();
        let msgs = pop["messages"].as_array().expect("messages").clone();
        let body = serde_json::json!({
            "consumerGroup": "__QUEUE_MODE__",
            "acknowledgments": msgs.iter().map(|m| serde_json::json!({
                "transactionId": m["transactionId"],
                "partitionId": pid,
                "status": "completed",
                "leaseId": lease,
            })).collect::<Vec<_>>(),
        });
        let out = follower
            .ack(
                ctx(),
                AckReq {
                    queue: None,
                    group: "__QUEUE_MODE__".into(),
                    raw: body.to_string().into_bytes(),
                },
            )
            .await
            .expect("ack through the follower");
        let out = parse(&out.body);
        for r in out.as_array().expect("ack array") {
            assert_eq!(r["success"], true, "{out}");
        }
        acked += msgs.len();
    }
    // Nothing is left for the leader's own consumer.
    let left = leader
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "edge".into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 500,
                options: Default::default(),
            },
        )
        .await
        .expect("pop on the leader");
    assert!(left.empty, "all acked: {}", left.body);
    drop((follower, leader));
    for n in nodes {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A long-poll through a follower is held by the LEADER's consumption engine
/// (the follower forwards it and parks nothing itself), so a message pushed
/// while it waits reaches it promptly — through any node. The follower-parked
/// pop this replaces waited for an apply-time wake that had often fired
/// before it parked: follower e2e p99 = 2 s (2026-09-30).
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_follower_long_poll_is_held_on_the_leader_and_answered_promptly() {
    use crate::rsm::facade::PopOptions;
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("longpoll").await;
    let leader = nodes[l].clone();
    let follower = nodes[(l + 1) % 3].clone();
    let other = nodes[(l + 2) % 3].clone();
    let ctx = |ms: u64| {
        ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_millis(ms)),
        )
    };
    let pop = || PopReq {
        queue: "longpoll".into(),
        group: Some("g".into()),
        batch: 10,
        auto_ack: false,
        wait: true,
        timeout_ms: 5_000,
        options: PopOptions {
            lease_seconds: 30,
            subscription_mode: "all".into(),
            ..PopOptions::default()
        },
    };
    // The queue and the group exist before the first long-poll.
    let seed = br#"{"items":[{"queue":"longpoll","partition":"p0","payload":{"n":0}}]}"#;
    leader
        .push(ctx(5_000), PushReq { raw: seed.to_vec() })
        .await
        .expect("seed push");
    let first = follower
        .pop_wildcard(ctx(5_000), pop())
        .await
        .expect("first pop");
    assert!(!first.empty, "the seed is delivered: {}", first.body);
    ack_all(&follower, &parse(&first.body)).await;

    let mut worst = Duration::ZERO;
    for n in 1..=12u64 {
        // The long-poll parks (on the leader) before anything is pushed.
        let waiting = {
            let follower = follower.clone();
            tokio::spawn(async move {
                let out = follower.pop_wildcard(ctx(5_000), pop()).await;
                (out, Instant::now())
            })
        };
        tokio::time::sleep(Duration::from_millis(150)).await;
        // Pushed through the leader, then through the other follower.
        let via = if n % 2 == 0 { &leader } else { &other };
        let raw = format!(
            "{{\"items\":[{{\"queue\":\"longpoll\",\"partition\":\"p{}\",\"payload\":{{\"n\":{n}}}}}]}}",
            n % 3
        );
        via.push(
            ctx(5_000),
            PushReq {
                raw: raw.into_bytes(),
            },
        )
        .await
        .expect("push");
        let pushed = Instant::now();
        let (out, at) = waiting.await.expect("pop task");
        let out = out.expect("the long-poll is answered");
        assert!(!out.empty, "round {n}: the long-poll got the message");
        let body = parse(&out.body);
        assert_eq!(
            body["messages"][0]["data"]["n"], n,
            "round {n}: the message pushed while it waited: {body}"
        );
        worst = worst.max(at.saturating_duration_since(pushed));
        ack_all(&follower, &body).await;
    }
    eprintln!("follower long-poll: slowest push→answer {worst:?}");
    assert!(
        worst < Duration::from_millis(1_000),
        "a follower's long-poll answered {worst:?} after the push"
    );

    // A transaction through the follower: the leader's engine prepares its
    // ack, and the one entry carries the ack's rows with the push.
    leader
        .push(
            ctx(5_000),
            PushReq {
                raw: br#"{"items":[{"queue":"txin","payload":{"n":1},"transactionId":"tx1"}]}"#
                    .to_vec(),
            },
        )
        .await
        .expect("push txin");
    let queue_pop = |q: &str| PopReq {
        queue: q.into(),
        group: None,
        batch: 10,
        auto_ack: false,
        wait: true,
        timeout_ms: 2_000,
        options: PopOptions::default(),
    };
    let input = follower
        .pop_wildcard(ctx(2_000), queue_pop("txin"))
        .await
        .expect("pop txin");
    assert!(!input.empty, "the input is delivered");
    let input = parse(&input.body);
    let out = follower
        .transaction(
            ctx(5_000),
            crate::rsm::facade::TxnReq {
                raw: serde_json::json!({
                    "operations": [
                        {"type": "ack", "transactionId": "tx1",
                         "partitionId": input["partitionId"], "leaseId": input["leaseId"]},
                        {"type": "push", "items": [
                            {"queue": "txout", "payload": {"done": 1}, "transactionId": "o1"}]}
                    ]
                })
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("transaction through the follower");
    let out = parse(&out.body);
    assert_eq!(out["success"], true, "{out}");
    let produced = follower
        .pop_wildcard(ctx(2_000), queue_pop("txout"))
        .await
        .expect("pop txout");
    assert!(!produced.empty, "the transaction's push is delivered");
    let again = follower
        .pop_wildcard(
            ctx(600),
            PopReq {
                timeout_ms: 600,
                ..queue_pop("txin")
            },
        )
        .await
        .expect("pop txin again");
    assert!(
        again.empty,
        "the transaction's ack consumed the input: {}",
        again.body
    );

    // A long-poll that finds nothing is answered empty near its deadline,
    // not early and not an error.
    let t0 = Instant::now();
    let idle = follower
        .pop_wildcard(
            ctx(1_000),
            PopReq {
                timeout_ms: 1_000,
                ..pop()
            },
        )
        .await
        .expect("an idle long-poll is answered");
    assert!(idle.empty, "nothing to deliver: {}", idle.body);
    assert!(
        t0.elapsed() >= Duration::from_millis(500),
        "held, not answered at once ({:?})",
        t0.elapsed()
    );
    drop((leader, follower, other));
    for n in nodes {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// `timeout` is how long a pop waits for a message, not how long its answer
/// may take: shorter than a commit, it still gets what is there, from the
/// leader and through a follower, and finding nothing it comes back when its
/// time is over. Until 2026-12-22 the answer had to fit in the timeout, so a
/// pop with less than ~70 ms never looked: 200 consumers at `timeout=20` got
/// none of 110,000 messages, each answered empty after 2 ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_pop_with_a_short_timeout_gets_what_is_there() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, l) = three_facades("shortpoll").await;
    let pop = |node: &Arc<RaftFacade>, timeout_ms: u64| {
        let node = node.clone();
        async move {
            node.pop_wildcard(
                ReqCtx::new(crate::config::DEFAULT_TENANT, Deadline::for_pop(timeout_ms)),
                PopReq {
                    queue: "short".into(),
                    group: None,
                    batch: 1,
                    auto_ack: false,
                    wait: true,
                    timeout_ms,
                    options: Default::default(),
                },
            )
            .await
            .unwrap_or_else(|e| panic!("timeout {timeout_ms}: {e:?}"))
        }
    };
    let via = [
        ("the leader", nodes[l].clone()),
        ("a follower", nodes[(l + 1) % 3].clone()),
    ];
    let items: Vec<String> = (0..6)
        .map(|p| format!(r#"{{"queue":"short","partition":"p{p}","payload":{{"n":{p}}}}}"#))
        .collect();
    nodes[l]
        .push(
            ReqCtx::new(
                crate::config::DEFAULT_TENANT,
                Deadline::after(Duration::from_secs(10)),
            ),
            PushReq {
                raw: format!(r#"{{"items":[{}]}}"#, items.join(",")).into_bytes(),
            },
        )
        .await
        .expect("push");
    for (who, node) in &via {
        for timeout_ms in [1, 20, 60] {
            let out = pop(node, timeout_ms).await;
            assert!(!out.empty, "timeout {timeout_ms} through {who}: empty");
        }
    }
    // All six are leased. The quickest of five: a busy machine may be late.
    for (who, node) in &via {
        for timeout_ms in [20, 200] {
            let mut quickest = Duration::MAX;
            for _ in 0..5 {
                let t = Instant::now();
                let out = pop(node, timeout_ms).await;
                let took = t.elapsed();
                assert!(out.empty, "all are leased: {}", out.body);
                assert!(
                    took >= Duration::from_millis(timeout_ms),
                    "timeout {timeout_ms} through {who}: back after {took:?}"
                );
                quickest = quickest.min(took);
            }
            assert!(
                quickest < Duration::from_millis(timeout_ms + 300),
                "timeout {timeout_ms} through {who}: back after {quickest:?}"
            );
        }
    }
    drop(via);
    for n in nodes {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Ack every message of a pop answer through `node`.
async fn ack_all(node: &RaftFacade, pop: &Value) {
    let pid = pop["partitionId"]
        .as_str()
        .expect("partitionId")
        .to_string();
    let lease = pop["leaseId"].as_str().expect("leaseId").to_string();
    let group = pop["consumerGroup"].as_str().expect("group").to_string();
    let msgs = pop["messages"].as_array().expect("messages").clone();
    let body = serde_json::json!({
        "consumerGroup": group,
        "acknowledgments": msgs.iter().map(|m| serde_json::json!({
            "transactionId": m["transactionId"],
            "partitionId": m["partitionId"].as_str().unwrap_or(&pid),
            "status": "completed",
            "leaseId": lease,
        })).collect::<Vec<_>>(),
    });
    let out = node
        .ack(
            ReqCtx::new(
                crate::config::DEFAULT_TENANT,
                Deadline::after(Duration::from_secs(5)),
            ),
            AckReq {
                queue: None,
                group,
                raw: body.to_string().into_bytes(),
            },
        )
        .await
        .expect("ack");
    let out = parse(&out.body);
    for r in out.as_array().expect("ack array") {
        assert_eq!(r["success"], true, "{out}");
    }
}

/// An autopilot pop through a FOLLOWER takes every ready partition: its
/// width is picked by the leader's engine, the one node that knows how many
/// partitions are ready. A follower that sized it alone had no count and fell
/// back to one partition per pop (2026-09-30).
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_follower_autopilot_pop_takes_every_ready_partition() {
    use crate::rsm::facade::PopOptions;
    let _one = ONE_AT_A_TIME.lock().await;
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("autopilot")).collect();
    let ports = free_ports(3);
    let mut hs = Vec::new();
    for (i, d) in dirs.iter().enumerate() {
        let (d, c) = (d.clone(), cluster_config(&ports, i as u64 + 1));
        hs.push(tokio::task::spawn_blocking(move || open_facade(&d, c)));
    }
    let mut nodes = Vec::new();
    for h in hs {
        nodes.push(Arc::new(h.await.expect("open")));
    }
    let end = Instant::now() + Duration::from_secs(30);
    let l = loop {
        let leaders: Vec<usize> = (0..3)
            .filter(|i| nodes[*i].health().role == "leader")
            .collect();
        if leaders.len() == 1 {
            break leaders[0];
        }
        assert!(Instant::now() < end, "no single ready leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let leader = nodes[l].clone();
    let follower = nodes[(l + 1) % 3].clone();
    let ctx = || {
        ReqCtx::new(
            crate::config::DEFAULT_TENANT,
            Deadline::after(Duration::from_secs(10)),
        )
    };
    // Eight sparse partitions, three messages each, pushed through the leader.
    for p in 0..8 {
        let items: Vec<String> = (0..3)
            .map(|i| {
                format!(
                    r#"{{"queue":"ap","partition":"p{p}","payload":{{"n":{i}}},"transactionId":"ap-{p}-{i}"}}"#
                )
            })
            .collect();
        leader
            .push(
                ctx(),
                PushReq {
                    raw: format!(r#"{{"items":[{}]}}"#, items.join(",")).into_bytes(),
                },
            )
            .await
            .expect("push");
    }
    // One autopilot pop through the follower: width and batch left to the
    // broker, as an SDK sends it (`partitions` unset = 1 on the wire).
    let out = follower
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: "ap".into(),
                group: Some("apg".into()),
                batch: 200,
                auto_ack: false,
                wait: true,
                timeout_ms: 5_000,
                options: PopOptions {
                    subscription_mode: "all".into(),
                    max_parts: 1,
                    auto_parts: true,
                    auto_batch: true,
                    ..PopOptions::default()
                },
            },
        )
        .await
        .expect("autopilot pop through the follower");
    let body = parse(&out.body);
    assert_eq!(
        body["messages"].as_array().map(Vec::len),
        Some(24),
        "every ready partition in one pop: {body}"
    );
    assert_eq!(body["autopilot"]["partitions"], 8, "{body}");
    drop((follower, leader));
    for n in nodes {
        close_facade(n).await;
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
