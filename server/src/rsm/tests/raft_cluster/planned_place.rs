//! An entry of the driver's pipeline is logged right after the one it was
//! planned on, or not at all, and with a refused entry goes everything planned
//! on it (GH#170, `replicator::raft::Submitter`).
//!
//! Every write names the entry before it, and openraft refuses it when its log
//! ends with another one. These tests hand entries over as the driver does,
//! several before the first is answered, on three real nodes: planned at the
//! log's end as the replicator gives it, planned elsewhere, planned under an
//! earlier leadership, planned before an entry of openraft's own, held back for
//! want of a quorum, and with leadership moving meanwhile. The driver's own
//! half, that a pipeline starts at that end and that nobody else appends while
//! it runs, is in `tests::batcher`.

use super::*;
use crate::rsm::batcher::{quiesce_hook, QuiesceReq};
use crate::rsm::entry::decode_entry;
use crate::rsm::replicator::{AppliedAt, PlannedAt, ProposeError};
use std::task::Poll;

type Answer = Result<AppliedAt, ProposeError>;

/// Hand `entries` over as the driver does: the first planned to land at `index`
/// in `term`, each other one right after the one before it, all of them before
/// the first is answered.
async fn pipeline(
    r: &RaftReplicator<HeedStore>,
    entries: &[Bytes],
    index: u64,
    term: u64,
) -> Vec<Answer> {
    let mut waiting: Vec<_> = entries
        .iter()
        .zip(index..)
        .map(|(e, index)| {
            let planned = Arc::new(decode_entry(e).expect("decode"));
            r.propose_entry(
                e.clone(),
                planned,
                Some(PlannedAt { index, term }),
                deadline(),
            )
        })
        .collect();
    let mut answers: Vec<Option<Answer>> = vec![None; entries.len()];
    std::future::poll_fn(|cx| {
        for (f, a) in waiting.iter_mut().zip(answers.iter_mut()) {
            if a.is_none() {
                if let Poll::Ready(v) = f.as_mut().poll(cx) {
                    *a = Some(v);
                }
            }
        }
        if answers.iter().all(Option::is_some) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    answers.into_iter().flatten().collect()
}

/// The term `r` leads in.
fn term(r: &RaftReplicator<HeedStore>) -> u64 {
    match r.role() {
        Role::Leader { term } => term,
        r => panic!("not the leader: {r:?}"),
    }
}

/// The index of the last entry of `r`'s log, behind everything handed over.
async fn log_end(r: &RaftReplicator<HeedStore>) -> u64 {
    r.log_end().await.expect("a running node").index
}

/// Every entry landed where it was planned, from `index` on.
fn landed(answers: &[Answer], index: u64) {
    for (a, index) in answers.iter().zip(index..) {
        let at = a.as_ref().unwrap_or_else(|e| panic!("entry {index}: {e}"));
        assert_eq!(at.index, index, "an entry landed off its place");
    }
}

fn refused(answers: &[Answer]) {
    for (i, a) in answers.iter().enumerate() {
        assert_eq!(
            *a,
            Err(ProposeError::Unwritable),
            "entry {i} was not refused"
        );
    }
}

/// What landed of a pipeline is a beginning of it, each entry in its place.
/// Whether that is the whole of it.
fn a_beginning_lands(answers: &[Answer], index: u64) -> bool {
    let mut missing = None;
    for (i, a) in answers.iter().enumerate() {
        match a {
            Ok(at) => {
                assert_eq!(at.index, index + i as u64, "entry {i} is off its place");
                assert_eq!(
                    missing, None,
                    "entry {i} landed without one it was planned on: {answers:?}"
                );
            }
            // It may have been logged: no evidence either way.
            Err(ProposeError::OutcomeUnknown) => {}
            Err(_) => {
                missing.get_or_insert(i);
            }
        }
    }
    answers.iter().all(Result::is_ok)
}

/// Three nodes, the index of their leader, and what the test opened them with.
struct Three {
    nodes: Vec<Option<RaftReplicator<HeedStore>>>,
    leader: usize,
    dirs: Vec<PathBuf>,
    ports: Vec<u16>,
}

impl Three {
    /// Three voters, and a free port for a fourth node.
    fn open(tag: &str) -> Three {
        let dirs: Vec<PathBuf> = (0..3).map(|_| scratch(tag)).collect();
        let ports = free_ports(4);
        let opts = vec![test_opts(); 3];
        tokio::task::block_in_place(|| {
            let nodes = open_all(&dirs, &ports[..3], &opts);
            let leader = leader_of(&nodes);
            Three {
                nodes,
                leader,
                dirs,
                ports,
            }
        })
    }

    fn leader(&self) -> &RaftReplicator<HeedStore> {
        self.nodes[self.leader]
            .as_ref()
            .expect("the leader is open")
    }

    /// Leadership goes to node `to` (its place in `nodes`).
    async fn hand_to(&mut self, to: usize) {
        self.leader()
            .transfer_leadership(Some(to as u64 + 1), deadline())
            .await
            .expect("transfer");
        let end = Instant::now() + Duration::from_secs(30);
        while tokio::task::block_in_place(|| leader_of(&self.nodes)) != to {
            assert!(Instant::now() < end, "node {} never took over", to + 1);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.leader = to;
    }

    fn close(&mut self, node: usize) {
        let r = self.nodes[node].take().expect("an open node");
        tokio::task::block_in_place(|| close(r));
    }

    /// Node `node` opens again after `wait`, on a thread of its own: its open
    /// waits for a leader.
    fn opening(
        &self,
        node: usize,
        wait: Duration,
    ) -> tokio::task::JoinHandle<RaftReplicator<HeedStore>> {
        let (dir, ports) = (self.dirs[node].clone(), self.ports[..3].to_vec());
        tokio::task::spawn_blocking(move || {
            std::thread::sleep(wait);
            open_node(&dir, node as u64 + 1, &ports, test_opts())
        })
    }

    /// Every node applied the same log to the same state.
    async fn agree(self) {
        let l = tokio::task::block_in_place(|| leader_of(&self.nodes));
        let end = log_end(self.nodes[l].as_ref().expect("open")).await;
        tokio::task::block_in_place(|| {
            wait_applied(&self.nodes, end);
            let digests: Vec<StateDigest> = self.nodes.into_iter().flatten().map(close).collect();
            for d in &digests[1..] {
                assert_eq!(replicated(d), replicated(&digests[0]));
            }
        });
        for d in self.dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }

    /// Every node holds the state of the first `total` workload entries,
    /// applied once each and in order: nothing refused was logged.
    async fn finish(self, total: u64, tag: &str) {
        let end = log_end(self.leader()).await;
        let Three { nodes, dirs, .. } = self;
        tokio::task::block_in_place(|| {
            wait_applied(&nodes, end);
            converge(nodes, total, tag);
        });
        for d in dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

/// A pipeline planned on the log's end lands where it was planned, entry by
/// entry, and so does the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pipeline_lands_where_it_was_planned() {
    let _one = serial().await;
    log_init();
    let entries = workload(SEED, 40);
    let c = Three::open("place-right");
    let r = c.leader();
    for part in entries.chunks(10) {
        r.drop_unlogged();
        let index = log_end(r).await + 1;
        landed(&pipeline(r, part, index, term(r)).await, index);
    }
    c.finish(40, "place-right").await;
}

/// Where the log ends is answered behind everything handed over before the
/// question: a pipeline that nobody was answered for yet is counted whole, and
/// what the log refused is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_logs_end_counts_what_was_handed_over_before_the_question() {
    let _one = serial().await;
    log_init();
    let entries = workload(SEED, 40);
    let c = Three::open("place-end");
    let r = c.leader();
    let (term, mut index) = (term(r), log_end(r).await + 1);
    for part in entries.chunks(20) {
        // The question is asked once every entry is on its way, and before any
        // is answered.
        let (answers, end) = tokio::join!(pipeline(r, part, index, term), async {
            r.log_end().await.expect("a running node")
        });
        landed(&answers, index);
        index += part.len() as u64;
        assert_eq!(
            end,
            AppliedAt {
                index: index - 1,
                term
            }
        );
        // One place left out before them: none is logged.
        let (answers, end) = tokio::join!(pipeline(r, part, index + 1, term), async {
            r.log_end().await.expect("a running node")
        });
        refused(&answers);
        assert_eq!(end.index, index - 1);
    }
    c.finish(40, "place-end").await;
}

/// An entry planned anywhere but at the log's end is refused, and so is a whole
/// pipeline with a place left out before it: each of its entries names one that
/// the log does not end with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_logged_but_at_the_logs_end() {
    let _one = serial().await;
    log_init();
    let entries = workload(SEED, 40);
    let c = Three::open("place-short");
    let r = c.leader();
    propose_all(r, &entries[..20]).await;
    let end = log_end(r).await;
    for short in 1..=5 {
        refused(&pipeline(r, &entries[20..21], end + 1 - short, term(r)).await);
        assert_eq!(log_end(r).await, end, "{short} short: logged");
    }
    for past in 1..=5 {
        refused(&pipeline(r, &entries[20..30], end + 1 + past, term(r)).await);
        assert_eq!(log_end(r).await, end, "{past} past the end: logged");
    }
    landed(
        &pipeline(r, &entries[20..], end + 1, term(r)).await,
        end + 1,
    );
    c.finish(40, "place-short").await;
}

/// What openraft compares, and what it does not. An entry whose place somebody
/// else's has taken is refused. The one planned behind it is not: the id it
/// names is in the log, and says nothing of whose entry it is. So nobody may
/// append in a term but the driver, unless the driver has stopped first
/// (`admin::change_on_leader`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_of_somebody_else_passes_for_the_one_planned_there() {
    let _one = serial().await;
    log_init();
    let entries = vec![cluster_version_entry(crate::rsm::effect::SUPPORTED_KINDS_VERSION); 2];
    let c = Three::open("place-taken");
    let r = c.leader();
    let index = log_end(r).await + 1;
    assert_eq!(r.append_blank_for_test().await, index);
    let answers = pipeline(r, &entries, index, term(r)).await;
    refused(&answers[..1]);
    landed(&answers[1..], index + 1);
    c.agree().await;
}

/// What a node planned while it led before is not logged when it leads again:
/// the place is right by its index alone, in a log of another term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_logged_of_a_pipeline_planned_in_an_earlier_term() {
    let _one = serial().await;
    log_init();
    let entries = workload(SEED, 40);
    let mut c = Three::open("place-term");
    let first = c.leader;
    propose_all(c.leader(), &entries[..20]).await;
    let old = term(c.leader());
    c.hand_to((first + 1) % 3).await;
    c.hand_to(first).await;
    let r = c.leader();
    assert!(term(r) > old, "a newer term");
    let end = log_end(r).await;
    for index in end - 1..=end + 1 {
        refused(&pipeline(r, &entries[20..30], index, old).await);
        assert_eq!(log_end(r).await, end, "planned at {index}: logged");
    }
    landed(
        &pipeline(r, &entries[20..], end + 1, term(r)).await,
        end + 1,
    );
    c.finish(40, "place-term").await;
}

/// A membership change waits until the driver has stopped for it, also when it
/// comes before there is a driver: a node can lead, and take a change that
/// another one forwards, before it has started its own. Until then the change is
/// refused, and nothing of it is logged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_membership_change_waits_for_a_driver_that_has_not_started() {
    let _one = serial().await;
    log_init();
    let entries = workload(SEED, 40);
    let ports = free_ports(4);
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("place-member")).collect();
    let (asks, mut asked) = tokio::sync::mpsc::unbounded_channel::<QuiesceReq>();
    let nodes = tokio::task::block_in_place(|| {
        std::thread::scope(|s| {
            let opening: Vec<_> = (0..3)
                .map(|i| {
                    let (dir, id) = (&dirs[i], i as u64 + 1);
                    let cluster = cluster_config(&ports[..3], id);
                    let pause = quiesce_hook(asks.clone());
                    s.spawn(move || {
                        Some(open_node_pausing(
                            dir,
                            id,
                            cluster,
                            test_opts(),
                            Some(pause),
                        ))
                    })
                })
                .collect();
            opening
                .into_iter()
                .map(|h| h.join().expect("a node opens"))
                .collect::<Vec<_>>()
        })
    });
    let c = Three {
        leader: tokio::task::block_in_place(|| leader_of(&nodes)),
        nodes,
        dirs,
        ports,
    };
    let r = c.leader();
    propose_all(r, &entries[..20]).await;
    let end = log_end(r).await;
    let node4 = || MembershipChange::AddLearner {
        node: 4,
        raft: node_addr(&c.ports, 4),
        http: "127.0.0.1:1".into(),
    };

    let early = r
        .admin_change(node4(), Instant::now() + Duration::from_millis(500))
        .await;
    match early {
        Err(ReplError::Refused { code, .. }) => assert_eq!(code, "busy"),
        other => panic!("changed with nobody to stop: {other:?}"),
    }
    assert_eq!(log_end(r).await, end, "something was logged");

    // The driver starts, and finds the request of the change that gave up
    // before the one that waits now.
    let driver = tokio::spawn(async move {
        while let Some(ask) = asked.recv().await {
            if ask.drained.send(()).is_ok() {
                let _ = ask.resume.await;
            }
        }
    });
    r.admin_change(node4(), deadline()).await.expect("change");
    r.admin_change(MembershipChange::Remove { node: 4 }, deadline())
        .await
        .expect("change");
    let after = log_end(r).await;
    assert!(after > end, "openraft logged entries of its own");
    // What was planned before them is refused.
    refused(&pipeline(r, &entries[20..21], end + 1, term(r)).await);
    landed(
        &pipeline(r, &entries[20..], after + 1, term(r)).await,
        after + 1,
    );
    c.finish(40, "place-member").await;
    driver.abort();
}

/// A leader that no quorum answers takes no write, and leads on in the same
/// term. The entries handed over meanwhile wait, and are logged in their places
/// once a follower is back: refused one by one, the driver would start over for
/// as long as the quorum is away.
///
/// The follower that comes back can ask for votes before it hears from the
/// leader (a loaded machine). The leadership is lost then, with what waited, and
/// the test goes again with the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_its_quorum_logs_what_waited_in_its_place() {
    let _one = serial().await;
    log_init();
    let entries = vec![cluster_version_entry(crate::rsm::effect::SUPPORTED_KINDS_VERSION); 20];
    let mut c = Three::open("place-quorum");
    let mut landed = false;
    for _ in 0..10 {
        let followers: Vec<usize> = (0..3).filter(|i| *i != c.leader).collect();
        for f in &followers {
            c.close(*f);
        }
        // Past the lease of a cluster at its defaults (2 s).
        let end = Instant::now() + Duration::from_secs(30);
        while c
            .leader()
            .quorum_ack_age()
            .is_some_and(|a| a < Duration::from_secs(2))
        {
            assert!(Instant::now() < end, "the quorum still answers");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let r = c.leader();
        let (index, term) = (log_end(r).await + 1, term(r));
        let back = c.opening(followers[0], Duration::from_millis(500));
        let answers = pipeline(r, &entries, index, term).await;
        landed = a_beginning_lands(&answers, index);
        c.nodes[followers[0]] = Some(back.await.expect("the follower opens"));
        let other = c.opening(followers[1], Duration::ZERO);
        c.nodes[followers[1]] = Some(other.await.expect("the follower opens"));
        c.leader = tokio::task::block_in_place(|| leader_of(&c.nodes));
        if landed {
            break;
        }
    }
    assert!(landed, "no pipeline that waited for the quorum was logged");
    c.agree().await;
}

/// Leadership moves while pipelines are on their way: of each one a beginning
/// lands, in its place, and nothing after the first entry that did not. A
/// leadership handed over refuses writes for a moment, and is not always lost
/// for it, so that the entries after the refused ones find a leader again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_beginning_of_a_pipeline_lands_while_leadership_moves() {
    let _one = serial().await;
    log_init();
    let entries = vec![cluster_version_entry(crate::rsm::effect::SUPPORTED_KINDS_VERSION); 16];
    let c = Three::open("place-moves");
    let (mut whole, mut cut) = (0, 0);
    for round in 0..60u64 {
        let l = tokio::task::block_in_place(|| leader_of(&c.nodes));
        let r = c.nodes[l].as_ref().expect("open");
        let Role::Leader { term } = r.role() else {
            continue;
        };
        r.drop_unlogged();
        let index = log_end(r).await + 1;
        let to = ((l + 1) % 3) as u64 + 1;
        let (answers, _) = tokio::join!(pipeline(r, &entries, index, term), async {
            tokio::time::sleep(Duration::from_micros(100 * (round % 20))).await;
            let _ = r.transfer_leadership(Some(to), deadline()).await;
        });
        if a_beginning_lands(&answers, index) {
            whole += 1;
        } else {
            cut += 1;
        }
    }
    eprintln!("pipelines that landed whole: {whole}, cut short: {cut}");
    assert!(cut > 0, "no pipeline met a change of leadership");
    c.agree().await;
}
