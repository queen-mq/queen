//! A feed whose namespace moves. A position is a place in the log of one raft
//! group; a reader keeps it, also in a KV row of the namespace, which moves
//! with it. Until 2026-12-29 the group the namespace moved to took the number
//! for a place in its own log. With a shorter log it answered an empty page
//! that said "caught up", and the reader skipped every message pushed until
//! that log was as long. With a longer one it gave messages again, or skipped
//! some of them. Both without an error.

use super::*;
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::tests::retry::api_until_answered;
use std::sync::Mutex;

const PATH: &str = "/api/v1/feed";

fn router_of(gs: &[Arc<RaftFacade>]) -> GroupRouter {
    GroupRouter::with_namespaces(
        gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    )
}

/// A queue `invoices` in namespace `billing` of group 0, and what makes the
/// two logs as long as the test wants: `n0` entries more in group 0, `n1` in
/// group 1.
async fn two_logs(gs: &[Arc<RaftFacade>], n0: u64, n1: u64) {
    for (g, n) in [(0, n0), (1, n1)] {
        for i in 0..n {
            let ops = json!([{"op":"put","ns":"filler","key":"k","value":i,"forever":true}]);
            // Straight to the group's log, whatever the namespace.
            let put = kv(&*gs[g], ops).await;
            assert!(put.is_ok() || g != 0, "{put:?}");
        }
    }
    let (s, b) = api(
        &*gs[0],
        "POST",
        "/api/v1/configure",
        json!({"queue": "invoices", "namespace": "billing"}),
    )
    .await;
    assert!(s < 300, "configure: {s} {b}");
}

/// Messages `from..to`, one push each, over three partitions.
async fn pushes(r: &dyn Rsm, from: u64, to: u64) {
    for n in from..to {
        let out = push(r, json!([item("invoices", &format!("p{}", n % 3), n)]))
            .await
            .expect("push");
        assert_eq!(out[0]["status"], "queued", "{out:?}");
    }
}

/// A reader of the feed as the SDKs are: it keeps `next`, and nothing else.
struct Reader {
    ask: Value,
    at: Value,
    /// The least position that can come: they only go up.
    least: u64,
    /// The last `resolvedTs`: it never goes back.
    clock: String,
}

impl Reader {
    fn new(from: Value) -> Reader {
        Reader {
            ask: json!({"namespace": "billing"}),
            at: from,
            least: 0,
            clock: String::new(),
        }
    }

    async fn page(&mut self, r: &dyn Rsm, most: usize) -> (Vec<u64>, bool) {
        let mut body = self.ask.clone();
        body["from"] = self.at.clone();
        body["maxRecords"] = json!(most);
        // Asked again on a 503, as an SDK does.
        let ask = ApiReq {
            method: "POST".into(),
            path: PATH.into(),
            query: None,
            body: body.to_string().into_bytes(),
        };
        let out = api_until_answered(r, ctx(), ask).await;
        let out = out.unwrap_or_else(|e| panic!("from {}: {e}", self.at));
        let b = parse(&out.body);
        assert_eq!(out.status, 200, "from {}: {b}", self.at);
        let mut got = Vec::new();
        for e in b["entries"].as_array().expect("entries") {
            let position = e["position"].as_u64().expect("a position");
            // The messages of one entry of the log share its position.
            assert!(position >= self.least, "{position} < {}: {b}", self.least);
            self.least = position;
            got.push(e["payload"]["n"].as_u64().expect("n"));
        }
        let next = b["next"].as_u64().expect("next");
        let past = self.least + u64::from(!got.is_empty());
        assert!(next >= past, "next {next} < {past}: {b}");
        self.least = next;
        self.at = json!(next);
        let clock = b["resolvedTs"].as_str().expect("resolvedTs").to_string();
        assert!(clock >= self.clock, "{clock} after {}: {b}", self.clock);
        self.clock = clock;
        (got, b["caughtUp"] == true)
    }

    /// Every message there is, in the order given.
    async fn all(&mut self, r: &dyn Rsm) -> Vec<u64> {
        let mut out = Vec::new();
        for _ in 0..200 {
            let (got, caught_up) = self.page(r, 4).await;
            out.extend(got);
            if caught_up {
                return out;
            }
        }
        panic!("never caught up, at {}: {out:?}", self.at);
    }
}

async fn moves(gs: &[Arc<RaftFacade>], id: &str, from: usize, to: usize) -> MoveSpec {
    let sp = spec(id, "billing", from, to);
    mover::run(
        &groups_of(gs, from, to),
        sp.clone(),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    sp
}

/// Three readers: one in the middle of the messages, one at the end of them,
/// one that starts after the move. Each sees every message it has not seen,
/// once, in the order of the pushes, whichever of the two logs is the longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_reads_on_where_it_was_when_its_namespace_moves() {
    for (name, n0, n1) in [("shorter", 400, 0), ("longer", 0, 400), ("alike", 60, 60)] {
        let dir = scratch(&format!("feed-moves-{name}"));
        let gs = open_groups(&dir, 50).await;
        two_logs(&gs, n0, n1).await;
        let router = router_of(&gs);
        pushes(&router, 0, 20).await;
        let mut middle = Reader::new(json!("earliest"));
        assert_eq!(middle.page(&router, 6).await.0, [0, 1, 2, 3, 4, 5]);
        let mut end = Reader::new(json!("earliest"));
        assert_eq!(end.all(&router).await, (0..20).collect::<Vec<_>>());

        moves(&gs, &format!("m-{name}"), 0, 1).await;
        assert_eq!(end.all(&router).await, [0; 0], "{name}: nothing new");
        pushes(&router, 20, 30).await;
        let seen = middle.all(&router).await;
        assert_eq!(seen, (6..30).collect::<Vec<_>>(), "{name}: the middle");
        let seen = end.all(&router).await;
        assert_eq!(seen, (20..30).collect::<Vec<_>>(), "{name}: the end");
        // One that starts now reads the copy, partition by partition.
        let mut seen = Reader::new(json!("earliest")).all(&router).await;
        seen.sort_unstable();
        assert_eq!(seen, (0..30).collect::<Vec<_>>(), "{name}: from the start");

        drop(router);
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The namespace goes on to a third group while the readers stand still: one
/// that stopped in the first group reads the pushes of all three in order. Once
/// the first copy is gone, a position from it is refused, with the reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_reads_through_two_moves_and_says_when_a_copy_is_gone() {
    let dir = scratch("feed-two-moves");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 100, 0).await;
    let router = router_of(&gs);
    pushes(&router, 0, 10).await;
    let mut middle = Reader::new(json!("earliest"));
    assert_eq!(middle.page(&router, 3).await.0, [0, 1, 2]);
    let old = middle.at.clone();
    let mut end = Reader::new(json!("earliest"));
    end.all(&router).await;
    let first = moves(&gs, "m-1", 0, 1).await;
    pushes(&router, 10, 20).await;
    moves(&gs, "m-2", 1, 2).await;
    pushes(&router, 20, 30).await;
    let seen = middle.all(&router).await;
    assert_eq!(seen, (3..30).collect::<Vec<_>>(), "through both moves");
    let seen = end.all(&router).await;
    assert_eq!(
        seen,
        (10..30).collect::<Vec<_>>(),
        "from the end of the first"
    );

    let mut chunks = 0;
    while !mover::cleanup(&*gs[0], &first, 1000)
        .await
        .expect("cleanup")
    {
        chunks += 1;
        assert!(chunks < 100, "never cleaned");
    }
    let ask = ApiReq {
        method: "POST".into(),
        path: PATH.into(),
        query: None,
        body: json!({"namespace": "billing", "from": old})
            .to_string()
            .into_bytes(),
    };
    match router.api(ctx(), ask).await {
        Err(RsmError::Rejected { code, message }) => {
            assert_eq!(code, crate::namespaces::FEED_GONE, "{message}");
        }
        other => panic!("a position whose log is gone: {other:?}"),
    }
    pushes(&router, 30, 33).await;
    assert_eq!(middle.all(&router).await, [30, 31, 32], "it is past it");

    // A position that no log here can have given.
    let far = json!({"namespace": "billing", "from": 1u64 << 50});
    let (s, b) = api(&router, "POST", PATH, far).await;
    assert_eq!(s, 503, "{b}");
    assert_eq!(b["code"], "feed_position_ahead", "{b}");

    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A home moves with every namespace that has no row of its own. A reader of
/// one of those, a reader of a queue by its name, and one of the whole home
/// read on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_feeds_of_a_home_that_moves_read_on() {
    let dir = scratch("feed-home-moves");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 200, 0).await;
    let router = router_of(&gs);
    pushes(&router, 0, 12).await;
    let mut readers = [
        ("the namespace", json!({"namespace": "billing"})),
        ("the queue", json!({"queues": ["invoices"]})),
        ("the home", json!({})),
    ]
    .map(|(name, ask)| {
        let reader = Reader {
            ask,
            ..Reader::new(json!("earliest"))
        };
        (name, reader)
    });
    for (name, r) in &mut readers {
        assert_eq!(r.page(&router, 5).await.0, [0, 1, 2, 3, 4], "{name}");
    }
    mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-home", "", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    pushes(&router, 12, 20).await;
    for (name, r) in &mut readers {
        let seen = r.all(&router).await;
        assert_eq!(seen, (5..20).collect::<Vec<_>>(), "{name}");
    }
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A writer and three readers that never stop, while the namespace goes
/// 0 -> 1 -> 2 -> 0 -> 1. Each reader gets every message once, in the order
/// the writer had them answered; its positions only go up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_and_a_writer_go_on_while_a_namespace_moves_around() {
    let dir = scratch("feed-moves-live");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 300, 0).await;
    let router = Arc::new(router_of(&gs));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sent = Arc::new(AtomicU64::new(0));
    // Every message is counted in `sent`: a reader that stops before that can
    // miss the last one, which was on its way.
    let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (router, stop, sent) = (router.clone(), stop.clone(), sent.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                let n = sent.load(Ordering::SeqCst);
                let items = json!([item("invoices", &format!("p{}", n % 3), n)]);
                // Sent again until it is answered: its id makes it one message.
                let out = until_answered(ctx(), |cx| {
                    let (router, items) = (router.clone(), items.clone());
                    async move {
                        let raw = json!({ "items": items }).to_string().into_bytes();
                        router.push(cx, PushReq { raw }).await
                    }
                })
                .await
                .expect("push");
                let status = parse(&out.body)[0]["status"].clone();
                assert!(status == "queued" || status == "duplicate", "{}", out.body);
                sent.fetch_add(1, Ordering::SeqCst);
            }
        })
    };
    let read: Vec<Arc<AtomicU64>> = (0..3).map(|_| Arc::default()).collect();
    let readers: Vec<_> = [1usize, 7, 200]
        .into_iter()
        .zip(read.clone())
        .map(|(most, read)| {
            let (router, ended, sent) = (router.clone(), ended.clone(), sent.clone());
            tokio::spawn(async move {
                let mut reader = Reader::new(json!("earliest"));
                reader.ask["maxWaitMs"] = json!(20);
                let mut seen: Vec<u64> = Vec::new();
                loop {
                    let over = ended.load(Ordering::SeqCst);
                    let (got, caught_up) = reader.page(&*router, most).await;
                    seen.extend(got);
                    read.store(seen.len() as u64, Ordering::SeqCst);
                    if over && caught_up && seen.len() as u64 >= sent.load(Ordering::SeqCst) {
                        return (most, seen);
                    }
                }
            })
        })
        .collect();
    for (i, (from, to)) in [(0, 1), (1, 2), (2, 0), (0, 1)].into_iter().enumerate() {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let sp = moves(&gs, &format!("m-live-{i}"), from, to).await;
        // The copy goes before the namespace can come back, once every reader
        // is past it (it stays an hour by default): each has read a message
        // pushed after the move. The one sent next can still be from before.
        let past = sent.load(Ordering::SeqCst) + 2;
        let began = Instant::now();
        while read.iter().any(|n| n.load(Ordering::SeqCst) < past) {
            assert!(
                began.elapsed() < Duration::from_secs(60),
                "{past}: {read:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        while !mover::cleanup(&*gs[from], &sp, 1000)
            .await
            .expect("cleanup")
        {}
    }
    stop.store(true, Ordering::SeqCst);
    writer.await.expect("the writer");
    ended.store(true, Ordering::SeqCst);
    let n = sent.load(Ordering::SeqCst);
    for r in readers {
        let (most, seen) = r.await.expect("a reader");
        assert_eq!(seen, (0..n).collect::<Vec<_>>(), "pages of {most}");
    }
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A move ends in the middle of a read: after the read was found to be this
/// group's, and before its rows were read. The queues sleep by then, and the
/// page would be an empty one that is past all that the reader has not seen.
/// Held there by the room its answer needs, which the test has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_ends_during_a_read_hides_nothing_from_it() {
    use crate::membudget::ByteBudget;
    let dir = scratch("feed-move-in-read");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 50, 0).await;
    let router = router_of(&gs);
    let mut read = 0;
    // A read waits for 2 s: on a machine that needs longer to end the move,
    // the next one is tried.
    for (i, (from, to)) in [(0, 1), (1, 2), (2, 0), (0, 1)].into_iter().enumerate() {
        let first = i as u64 * 10;
        pushes(&router, first, first + 10).await;
        let mut reader = Reader::new(json!("now"));
        reader.page(&router, 4).await;
        pushes(&router, first + 100, first + 105).await;

        let budget = ByteBudget::new("held", 64 << 20);
        let held = budget.try_acquire(64 << 20).expect("all of it");
        let reading = Arc::new(Mutex::new(None));
        let begin = {
            let (source, reading, budget) = (gs[from].clone(), reading.clone(), budget.clone());
            let body = json!({"namespace": "billing", "from": reader.at}).to_string();
            move || {
                let mut cx = ctx();
                cx.answers = Some(crate::rsm::facade::pop_stream::Budget(budget));
                let ask = ApiReq {
                    method: "POST".into(),
                    path: PATH.into(),
                    query: None,
                    body: body.into_bytes(),
                };
                let read = tokio::spawn(async move { source.api(cx, ask).await });
                *reading.lock().unwrap() = Some(read);
            }
        };
        let begin = Mutex::new(Some(begin));
        let sp = spec(&format!("m-read-{i}"), "billing", from, to);
        let groups = groups_of(&gs, from, to);
        mover::run(&groups, sp.clone(), MoveOptions::default(), &|p| {
            if p.step == "frozen" {
                if let Some(begin) = begin.lock().unwrap().take() {
                    begin();
                    // It is judged, and waits.
                    std::thread::sleep(Duration::from_millis(200));
                }
            }
        })
        .await
        .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
        let reading = reading.lock().unwrap().take().expect("begun when frozen");
        let waited = !reading.is_finished();
        drop(held);
        match reading.await.expect("the read") {
            Ok(out) => {
                assert!(waited, "the test did not hold it: {}", out.body);
                let b = parse(&out.body);
                let seen: Vec<_> = b["entries"]
                    .as_array()
                    .expect("entries")
                    .iter()
                    .map(|e| e["payload"]["n"].as_u64().expect("n"))
                    .collect();
                let all: Vec<u64> = (first + 100..first + 105).collect();
                assert_eq!((out.status, seen), (200, all), "{b}");
                read += 1;
            }
            Err(RsmError::Overloaded { .. }) => {}
            Err(e) => panic!("the read: {e}"),
        }
        drop(groups);
        // The router hears of the move, as it does long before a copy goes.
        pushes(&router, first + 200, first + 201).await;
        while !mover::cleanup(&*gs[from], &sp, 1000)
            .await
            .expect("cleanup")
        {}
    }
    assert!(read > 0, "no move ended within a read's wait");
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Group 1 is lost after `billing` moved there, and group 0 takes back the copy
/// it kept. A reader that stood in group 0 reads on. One that read in group 1
/// is told so: what it read last is lost, and group 0's own log would reach
/// its position one day and pass over all that was pushed until then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_that_is_taken_back_refuses_the_positions_of_the_lost_group() {
    let dir = scratch("feed-taken-back");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 50, 0).await;
    let router = router_of(&gs);
    pushes(&router, 0, 10).await;
    let mut middle = Reader::new(json!("earliest"));
    assert_eq!(middle.page(&router, 4).await.0, [0, 1, 2, 3]);
    moves(&gs, "m-lost", 0, 1).await;
    // At the end of the copy, before it is told what group 1 has.
    let mut end = Reader::new(middle.at.clone());
    while owner_row(&*gs[0], "billing")
        .await
        .and_then(|r| r.feed)
        .and_then(|f| f.end)
        .is_none_or(|e| end.at != json!(e.position))
    {
        end.page(&router, 4).await;
    }
    pushes(&router, 10, 14).await;
    let mut there = Reader::new(middle.at.clone());
    assert_eq!(there.all(&router).await, (4..14).collect::<Vec<_>>());

    let lost = owner_row(&*gs[1], "billing").await.expect("a row");
    let back = MoveSpec {
        version: lost.version + 2,
        ..spec("m-lost-taken-back", "billing", 1, 0)
    };
    for op in [
        MoveOp::TakeBack {
            spec: back.clone(),
            undoes: "m-lost".into(),
        },
        MoveOp::Take {
            spec: back,
            kv_next: 0,
            feed: None,
        },
    ] {
        until_answered(ctx(), |cx| gs[0].moving(cx, MoveReq::Write(op.clone())))
            .await
            .expect("taken back");
    }
    // Group 0 alone, as every node is once group 1 is shut out.
    let home = &*gs[0];
    pushes(home, 20, 25).await;
    let seen = middle.all(home).await;
    let all: Vec<u64> = (4..10).chain(20..25).collect();
    assert_eq!(seen, all, "it stood in group 0");
    assert_eq!(end.all(home).await, [20, 21, 22, 23, 24], "at its end");
    let ask = ApiReq {
        method: "POST".into(),
        path: PATH.into(),
        query: None,
        body: json!({"namespace": "billing", "from": there.at})
            .to_string()
            .into_bytes(),
    };
    match home.api(ctx(), ask).await {
        Err(RsmError::Rejected { code, message }) => {
            assert_eq!(code, crate::namespaces::FEED_GONE, "{message}");
        }
        other => panic!("a position of the lost group: {other:?}"),
    }
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A node from before 2026-12-29 sends a take without the last field, and one
/// that does not know it reads the call without it.
#[test]
fn a_take_goes_between_versions() {
    #[derive(serde::Serialize)]
    enum Old {
        #[allow(dead_code)]
        Arrive,
        #[allow(dead_code)]
        Import,
        #[allow(dead_code)]
        Clear,
        Take {
            spec: MoveSpec,
            kv_next: u64,
        },
    }
    let spec = spec("m-old", "billing", 0, 1);
    let take = MoveOp::Take {
        spec: spec.clone(),
        kv_next: 7,
        feed: Some(crate::rsm::moving::FeedEnd {
            position: 9,
            at_us: 11,
        }),
    };
    let new = postcard::to_allocvec(&take).expect("bytes");
    let old = postcard::to_allocvec(&Old::Take {
        spec: spec.clone(),
        kv_next: 7,
    })
    .expect("bytes");
    assert_eq!(new[..old.len()], old[..], "the field is the last");
    assert_eq!(postcard::from_bytes::<MoveOp>(&new).expect("new"), take);
    let read: MoveOp = postcard::from_bytes(&old).expect("a call of an older node");
    let without = MoveOp::Take {
        spec,
        kv_next: 7,
        feed: None,
    };
    assert_eq!(read, without);
}
