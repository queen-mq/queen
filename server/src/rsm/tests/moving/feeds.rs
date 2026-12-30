//! A feed whose namespace moves. A position is a place in the log of one raft
//! group; a reader keeps it, also in a KV row of the namespace, which moves
//! with it. Until 2026-12-29 the group the namespace moved to took the number
//! for a place in its own log. With a shorter log it answered an empty page
//! that said "caught up", and the reader skipped every message pushed until
//! that log was as long. With a longer one it gave messages again, or skipped
//! some of them. Both without an error.
//!
//! And a feed is of one sub-cluster. A call that selects queues of two is
//! refused. Until 2026-12-30 one without a namespace that named no queue, or
//! only patterns, was answered with the queues of the tenant's home, and a
//! reader of everything passed over the messages of a namespace that left it.

use super::restored_queues::{configure, kv_done, place};
use super::*;
use crate::namespaces::{feed_floor, CROSS_NAMESPACE, FEED_GONE};
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::ApiOut;
use crate::rsm::moving::FEED_MARGIN;
use crate::rsm::planner::catalog::CatalogOp;
use crate::rsm::store::TypedReads;
use crate::rsm::tests::retry::api_until_answered;
use std::ops::Range;
use std::sync::Mutex;

const PATH: &str = "/api/v1/feed";

fn router_of(gs: &[Arc<RaftFacade>]) -> GroupRouter {
    GroupRouter::with_namespaces(
        gs.iter().map(|f| f.clone() as Arc<dyn Rsm>).collect(),
        TENANT_GROUPS,
        HashMap::new(),
    )
}

/// The last entry of its log that group `g` has applied.
fn applied(g: &RaftFacade) -> u64 {
    g.with_store_for_test(|r| r.applied_index())
}

/// A queue `invoices` in namespace `billing` of group 0, and what makes the
/// two logs as long as the test wants: `n0` entries more in group 0, `n1` in
/// group 1.
async fn two_logs(gs: &[Arc<RaftFacade>], n0: u64, n1: u64) {
    for (g, n) in [(0, n0), (1, n1)] {
        if n == 0 {
            continue;
        }
        // A KV namespace that lives in group `g`: a write to one that lives
        // elsewhere is refused there, and makes no entry.
        let filler = format!("filler-{g}");
        if g != 0 {
            place(&router_of(gs), &filler, g).await;
        }
        let long = applied(&gs[g]) + n;
        for i in 0..n {
            let ops = json!([{"op":"put","ns":filler,"key":"k","value":i,"forever":true}]);
            kv_done(&*gs[g], ops).await;
        }
        let end = Instant::now() + Duration::from_secs(20);
        while applied(&gs[g]) < long {
            assert!(
                Instant::now() < end,
                "the log of group {g} is not {long} long"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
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
    pushes_to(r, "invoices", from..to).await;
}

/// [`pushes`] to `queue`.
async fn pushes_to(r: &dyn Rsm, queue: &str, numbers: Range<u64>) {
    for n in numbers {
        let raw = json!({ "items": [item(queue, &format!("p{}", n % 3), n)] });
        let raw = raw.to_string().into_bytes();
        let push = |cx: ReqCtx| r.push(cx, PushReq { raw: raw.clone() });
        let out = until_answered(ctx(), push).await.expect("push");
        assert_eq!(parse(&out.body)[0]["status"], "queued", "{}", out.body);
    }
}

/// What the feed says to `body`, asked again while it says 503: the messages
/// of the page and where the next one starts, or the code and the text of a
/// refusal.
async fn fed(r: &dyn Rsm, body: &Value) -> Result<(Vec<u64>, u64), (String, String)> {
    let ask = ApiReq {
        method: "POST".into(),
        path: PATH.into(),
        query: None,
        body: body.to_string().into_bytes(),
    };
    match api_until_answered(r, ctx(), ask).await {
        Ok(out) => {
            let page = parse(&out.body);
            assert_eq!(out.status, 200, "{body}: {page}");
            Ok((numbers_of(&page), page["next"].as_u64().expect("next")))
        }
        Err(RsmError::Rejected { code, message }) => Err((code, message)),
        Err(e) => panic!("{body}: {e}"),
    }
}

/// The messages of a page.
fn numbers_of(page: &Value) -> Vec<u64> {
    let entries = page["entries"].as_array().expect("entries").iter();
    entries
        .map(|e| e["payload"]["n"].as_u64().expect("n"))
        .collect()
}

/// The text of the refusal of `body`, a call that selects queues of two
/// sub-clusters.
async fn crosses(r: &dyn Rsm, body: Value) -> String {
    match fed(r, &body).await {
        Err((code, message)) if code == CROSS_NAMESPACE => message,
        other => panic!("{body} is of two sub-clusters: {other:?}"),
    }
}

/// The text of the refusal of `body`, a call from a position that no log here
/// can read on from.
async fn gone(r: &dyn Rsm, body: Value) -> String {
    match fed(r, &body).await {
        Err((code, message)) if code == FEED_GONE => message,
        other => panic!("{body} starts nowhere: {other:?}"),
    }
}

/// Deletes the copy that move `sp` left in group `g`.
async fn cleaned(g: &RaftFacade, sp: &MoveSpec) {
    let mut chunks = 0;
    while !mover::cleanup(g, sp, 1000).await.expect("cleanup") {
        chunks += 1;
        assert!(chunks < 100, "never cleaned");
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
    /// A reader of what `ask` selects, from the first message there is.
    fn asking(ask: Value) -> Reader {
        Reader {
            ask,
            ..Reader::new(json!("earliest"))
        }
    }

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
        match (applied(&gs[1]), applied(&gs[0])) {
            (new, old) if name == "shorter" => assert!(new + 300 < old, "{new}, {old}"),
            (new, old) if name == "longer" => assert!(new > old + 300, "{new}, {old}"),
            (new, old) => assert!(new.abs_diff(old) < 60, "{new}, {old}"),
        }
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

/// Move `billing` from group `from` to `to` while a read of `body` in `from`
/// has begun and has read no row yet: it is held by the room its answer needs,
/// which the test has until the move is over. The move, whether the read was
/// held all along, and what it answered then.
async fn read_through_a_move(
    gs: &[Arc<RaftFacade>],
    id: &str,
    (from, to): (usize, usize),
    body: Value,
) -> (MoveSpec, bool, Result<ApiOut, RsmError>) {
    use crate::membudget::ByteBudget;
    let budget = ByteBudget::new("held", 64 << 20);
    let held = budget.try_acquire(64 << 20).expect("all of it");
    let reading = Arc::new(Mutex::new(None));
    let begin = {
        let (source, reading, budget) = (gs[from].clone(), reading.clone(), budget.clone());
        move || {
            let mut cx = ctx();
            cx.answers = Some(crate::rsm::facade::pop_stream::Budget(budget));
            let ask = ApiReq {
                method: "POST".into(),
                path: PATH.into(),
                query: None,
                body: body.to_string().into_bytes(),
            };
            let read = tokio::spawn(async move { source.api(cx, ask).await });
            *reading.lock().unwrap() = Some(read);
        }
    };
    let begin = Mutex::new(Some(begin));
    let sp = spec(id, "billing", from, to);
    let groups = groups_of(gs, from, to);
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
    (sp, waited, reading.await.expect("the read"))
}

/// A move ends in the middle of a read: after the read was found to be this
/// group's, and before its rows were read. The queues sleep by then, and the
/// page would be an empty one that is past all that the reader has not seen.
/// Held there by the room its answer needs, which the test has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_ends_during_a_read_hides_nothing_from_it() {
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

        let body = json!({"namespace": "billing", "from": reader.at});
        let (sp, waited, answer) =
            read_through_a_move(&gs, &format!("m-read-{i}"), (from, to), body).await;
        match answer {
            Ok(out) => {
                assert!(waited, "the test did not hold it: {}", out.body);
                let b = parse(&out.body);
                let all: Vec<u64> = (first + 100..first + 105).collect();
                assert_eq!((out.status, numbers_of(&b)), (200, all), "{b}");
                read += 1;
            }
            Err(RsmError::Overloaded { .. }) => {}
            Err(e) => panic!("the read: {e}"),
        }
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

/// `orders` and `letters` are in the tenant's home, `letters` in a namespace
/// with a row of its own there; `invoices` is in `billing`, which is placed in
/// another sub-cluster. A call that selects queues of both is refused, and the
/// text names the queue that a page would leave out. One that selects queues
/// of one sub-cluster is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_that_selects_a_queue_of_another_sub_cluster_is_refused() {
    let dir = scratch("feed-outside");
    let gs = open_groups(&dir, 50).await;
    let router = router_of(&gs);
    configure(&router, "letters", "post").await;
    let here = CatalogOp::PlaceHere {
        namespace: "post".into(),
    };
    let placed = until_answered(ctx(), |cx| gs[0].catalog_change(cx, here.clone())).await;
    placed.expect("a row of its own");
    pushes_to(&router, "orders", 0..3).await;
    pushes_to(&router, "letters", 50..52).await;
    let everything = json!({"from": "earliest"});
    let (seen, _) = fed(&router, &everything).await.expect("one sub-cluster");
    assert_eq!(seen, [0, 1, 2, 50, 51]);
    // A namespace elsewhere has nothing to miss until it has a queue.
    place(&router, "billing", 1).await;
    let (seen, _) = fed(&router, &everything).await.expect("nothing elsewhere");
    assert_eq!(seen, [0, 1, 2, 50, 51]);
    configure(&router, "invoices", "billing").await;
    crosses(&router, everything).await;

    pushes_to(&router, "invoices", 100..103).await;
    for queues in [
        json!(null),
        json!(["*"]),
        json!(["inv*"]),
        json!(["orders", "inv*"]),
    ] {
        for from in [json!("earliest"), json!(1)] {
            let why = crosses(&router, json!({"from": from, "queues": queues})).await;
            assert!(why.contains("queue invoices of namespace billing"), "{why}");
            // Not every caller may see the numbers of the sub-clusters.
            assert!(!why.contains(|c: char| c.is_ascii_digit()), "{why}");
        }
    }
    // A name takes the call to where its queue is, a pattern is of the home.
    let mixed = json!({"from": "earliest", "queues": ["invoices", "ord*"]});
    let why = crosses(&router, mixed).await;
    assert!(why.contains("a pattern without `namespace`"), "{why}");
    assert!(!why.contains(|c: char| c.is_ascii_digit()), "{why}");

    let billing = vec![100, 101, 102];
    for (ask, all) in [
        (json!({"queues": ["ord*"]}), vec![0, 1, 2]),
        (json!({"queues": ["orders"]}), vec![0, 1, 2]),
        (json!({"queues": ["orders", "let*"]}), vec![0, 1, 2, 50, 51]),
        (json!({"queues": ["invoices"]}), billing.clone()),
        (json!({"namespace": "billing"}), billing.clone()),
        (json!({"namespace": "billing", "queues": ["i*"]}), billing),
    ] {
        let mut body = ask.clone();
        body["from"] = json!("earliest");
        let (seen, _) = fed(&router, &body).await.expect("one sub-cluster");
        assert_eq!(seen, all, "{ask}");
    }
    // A stream of a 2.x SDK sends this when it starts, whatever it reads. It
    // gets no message by it, and is refused at the first that would be missing.
    let (seen, next) = fed(&router, &json!({"from": "now"}))
        .await
        .expect("a place");
    assert_eq!(seen, [0; 0]);
    crosses(&router, json!({"from": next})).await;
    crosses(&router, json!({"from": "now", "maxWaitMs": 1})).await;
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A reader of everything is in the middle of the messages of `billing` when
/// that namespace leaves the tenant's home. It is told, and its position stays
/// good: with the namespace it reads on from there, and so it does without one
/// once `billing` is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_of_everything_is_told_when_a_namespace_leaves() {
    let dir = scratch("feed-all-out");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 50, 0).await;
    let router = router_of(&gs);
    pushes(&router, 0, 10).await;
    let mut all = Reader::asking(json!({}));
    assert_eq!(all.page(&router, 4).await.0, [0, 1, 2, 3]);
    let out = moves(&gs, "m-out", 0, 1).await;
    let why = crosses(&router, json!({"from": all.at})).await;
    assert!(why.contains("queue invoices of namespace billing"), "{why}");
    let mut one = Reader::new(all.at.clone());
    assert_eq!(one.all(&router).await, (4..10).collect::<Vec<_>>());

    cleaned(&gs[0], &out).await;
    crosses(&router, json!({"from": all.at})).await;
    moves(&gs, "m-back", 1, 0).await;
    // All of it comes back, in new entries of the home's log: what the reader has
    // had can come again, and with the stamps it had, so that for `Reader` the
    // clock would go back. Nothing is passed over.
    let (mut seen, mut at) = (Vec::new(), all.at.clone());
    loop {
        let page = fed(&router, &json!({"from": at})).await;
        let (got, next) = page.expect("all of it is in the home again");
        if got.is_empty() {
            break;
        }
        seen.extend(got);
        at = json!(next);
    }
    let missed: Vec<u64> = (4..10).filter(|n| !seen.contains(n)).collect();
    assert_eq!(missed, [0; 0], "of {seen:?}");
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `billing` leaves the home in the middle of a read of everything: after the
/// call was found to be whole, and before its rows were read. The page would
/// have none of what the reader has not seen, and be past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_ends_during_a_read_of_everything_is_told() {
    let dir = scratch("feed-all-in-read");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 50, 0).await;
    let router = router_of(&gs);
    let mut told = 0;
    // A read waits for 2 s: on a machine that needs longer to end the move,
    // it is tried once more.
    for i in 0..3 {
        let first = i * 100;
        pushes(&router, first, first + 5).await;
        let (_, at) = fed(&router, &json!({"from": "now"}))
            .await
            .expect("a place");
        pushes(&router, first + 50, first + 55).await;
        let id = format!("m-all-{i}");
        let (sp, waited, answer) = read_through_a_move(&gs, &id, (0, 1), json!({"from": at})).await;
        match answer {
            Err(RsmError::Rejected { code, message }) => {
                assert!(waited, "the test did not hold it: {message}");
                assert_eq!(code, CROSS_NAMESPACE, "{message}");
                told += 1;
            }
            Err(RsmError::Overloaded { .. }) => {}
            other => panic!("5 messages after {at} were passed over: {other:?}"),
        }
        cleaned(&gs[0], &sp).await;
        let back = moves(&gs, &format!("{id}-back"), 1, 0).await;
        cleaned(&gs[1], &back).await;
    }
    assert!(told > 0, "no move ended within a read's wait");
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A namespace that leaves and comes back while one page is read: the call is
/// whole before the page and after it, and the page was read without it. So a
/// call that is judged again is not where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_that_was_away_for_a_moment_is_noticed() {
    let dir = scratch("feed-away-and-back");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 0, 0).await;
    pushes(&*gs[0], 0, 3).await;
    let judged = || gs[0].feed_judged_for_test(ctx(), json!({"from": 1}));
    let before = judged().await;
    assert!(before.starts_with("Ok("), "{before}");
    assert_eq!(judged().await, before, "nothing happened");
    let out = moves(&gs, "m-out", 0, 1).await;
    cleaned(&gs[0], &out).await;
    moves(&gs, "m-back", 1, 0).await;
    let after = judged().await;
    assert!(after.starts_with("Ok("), "{after}");
    assert_ne!(after, before);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A reader waits for a queue by a pattern, and one that it selects is made in
/// another sub-cluster. The wait ends, and the next call says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_over_everything_ends_when_a_queue_is_made_elsewhere() {
    let dir = scratch("feed-wait-outside");
    let gs = open_groups(&dir, 50).await;
    let router = Arc::new(router_of(&gs));
    pushes_to(&*router, "orders", 0..2).await;
    let waiting = {
        let router = router.clone();
        let ask = json!({"queues": ["inv*"], "from": "now", "maxWaitMs": 8000});
        tokio::spawn(async move { fed(&*router, &ask).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!waiting.is_finished(), "nothing to give yet");
    place(&*router, "billing", 1).await;
    configure(&*router, "invoices", "billing").await;
    let made = Instant::now();
    let answer = waiting.await.expect("the wait");
    let (seen, next) = answer.expect("the empty page it had");
    let after = made.elapsed();
    assert!(after < Duration::from_secs(4), "it ended {after:?} later");
    assert_eq!(seen, [0; 0]);
    crosses(&*router, json!({"queues": ["inv*"], "from": next})).await;
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The tenant's home moves away from `billing`, which has a row of its own in
/// it and stays. A reader of everything that stands before the move is told by
/// the new home, and by the copy that the old one keeps, which leaves `billing`
/// out. With one call each it reads on from where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_that_moves_away_from_a_namespace_tells_a_reader_of_everything() {
    let dir = scratch("feed-home-away");
    let gs = open_groups(&dir, 50).await;
    let router = router_of(&gs);
    place(&router, "billing", 0).await;
    configure(&router, "invoices", "billing").await;
    pushes_to(&router, "orders", 0..6).await;
    pushes(&router, 100, 106).await;
    let mut all = Reader::asking(json!({}));
    assert_eq!(all.page(&router, 4).await.0, [0, 1, 2, 3]);
    moves_of(&gs, "m-home", "", 0, 1).await;
    let at = all.at.clone();
    let why = crosses(&router, json!({"from": at})).await;
    assert!(why.contains("queue invoices of namespace billing"), "{why}");
    let why = crosses(&*gs[0], json!({"from": at})).await;
    let from_before = format!("position {at} is from before the tenant's home moved");
    assert!(why.contains(&from_before), "{why}");
    assert!(why.contains("queue invoices of namespace billing"), "{why}");

    let mut orders = Reader::asking(json!({"queues": ["ord*"]}));
    orders.at = at.clone();
    assert_eq!(orders.all(&router).await, [4, 5]);
    let mut billing = Reader::new(at);
    let seen = billing.all(&router).await;
    assert_eq!(seen, (100..106).collect::<Vec<_>>());
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `billing` leaves the home, and later the home moves to where it is. All of
/// the tenant is in one sub-cluster again, and a reader from before is told all
/// the same: what `billing` got there before the home came is before the place
/// where the home's numbers begin, and in no copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_that_joins_a_namespace_tells_a_reader_from_before() {
    let dir = scratch("feed-home-joins");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 50, 0).await;
    let router = router_of(&gs);
    pushes_to(&router, "orders", 0..6).await;
    pushes(&router, 100, 106).await;
    let mut all = Reader::asking(json!({}));
    assert_eq!(all.page(&router, 4).await.0, [0, 1, 2, 3]);
    let out = moves(&gs, "m-out", 0, 1).await;
    cleaned(&gs[0], &out).await;
    pushes(&router, 106, 110).await;
    moves_of(&gs, "m-home", "", 0, 1).await;

    let at = all.at.clone();
    let why = crosses(&router, json!({"from": at})).await;
    assert!(why.contains("queue invoices of namespace billing"), "{why}");
    let mut orders = Reader::asking(json!({"queues": ["orders"]}));
    orders.at = at.clone();
    assert_eq!(orders.all(&router).await, [4, 5]);
    let billing = json!({"namespace": "billing", "from": at});
    match fed(&router, &billing).await {
        Err((code, message)) => assert_eq!(code, FEED_GONE, "{message}"),
        other => panic!("its copy is gone: {other:?}"),
    }
    let mut seen = Reader::asking(json!({})).all(&router).await;
    seen.sort_unstable();
    let whole: Vec<u64> = (0..6).chain(100..110).collect();
    assert_eq!(seen, whole, "both live in one sub-cluster");
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A name and a pattern over queues of the home, and the home moves: the copy
/// it leaves is read by both. By the name alone, only the namespace of the
/// named queue was read there, and what the pattern selects was passed over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_and_a_pattern_read_the_whole_copy_of_a_home() {
    let dir = scratch("feed-name-pattern");
    let gs = open_groups(&dir, 50).await;
    let router = router_of(&gs);
    let in_turn = |numbers: Range<u64>| {
        let router = &router;
        async move {
            for n in numbers {
                let queue = ["orders", "payments"][n as usize % 2];
                pushes_to(router, queue, n..n + 1).await;
            }
        }
    };
    in_turn(0..12).await;
    let mut both = Reader::asking(json!({"queues": ["orders", "pay*"]}));
    assert_eq!(both.page(&router, 4).await.0, [0, 1, 2, 3]);
    moves_of(&gs, "m-home", "", 0, 1).await;
    in_turn(12..18).await;
    let seen = both.all(&router).await;
    assert_eq!(seen, (4..18).collect::<Vec<_>>());
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `billing` was in group 1 and is back in the home. A position of `invoices`
/// from there is asked with a pattern beside the name: the copy in group 1 has
/// `billing` alone, and not what `orders` got in the home meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pattern_is_not_read_from_the_copy_of_a_namespace() {
    let dir = scratch("feed-pattern-copy");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 20, 0).await;
    let router = router_of(&gs);
    pushes(&router, 0, 2).await;
    let out = moves(&gs, "m-out", 0, 1).await;
    cleaned(&gs[0], &out).await;
    pushes(&router, 2, 4).await;
    let mut there = Reader::new(json!("earliest"));
    let mut seen = there.all(&router).await;
    seen.sort_unstable();
    assert_eq!(seen, [0, 1, 2, 3]);
    pushes_to(&router, "orders", 10..13).await;
    pushes(&router, 4, 6).await;
    moves(&gs, "m-back", 1, 0).await;

    let ask = json!({"queues": ["invoices", "ord*"], "from": there.at});
    match fed(&router, &ask).await {
        Err((code, message)) => assert_eq!(code, FEED_GONE, "{message}"),
        other => panic!("10..13 were passed over: {other:?}"),
    }
    assert_eq!(there.all(&router).await, [4, 5], "the namespace reads on");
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

/// A reader waits for a queue, or for a namespace, that does not exist yet: its
/// position is one of the log of the tenant's home. The queue is made in another
/// sub-cluster then, whose log is shorter. Until 2026-12-30 the position was
/// taken for a place in that log, and the reader got empty pages that said
/// "caught up" in place of the queue's messages. It is refused, and says so. A
/// position of the home's log is good for a namespace that was moved out of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_from_before_the_queue_existed_is_not_a_place_in_another_log() {
    let dir = scratch("feed-not-yet");
    let gs = open_groups(&dir, 50).await;
    let router = router_of(&gs);
    pushes_to(&router, "orders", 0..100).await;
    let mut waiting = Vec::new();
    for ask in [
        json!({"queues": ["invoices"]}),
        json!({"namespace": "billing"}),
    ] {
        let mut now = ask.clone();
        now["from"] = json!("now");
        let (seen, next) = fed(&router, &now).await.expect("it can wait for it");
        assert_eq!(seen, [0; 0]);
        waiting.push((ask, next));
    }
    place(&router, "billing", 1).await;
    configure(&router, "invoices", "billing").await;
    pushes_to(&router, "invoices", 0..3).await;
    for (ask, at) in waiting {
        let there = applied(&gs[1]);
        assert!(there + 20 < at, "{there}, {at}: not past the messages");
        let mut on = ask.clone();
        on["from"] = json!(at);
        let why = gone(&router, on).await;
        assert!(why.contains("of the log of another sub-cluster"), "{why}");
        assert_eq!(Reader::asking(ask).all(&router).await, [0, 1, 2]);
    }

    // `letters` is made in the home, and its namespace moves out of it.
    let ask = json!({"queues": ["letters"]});
    let (_, early) = fed(&router, &json!({"queues": ["letters"], "from": "now"}))
        .await
        .expect("it can wait for it");
    configure(&router, "letters", "post").await;
    pushes_to(&router, "letters", 0..3).await;
    moves_of(&gs, "m-post", "post", 0, 1).await;
    pushes_to(&router, "letters", 3..6).await;
    // Where the home's log is after the move: what a 2.x SDK starts from.
    let (_, late) = fed(&router, &json!({"from": "now"}))
        .await
        .expect("a place");
    for (at, first) in [(early, 0), (late, 3)] {
        let mut reader = Reader::asking(ask.clone());
        reader.at = json!(at);
        let seen = reader.all(&router).await;
        assert_eq!(seen, (first..6).collect::<Vec<_>>(), "from {at}");
    }
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A namespace is placed in its tenant's home, as the first topic of a Kafka
/// bucket can be, and that home has moved: its numbers begin above its log. The
/// namespace goes on by them, also once the home has moved on. A reader that
/// waits for one of its queues holds such a number, and so does one that reads
/// the namespace already. Until 2026-12-30 it was taken for an entry of the log:
/// the reader got 503, or pages without its messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_placed_in_a_home_that_moved_goes_on_by_its_numbers() {
    let dir = scratch("feed-placed-home");
    let gs = open_groups(&dir, 50).await;
    let router = router_of(&gs);
    pushes_to(&router, "orders", 0..100).await;
    let now = json!({"queues": ["invoices"], "from": "now"});
    let (_, early) = fed(&router, &now).await.expect("it can wait for it");
    moves_of(&gs, "m-home", "", 0, 1).await;
    configure(&router, "letters", "post").await;
    pushes_to(&router, "letters", 0..4).await;
    let (_, late) = fed(&router, &now).await.expect("it can wait for it");
    let mut letters = Reader::asking(json!({"namespace": "post"}));
    assert_eq!(letters.page(&router, 2).await.0, [0, 1]);

    for ns in ["billing", "post"] {
        place(&router, ns, 1).await;
        let row = owner_row(&*gs[1], ns).await;
        assert!(row.is_some(), "{ns} has a row of its own");
        place(&router, ns, 1).await;
        assert_eq!(owner_row(&*gs[1], ns).await, row, "{ns}, sent again");
    }
    configure(&router, "invoices", "billing").await;
    pushes_to(&router, "invoices", 0..3).await;
    // More than the old home had.
    pushes_to(&router, "orders", 100..250).await;
    for at in [early, late] {
        let mut reader = Reader::asking(json!({"queues": ["invoices"]}));
        reader.at = json!(at);
        assert_eq!(reader.all(&router).await, [0, 1, 2], "from {at}");
    }
    assert_eq!(letters.all(&router).await, [2, 3]);
    moves_of(&gs, "m-on", "", 1, 2).await;
    pushes_to(&router, "letters", 4..6).await;
    assert_eq!(letters.all(&router).await, [4, 5]);
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The positions of a namespace that moved begin above every number that the
/// log of its tenant's home can reach. Until 2026-12-30 they began a million
/// above the last one it had: the home's log got there one day, and a number of
/// it was a place in the other log then. Move after move they only go up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_numbers_of_a_moved_namespace_are_above_every_number_of_the_home() {
    let dir = scratch("feed-floor");
    let gs = open_groups(&dir, 50).await;
    two_logs(&gs, 50, 0).await;
    let router = router_of(&gs);
    pushes(&router, 0, 5).await;
    let mut reader = Reader::new(json!("earliest"));
    assert_eq!(reader.page(&router, 2).await.0, [0, 1]);
    let first = moves(&gs, "m-1", 0, 1).await;
    pushes(&router, 5, 10).await;
    let numbers = owner_row(&*gs[1], "billing").await.and_then(|r| r.feed);
    let numbers = numbers.expect("numbers");
    assert!(numbers.start >= feed_floor(1), "{numbers:?}");
    assert_eq!(reader.all(&router).await, (2..10).collect::<Vec<_>>());

    // Such a number: the home has not given it yet, and then its copy is gone.
    let far = applied(&gs[0]) + FEED_MARGIN + applied(&gs[1]) + 5;
    let far = json!({"namespace": "billing", "from": far});
    let (s, b) = api(&router, "POST", PATH, far.clone()).await;
    assert_eq!((s, &b["code"]), (503, &json!("feed_position_ahead")), "{b}");
    cleaned(&gs[0], &first).await;
    gone(&router, far).await;

    let mut sent = 10;
    for (i, (from, to)) in [(1, 2), (2, 0), (0, 1)].into_iter().enumerate() {
        let before = reader.least;
        let sp = moves(&gs, &format!("m-on-{i}"), from, to).await;
        pushes(&router, sent, sent + 5).await;
        let seen = reader.all(&router).await;
        assert_eq!(seen, (sent..sent + 5).collect::<Vec<_>>(), "{from} -> {to}");
        assert!(reader.least > before, "{} after {before}", reader.least);
        cleaned(&gs[from], &sp).await;
        sent += 5;
    }
    drop(router);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The namespace is taken back from a lost sub-cluster with a high number: the
/// positions that one gave are above this group's clock in microseconds. They
/// are refused all the same, a reader that stood here before reads on, and a
/// position of the home's log is told from both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feed_taken_back_begins_above_all_that_the_lost_group_can_have_given() {
    const LOST: usize = 4000;
    let dir = scratch("feed-back-above");
    let gs = open_groups(&dir, 50).await;
    let router = router_of(&gs);
    place(&router, "billing", 1).await;
    configure(&router, "invoices", "billing").await;
    pushes(&router, 0, 6).await;
    drop(router);
    // Group 1 alone, as every node is once the lost one is shut out.
    let g: &dyn Rsm = &*gs[1];
    let mut reader = Reader::new(json!("earliest"));
    assert_eq!(reader.page(g, 2).await.0, [0, 1]);
    let of = |id: &str, from: usize, to: usize, version: u64| MoveSpec {
        version,
        ..spec(id, "billing", from, to)
    };
    let (out, back) = (of("m-lost", 1, LOST, 2), of("m-back", LOST, 1, 4));
    let freeze = MoveOp::Freeze {
        spec: out.clone(),
        max_ms: 60_000,
    };
    let take_back = MoveOp::TakeBack {
        spec: back.clone(),
        undoes: "m-lost".into(),
    };
    let take = MoveOp::Take {
        spec: back,
        kv_next: 0,
        feed: None,
    };
    let mut end = 0;
    for op in [freeze, MoveOp::GiveAway { spec: out }, take_back, take] {
        until_answered(ctx(), |cx| g.moving(cx, MoveReq::Write(op.clone())))
            .await
            .unwrap_or_else(|e| panic!("{op:?}: {e}"));
        let row = owner_row(g, "billing").await.expect("a row");
        end = end.max(row.feed.and_then(|f| f.end).map_or(0, |e| e.position));
    }
    let clock = gs[1].with_store_for_test(|r| r.last_now_us()) as u64;
    assert!(end > clock, "{end}: below the clock, {clock}");
    pushes(g, 6, 10).await;
    assert_eq!(reader.all(g).await, (2..10).collect::<Vec<_>>());
    let from = |at: u64| json!({"namespace": "billing", "from": at});
    let why = gone(g, from(end + 6)).await;
    assert!(why.contains("the sub-cluster that was lost"), "{why}");
    let why = gone(g, from(6)).await;
    assert!(why.contains("of the log of another sub-cluster"), "{why}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
