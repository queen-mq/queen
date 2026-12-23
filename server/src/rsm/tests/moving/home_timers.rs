//! The timers of a queue that does not exist yet.
//!
//! A timer can be set for any name. The first one that fires makes its queue,
//! in the tenant's home. Until then the timers are the home's, and the home's
//! move takes them along (`owner::home_queues_of`). While they wait, the queue
//! can get its row, or lose it, also in a namespace that lives beside the home
//! and stays there, or in one that lives where the home goes.
//!
//! One node runs three groups. The home is in group 0, and goes to group 1.

use std::collections::BTreeSet;
use std::future::Future;

use super::restored_queues::{configure, delete, has_queue, place};
use super::*;
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::TimersReq;
use crate::rsm::moving::RowCursor;
use crate::rsm::planner::moving::NAMESPACE_HAS_DATA;
use crate::rsm::store::{keys, Keyspace, TypedReads};

/// A timer this far away does not fire during a test (milliseconds).
const FAR: u64 = 600_000;

/// One operation on a timer through `r`, and what is said of it.
async fn timer(r: &dyn Rsm, op: Value) -> Value {
    let req = TimersReq {
        ops: vec![op],
        producer_sub: None,
    };
    let out = until_answered(ctx(), |cx| r.timers_apply(cx, req.clone())).await;
    let out = out.unwrap_or_else(|e| panic!("a timer's call: {e}"));
    out.results[0].clone()
}

/// Set timer `key` of `queue` through `r`, due in `delay_ms`.
async fn set(r: &dyn Rsm, queue: &str, key: &str, delay_ms: u64) {
    let op = json!({"op": "schedule", "queue": queue, "timerKey": key, "delayMs": delay_ms,
                    "txn": format!("tm-{queue}-{key}"), "payload": "e30="});
    let said = timer(r, op).await;
    assert_eq!(said["status"], "scheduled", "{said}");
}

/// How many timers group `g` finds once they are due.
fn indexed(g: &RaftFacade) -> usize {
    g.with_store_for_test(|r| r.scan_timers_due(usize::MAX, &mut |_, _, _, _| true))
}

/// The last offset of each partition of `queue` in group `g`.
fn last_offsets(g: &RaftFacade, queue: &str) -> Vec<i64> {
    g.with_store_for_test(|r| {
        let mut pids = Vec::new();
        r.scan_queue_partitions(TENANT, queue, None, usize::MAX, &mut |pid| {
            pids.push(pid);
            true
        })?;
        let mut out = Vec::new();
        for pid in pids {
            out.extend(r.partition(pid)?.map(|p| p.last_offset));
        }
        Ok(out)
    })
}

/// The home moves to group 1. `meanwhile` runs once the whole copy is there,
/// before the freeze.
async fn the_home_moves(gs: &[Arc<RaftFacade>], meanwhile: impl Future<Output = ()>) {
    let hook = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let opts = MoveOptions {
        before_freeze: Some(hook.clone()),
        ..MoveOptions::default()
    };
    let groups = groups_of(gs, 0, 1);
    let mv = mover::run(&groups, spec("m-home", "", 0, 1), opts, &|_p| {});
    tokio::pin!(mv);
    tokio::select! {
        out = &mut mv => panic!("it ended before its freeze: {:?}", out.map_err(|e| e.message)),
        _ = hook.0.notified() => {}
    }
    meanwhile.await;
    hook.1.notify_one();
    if let Err(e) = mv.await {
        panic!("the home's move: {} {}", e.code, e.message);
    }
}

/// The keep time of the home's copy in group 0 is over, and the copy goes.
async fn the_copy_goes(gs: &[Arc<RaftFacade>]) {
    keep_time_over(&gs[0], "").await;
    let end = Instant::now() + Duration::from_secs(45);
    loop {
        watch(gs, 0).await;
        let row = owner_row(&*gs[0], "").await.expect("the home's row");
        if row.state.is_none() {
            return;
        }
        assert!(Instant::now() < end, "the copy is still there: {row:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The home moves with two due timers of queues that do not exist. One is there
/// before the move, and one is set while the rows are copied. Each fires once,
/// in the group where the home is now, and makes its queue there. Nothing of
/// them is left where the home was.
///
/// Until 2026-12-23 the first one stayed behind for good, where nothing fired
/// it, for the walks of a move left out each queue without a row. The second
/// one came along, for a move follows what is written while it copies. But the
/// walk that deletes the old copy did not see it either: its row and its place
/// in the order of due timers stayed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timer_of_a_queue_that_does_not_exist_yet_goes_with_the_home() {
    let queues = ["letters", "parcels"];
    let dir = scratch("home-timers");
    // No group fires a timer yet.
    let gs = open_groups(&dir, 0).await;
    set(&*gs[0], "letters", "k", 1).await;
    the_home_moves(&gs, set(&*gs[0], "parcels", "k", 1)).await;
    for queue in queues {
        assert!(timer_exists(&gs[1], queue, "k"), "the timer of {queue}");
    }
    let found = (indexed(&gs[0]), indexed(&gs[1]));
    assert_eq!(found, (0, 2), "each is found where it is served");
    close(gs).await;

    let gs = open_groups(&dir, 50).await;
    let fired =
        |queue: &str| !last_offsets(&gs[1], queue).is_empty() && !timer_exists(&gs[1], queue, "k");
    let end = Instant::now() + Duration::from_secs(45);
    while !queues.iter().all(|q| fired(q)) {
        assert!(Instant::now() < end, "they do not fire");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    the_copy_goes(&gs).await;
    for queue in queues {
        assert_eq!(last_offsets(&gs[1], queue), [0], "{queue}: one message");
        assert!(!has_queue(&gs[0], queue), "{queue}: fired in group 0 too");
        let left = timer_exists(&gs[0], queue, "k");
        assert!(!left, "{queue}: its timer is left in group 0");
    }
    assert_eq!(indexed(&gs[0]), 0, "left in the order of due timers");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Namespace `billing` lives beside the home, and stays when the home leaves.
/// While the rows are copied, a queue is made in it whose timer was there
/// before, and one of its queues is deleted whose timer still waits. The first
/// timer is `billing`'s from then on, and stays with it. The second one is the
/// home's from then on, and goes with it.
///
/// Nothing writes the two timers at that moment. A move that followed only the
/// writes of timers would lack the second one in the target, and end
/// `copy_differs`. It would also leave a copy of the first one there, which
/// would fire as well once that queue is deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_beside_the_home_is_made_or_deleted_while_the_home_moves() {
    let dir = scratch("home-timers-beside");
    let gs = open_groups(&dir, 50).await;
    let r = router_of(&gs);
    place(&r, "billing", 0).await;
    set(&r, "orders", "k", FAR).await;
    configure(&r, "invoices", "billing").await;
    set(&r, "invoices", "k", FAR).await;

    the_home_moves(&gs, async {
        configure(&r, "orders", "billing").await;
        delete(&r, "invoices").await;
    })
    .await;
    let has = |queue: &str| [0, 1].map(|g| timer_exists(&gs[g], queue, "k"));
    assert_eq!(has("orders"), [true, false], "its queue is in group 0");
    assert!(has("invoices")[1], "it goes with the home");
    the_copy_goes(&gs).await;
    assert_eq!(has("orders"), [true, false], "its queue is in group 0");
    assert_eq!(has("invoices"), [false, true], "the home is in group 1");
    assert_eq!((indexed(&gs[0]), indexed(&gs[1])), (1, 1));
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Three groups, `billing` in group 1, and there a timer of its queue `orders`,
/// which is deleted.
async fn orders_deleted(dir: &Path) -> (Vec<Arc<RaftFacade>>, GroupRouter) {
    let gs = open_groups(dir, 50).await;
    let r = router_of(&gs);
    place(&r, "billing", 1).await;
    configure(&r, "orders", "billing").await;
    set(&r, "orders", "k", FAR).await;
    delete(&r, "orders").await;
    assert!(!has_queue(&gs[1], "orders"));
    assert!(timer_exists(&gs[1], "orders", "k"), "a delete leaves it");
    (gs, r)
}

/// The home does not come to a group where a namespace lives that had such a
/// queue: its timers wait there for the queue to be made again, and the home's
/// copy begins with the delete of what is the home's. The refusal says so. Once
/// the queue is there again, its timers are the namespace's, and the home comes
/// beside them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_home_does_not_come_where_a_namespace_has_timers_of_a_deleted_queue() {
    let dir = scratch("home-timers-held");
    let (gs, r) = orders_deleted(&dir).await;
    let e = mover::run(
        &groups_of(&gs, 0, 1),
        spec("m-held", "", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .expect_err("a timer waits there");
    assert_eq!(e.code, NAMESPACE_HAS_DATA, "{}", e.message);
    assert!(e.message.contains("queue \"orders\""), "{}", e.message);
    assert!(timer_exists(&gs[1], "orders", "k"), "it still waits");

    configure(&r, "orders", "billing").await;
    moves_of(&gs, "m-home", "", 0, 1).await;
    assert!(timer_exists(&gs[1], "orders", "k"), "it is `billing`'s");
    assert_eq!(indexed(&gs[1]), 1, "and is found when it is due");
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Where no namespace of the tenant lives, nothing can reach such timers any
/// more: a call for that queue goes to the home, or to the queue's namespace.
/// They do not keep the home away, and go when it comes. `billing` left this one
/// behind as it moved on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timers_that_nothing_can_reach_do_not_keep_the_home_away() {
    let dir = scratch("home-timers-alone");
    let (gs, r) = orders_deleted(&dir).await;
    moves_of(&gs, "m-billing", "billing", 1, 2).await;
    keep_time_over(&gs[1], "billing").await;
    copy_goes(&gs, 1, "billing").await;
    assert!(timer_exists(&gs[1], "orders", "k"), "it is left behind");

    moves_of(&gs, "m-home", "", 0, 1).await;
    assert!(!timer_exists(&gs[1], "orders", "k"));
    assert_eq!(indexed(&gs[1]), 0);
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Page by page
// ---------------------------------------------------------------------------

/// Where queue `parcels` is. Its timers are `a`, `b` and `c`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Parcels {
    /// It does not exist.
    Nowhere,
    /// In the home.
    Home,
    /// In `billing`, which lives beside the home, and stays there.
    Billing,
    /// It does not exist, and its timers are cancelled.
    NoTimers,
}

/// Queue `parcels` of group `g` goes `to` another place.
async fn parcels_go(g: &RaftFacade, to: Parcels) {
    if has_queue(g, "parcels") {
        delete(g, "parcels").await;
    }
    match to {
        Parcels::Home => configure(g, "parcels", "").await,
        Parcels::Billing => configure(g, "parcels", "billing").await,
        Parcels::Nowhere | Parcels::NoTimers => {}
    }
    for key in ["a", "b", "c"] {
        if to == Parcels::NoTimers {
            let op = json!({"op": "cancel", "queue": "parcels", "timerKey": key});
            timer(g, op).await;
        } else if !timer_exists(g, "parcels", key) {
            set(g, "parcels", key, FAR).await;
        }
    }
}

/// The timers in a copy of the home in group `g`, made as the driver of move
/// `id` makes one: a row a page, and then what has changed meanwhile. After page
/// `last` queue `parcels` goes `to` another place. `None`: there is no such
/// page.
async fn copied(g: &RaftFacade, id: &str, last: usize, to: Parcels) -> Option<Vec<String>> {
    let ask = |req: MoveReq| async move {
        let out = g.moving(ctx(), req).await;
        out.unwrap_or_else(|e| panic!("{id}: {e}"))
    };
    ask(MoveReq::Follow {
        tenant: TENANT.into(),
        namespace: String::new(),
        move_id: id.into(),
        copy: 1,
    })
    .await;
    let mut held = BTreeSet::new();
    let mut pages = 0;
    let mut cursor = Some(RowCursor::default());
    while let Some(from) = cursor {
        let page = MoveReq::Rows {
            tenant: TENANT.into(),
            namespace: String::new(),
            cursor: from,
            max_bytes: 1,
            at_least: 0,
            cut: Vec::new(),
        };
        let MoveOut::Rows { rows, next, .. } = ask(page).await else {
            panic!("{id}: not a page of rows");
        };
        for row in rows {
            assert!(held.insert((row.ks, row.key)), "{id}: a row came twice");
        }
        if pages == last {
            parcels_go(g, to).await;
        }
        pages += 1;
        cursor = next;
    }
    let mut got = 0;
    loop {
        let changes = MoveReq::Changes {
            tenant: TENANT.into(),
            namespace: String::new(),
            move_id: id.into(),
            max_rows: 1,
            partitions: false,
            cut: Vec::new(),
            got,
        };
        let MoveOut::Changes { rows, left, answer } = ask(changes).await else {
            panic!("{id}: not what has changed");
        };
        for row in rows {
            let key = (row.ks, row.key);
            match row.value {
                Some(_) => held.insert(key),
                None => held.remove(&key),
            };
        }
        if left == 0 {
            break;
        }
        got = answer;
    }
    ask(MoveReq::Unfollow { move_id: id.into() }).await;
    let timers = held
        .into_iter()
        .filter(|(ks, _)| *ks == Keyspace::Timers.slot() as u8)
        .filter_map(|(_, key)| keys::timers_parts(&key))
        .map(|(_, _, key)| key)
        .collect();
    (pages > last).then_some(timers)
}

/// The rows of a home are copied page by page, and a page can end anywhere. Here
/// each row is a page, and after each of them in turn queue `parcels` gets its
/// row or loses it, or its timers are cancelled. No page brings a row that an
/// earlier one brought. What the pages and the changes give together is each
/// timer that is the home's by then, and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_can_end_among_the_timers_of_a_queue_that_comes_or_goes() {
    let dir = scratch("home-timers-pages");
    let gs = open_groups(&dir, 50).await;
    place(&router_of(&gs), "billing", 0).await;
    let g: &RaftFacade = &gs[0];
    // The home's queues before and after it.
    configure(g, "letters", "").await;
    configure(g, "visits", "").await;
    let all = ["a", "b", "c"];
    let cases: [(Parcels, Parcels, &[&str]); 5] = [
        (Parcels::Nowhere, Parcels::Home, &all),
        (Parcels::Nowhere, Parcels::Billing, &[]),
        (Parcels::Nowhere, Parcels::NoTimers, &[]),
        (Parcels::Home, Parcels::Nowhere, &all),
        (Parcels::Billing, Parcels::Nowhere, &all),
    ];
    let mut copies = 0;
    for (from, to, its) in cases {
        for last in 0.. {
            parcels_go(g, from).await;
            copies += 1;
            let id = format!("m-{copies}");
            let Some(timers) = copied(g, &id, last, to).await else {
                break;
            };
            assert_eq!(timers, its, "{from:?}, then {to:?} after page {last}");
        }
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
