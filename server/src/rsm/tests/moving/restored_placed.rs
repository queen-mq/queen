//! A sub-cluster restored from a backup that is older than the placement of a
//! namespace in it. No move tells it of such a namespace. The directory of the
//! tenant's home does, in another sub-cluster, and the restored one asks for it
//! before it serves again (`facade/groups/mover.rs`, `placed_since`).
//!
//! One node runs three groups. One of them comes back from a backup, beside the
//! others as they are by then.

use super::super::cross_sim::{configure, place};
use super::*;
use crate::namespaces::feed_floor;
use crate::rsm::catalog::MoveRow;
use crate::rsm::moving::{FeedNumbers, OwnerRow, OwnerState};
use crate::rsm::planner::catalog::CatalogOp;
use crate::rsm::store::TypedReads;

/// The folder of group `g` under `dir`, and what in it is another group's.
fn data_of(dir: &Path, g: usize) -> (PathBuf, &'static [&'static str]) {
    match g {
        0 => (dir.to_path_buf(), &["groups"]),
        _ => (dir.join("groups").join(format!("g{g}")), &[]),
    }
}

/// Back group `g` up to `backup`, and open the groups again.
async fn backed_up(
    gs: Vec<Arc<RaftFacade>>,
    dir: &Path,
    g: usize,
    backup: &Path,
) -> Vec<Arc<RaftFacade>> {
    close(gs).await;
    let (data, skip) = data_of(dir, g);
    copy_dir(&data, backup, skip);
    open_groups(dir, 50).await
}

/// Bring group `g` back from `backup`, beside the others as they are now. It is
/// held, and not checked yet.
async fn restored(
    gs: Vec<Arc<RaftFacade>>,
    dir: &Path,
    g: usize,
    backup: &Path,
) -> Vec<Arc<RaftFacade>> {
    close(gs).await;
    let (data, keep) = data_of(dir, g);
    restore_dir(backup, &data, keep);
    let gs = open_groups(dir, 50).await;
    gs[g].hold_for_restore();
    gs
}

/// Group `me`, which is not the tenant's home now, checks the catalog's
/// `moves`.
async fn check(gs: &[Arc<RaftFacade>], me: usize, moves: &[MoveRow]) -> mover::RestoreChecked {
    let g: &dyn Rsm = &*gs[me];
    let of = |m: &MoveRow| groups_of(gs, m.from, m.to);
    mover::check_after_restore(g, g, me, moves, &of, &others(gs, me), &|_| false)
        .await
        .unwrap_or_else(|e| panic!("check: {} {}", e.code, e.message))
}

/// The row, at `version`, of a namespace that was placed in group 1.
fn placed_in_1(version: u64) -> OwnerRow {
    OwnerRow {
        feed: Some(FeedNumbers {
            start: feed_floor(1),
            ..Default::default()
        }),
        ..OwnerRow::active(1, version)
    }
}

/// Whether group `g` has a queue named `queue`.
fn has_queue(g: &RaftFacade, queue: &str) -> bool {
    g.with_store_for_test(|r| Ok(r.queue(TENANT, queue)?.is_some()))
}

/// `billing` was placed in group 0, where it lived as a part of its tenant's
/// home, and then the home moved to group 1. Group 0 comes back from a backup
/// made before both. Until 2026-12-23 it took `billing` for a part of the home
/// that had left: it deleted all that it had of it, the only copy there was,
/// and sent the calls that the home sent it back to the home. Now `billing` has
/// its row again before the home is marked as gone, and is served with what the
/// backup has of it: its messages, and its timer, which is still found when it
/// is due.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_group_keeps_what_was_placed_there_after_its_backup() {
    let dir = scratch("restored-placed");
    let backup = scratch("restored-placed-backup");
    let gs = open_groups(&dir, 50).await;
    billing_workload(&*gs[0]).await;
    // A queue of the home, which leaves with it.
    let (s, b) = api(
        &*gs[0],
        "POST",
        "/api/v1/configure",
        json!({"queue": "letters"}),
    )
    .await;
    assert!(s < 300, "{s} {b}");
    let gs = backed_up(gs, &dir, 0, &backup).await;
    let here = CatalogOp::PlaceHere {
        namespace: "billing".into(),
    };
    gs[0].catalog_change(ctx(), here).await.expect("placed");
    moves_of(&gs, "m-home", "", 0, 1).await;
    serves(&gs, 0, "the home has left").await;

    let gs = restored(gs, &dir, 0, &backup).await;
    assert_eq!(owner_row(&*gs[0], "billing").await, None, "an older backup");
    let had = rows_of(&gs[0], "billing");
    let home = MoveRow {
        namespace: String::new(),
        home: true,
        ..given_away("m-home", 0, 1)
    };
    let out = check(&gs, 0, &[home]).await;
    assert_eq!(out.away, [""], "{out:?}");
    assert!(out.held.is_empty(), "{out:?}");
    let row = owner_row(&*gs[0], "billing").await;
    assert_eq!(row, Some(OwnerRow::active(0, 2)), "as the home names it");

    // The stale rows of the home go, and none of `billing`.
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let row = owner_row(&*gs[0], "").await.expect("the home's row");
        if row.state.is_none() {
            break;
        }
        assert!(Instant::now() < end, "the stale home is there: {row:?}");
        watch(&gs, 0).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!has_queue(&gs[0], "letters") && has_queue(&gs[1], "letters"));
    assert_eq!(rows_of(&gs[0], "billing"), had);
    let due = gs[0].with_store_for_test(|r| r.scan_timers_due(10, &mut |_, _, _, _| true));
    assert_eq!(due, 1, "its timer is found when it is due");

    serves(&gs, 0, "restored").await;
    let r = router_of(&gs);
    let got = pop(&r, "billing.invoices", None, 5).await.expect("pop");
    let messages = got["messages"].as_array().map(Vec::len);
    assert_eq!(messages, Some(5), "through the home: {got}");
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&backup);
}

/// `billing` was placed in group 1 after the backup that group 1 comes back
/// from. The home, in group 0, sends the calls for it there. Until 2026-12-23
/// group 1 did not know it and sent them back to the home: they all failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_group_serves_what_was_placed_there_after_its_backup() {
    let dir = scratch("restored-away");
    let backup = scratch("restored-away-backup");
    let gs = open_groups(&dir, 50).await;
    let gs = backed_up(gs, &dir, 1, &backup).await;
    let r = router_of(&gs);
    place(&r, "billing", 1).await;
    drop(r);
    let row = owner_row(&*gs[1], "billing").await;
    assert_eq!(row, Some(placed_in_1(1)), "as it was placed");

    let gs = restored(gs, &dir, 1, &backup).await;
    assert_eq!(owner_row(&*gs[1], "billing").await, None, "an older backup");
    let out = check(&gs, 1, &[]).await;
    assert_eq!(out, mover::RestoreChecked::default());
    let row = owner_row(&*gs[1], "billing").await;
    assert_eq!(
        row,
        Some(placed_in_1(1)),
        "as the home names it, and as it was"
    );

    let r = router_of(&gs);
    configure(&r, "orders", "billing").await;
    let sent = push(&r, json!([item("orders", "p0", 1)])).await;
    let sent = sent.expect("push");
    assert_eq!(sent[0]["status"], "queued", "{sent:?}");
    assert!(has_queue(&gs[1], "orders") && !has_queue(&gs[0], "orders"));
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&backup);
}

/// The home names a namespace that came to group 1 by a move as it names one
/// that was placed there. A group 1 from before that move has less of it than
/// it served, and still holds it until a person decides: that the home names
/// the place must not make the namespace active.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_group_still_holds_what_came_by_a_move() {
    let dir = scratch("restored-came");
    let gs = open_groups(&dir, 50).await;
    billing_workload(&*gs[0]).await;
    moves(&gs, "m-in", 0, 1).await;
    keep_time_over(&gs[0], "billing").await;
    copy_goes(&gs, 0, "billing").await;
    let named = owner_row(&*gs[0], "billing").await.expect("a row");
    assert_eq!((named.group, named.state), (1, None), "{named:?}");

    set_owner_row(&gs[1], "billing", |_| None).await;
    gs[1].hold_for_restore();
    let out = check(&gs, 1, &[given_away("m-in", 0, 1)]).await;
    assert_eq!(out.held, ["billing"], "{out:?}");
    let row = owner_row(&*gs[1], "billing").await.expect("a row");
    assert_eq!(row.state, Some(OwnerState::Frozen), "{row:?}");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The groups of [`open_groups`], where no timer fires and no expired KV row is
/// deleted.
async fn open_still(dir: &Path) -> Vec<Arc<RaftFacade>> {
    open_groups_with(dir, 0, &|b| b.kv_sweep_every_ms = 3_600_000).await
}

/// After the backup of group 0, `billing` left it for group 1, the tenant's home
/// did too, and `billing` came back by a move. Group 1 still keeps the copy that
/// it moved from, and its row says `moved`: no directory names a place for
/// `billing`. The restored group 0 has it as a part of the home. It holds
/// `billing` until a person releases it, and what it has of the home is stale.
/// Until 2026-12-23 the home was judged first, while `billing` had no row of its
/// own yet: its rows left the indexes of what is due with those of the home. It
/// was released, its timer never fired, and its KV row never expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_came_back_by_a_move_is_whole_once_it_is_released() {
    let dir = scratch("restored-back");
    let backup = scratch("restored-back-backup");
    let (data, others_data) = data_of(&dir, 0);
    let gs = open_still(&dir).await;
    billing_workload(&*gs[0]).await;
    // Both are due almost at once, and stay as they are until the groups are
    // opened as usual, after the release.
    configure_q(&*gs[0], "billing.soon", json!({})).await;
    let timer = json!({"op": "schedule", "queue": "billing.soon", "timerKey": "soon",
                       "delayMs": 1, "txn": "tm-soon", "payload": "e30="});
    let timers = crate::rsm::facade::TimersReq {
        ops: vec![timer],
        producer_sub: None,
    };
    gs[0].timers_apply(ctx(), timers).await.expect("timer");
    let row = json!({"op": "put", "ns": "billing", "key": "soon", "value": {"v": 1},
                     "ttlSeconds": 1});
    kv(&*gs[0], json!([row])).await.expect("kv");
    close(gs).await;
    copy_dir(&data, &backup, others_data);

    let gs = open_still(&dir).await;
    moves(&gs, "m-out", 0, 1).await;
    keep_time_over(&gs[0], "billing").await;
    copy_goes(&gs, 0, "billing").await;
    moves_of(&gs, "m-home", "", 0, 1).await;
    let groups = MoveGroups {
        home: gs[1].clone(),
        ..groups_of(&gs, 1, 0)
    };
    let back = spec("m-back", "billing", 1, 0);
    mover::run(&groups, back, MoveOptions::default(), &|_p| {})
        .await
        .unwrap_or_else(|e| panic!("m-back: {} {}", e.code, e.message));
    drop(groups);
    let named = owner_row(&*gs[1], "billing").await.expect("a row");
    assert_eq!(named.state, Some(OwnerState::Moved), "{named:?}");
    close(gs).await;
    restore_dir(&backup, &data, others_data);

    let gs = open_still(&dir).await;
    gs[0].hold_for_restore();
    let moved = |n: i64, id: &str, from: usize, to: usize| MoveRow {
        started_us: n,
        ..given_away(id, from, to)
    };
    let home = MoveRow {
        namespace: String::new(),
        home: true,
        ..moved(2, "m-home", 0, 1)
    };
    let since = [moved(1, "m-out", 0, 1), home, moved(3, "m-back", 1, 0)];
    let out = check(&gs, 0, &since).await;
    assert_eq!(out.away, [""], "{out:?}");
    assert_eq!(out.held, ["billing"], "{out:?}");
    let release = MoveOp::Thaw {
        spec: spec("m-back", "billing", 0, 0),
    };
    write(&*gs[0], release).await.expect("released");
    let has_kv =
        |f: &RaftFacade| f.with_store_for_test(|r| Ok(r.kv(TENANT, "billing", "soon")?.is_some()));
    assert!(timer_exists(&gs[0], "billing.soon", "soon") && has_kv(&gs[0]));
    close(gs).await;

    let gs = open_groups(&dir, 50).await;
    let end = Instant::now() + Duration::from_secs(30);
    let (mut fired, mut expired) = (false, false);
    while !(fired && expired) {
        assert!(
            Instant::now() < end,
            "released: the timer fired: {fired}, the KV row expired: {expired}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        match pop(&*gs[0], "billing.soon", None, 1).await {
            Ok(got) => fired |= !got.is_null(),
            Err(RsmError::Retry { .. } | RsmError::NoLeader | RsmError::Timeout) => {}
            Err(e) => panic!("pop: {e}"),
        }
        expired = !has_kv(&gs[0]);
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&backup);
}

/// After the backup of group 0, `billing` left the tenant's home that it was a
/// part of, and the home came to group 0 by a move. The restored group holds
/// the home, and has what `billing` was then, without a row of its own. Once
/// the home is told where `billing` lives, that is marked as gone: its timer
/// does not fire here beside the owner's. A namespace that the home has nothing
/// of gets a plain row. Until 2026-12-23 a held home was told nothing.
///
/// Nor is a home that a running move has frozen: its directory is right, and
/// goes to the other group as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_home_is_told_where_its_namespaces_live() {
    let dir = scratch("restored-told");
    let gs = open_still(&dir).await;
    let g: &dyn Rsm = &*gs[0];
    billing_workload(g).await;
    let lives_in_1 = |ns: &str| MoveOp::Record {
        namespace: ns.to_string(),
        group: 1,
        version: 2,
    };
    let away = MoveSpec {
        version: 2,
        ..spec("m-away", "", 0, 1)
    };
    let freeze = MoveOp::Freeze {
        spec: away.clone(),
        max_ms: 60_000,
    };
    write(g, freeze).await.expect("frozen");
    let out = write(g, lives_in_1("billing")).await;
    assert!(out.is_err(), "the home moves: {out:?}");
    assert_eq!(owner_row(g, "billing").await, None, "the home moves");
    write(g, MoveOp::Thaw { spec: away }).await.expect("thaw");

    let due = || gs[0].with_store_for_test(|r| r.scan_timers_due(10, &mut |_, _, _, _| true));
    assert_eq!(due(), 1, "the timer of the backup");
    let hold = MoveOp::RestoredHold {
        spec: spec("m-home", "", 1, 0),
    };
    write(g, hold).await.expect("held");
    let gone = Some(OwnerState::Moved);
    for (ns, state) in [("billing", gone), ("shipping", None)] {
        write(g, lives_in_1(ns)).await.expect("told");
        let row = owner_row(g, ns).await.expect("a row");
        assert_eq!((row.group, row.version, row.state), (1, 2, state), "{ns}");
    }
    assert_eq!(due(), 0, "it does not fire here");
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Each member of a restored group makes its own check. A late one sends what
/// it has read to a leader that is checked already and serves. The namespace
/// may have left it since, so nothing is written then. A leader that is held
/// writes the row, unless it has one that is as new, or one of a move: the
/// check judges the moves after this.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placement_from_a_check_is_taken_only_while_the_group_is_held() {
    let dir = scratch("restored-late");
    let gs = open_groups(&dir, 50).await;
    let g: &dyn Rsm = &*gs[1];
    let placed = |version: u64| MoveOp::RestoredHere {
        placed: vec![("billing".to_string(), version)],
    };
    write(g, placed(3)).await.expect("an answer");
    assert_eq!(owner_row(g, "billing").await, None, "it serves");

    gs[1].hold_for_restore();
    for (version, then) in [(3, 3), (2, 3), (4, 4)] {
        write(g, placed(version)).await.expect("an answer");
        let row = owner_row(g, "billing").await;
        assert_eq!(row, Some(placed_in_1(then)), "sent: {version}");
    }
    // What the backup has of it as active goes on by the numbers that it had:
    // none, when it was placed by a release before 2026-12-30.
    gs[1].release_restore_hold();
    set_owner_row(&gs[1], "billing", |_| Some(json!({"group": 1}))).await;
    gs[1].hold_for_restore();
    write(g, placed(5)).await.expect("an answer");
    let row = owner_row(g, "billing").await;
    assert_eq!(row, Some(OwnerRow::active(1, 5)), "by its own numbers");
    for state in [OwnerState::Arriving, OwnerState::Frozen, OwnerState::Moved] {
        let of_a_move = OwnerRow {
            state: Some(state),
            move_id: Some("m-x".into()),
            ..OwnerRow::active(1, 4)
        };
        gs[1].release_restore_hold();
        set_owner_row(&gs[1], "billing", |_| Some(of_a_move.to_json())).await;
        gs[1].hold_for_restore();
        write(g, placed(9)).await.expect("an answer");
        assert_eq!(owner_row(g, "billing").await, Some(of_a_move));
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
