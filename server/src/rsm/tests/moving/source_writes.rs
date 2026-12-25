//! The source goes on writing while a move copies it.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;

use super::super::apply::store_opts;
use super::*;
use crate::rsm::moving as mv;
use crate::rsm::planner::moving::MOVE_NOT_HERE;
use crate::rsm::store::{keys, HeedStore, Keyspace, Reads, Store, Writes};

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

/// Keys that are written once each, and half of them deleted.
const KEYS: usize = 60_000;

fn key(n: usize) -> Vec<u8> {
    keys::kv(TENANT, "billing", &format!("k{n:06}"))
}

/// Each key's last write is one that no later one makes up for.
fn write_all(w: &mut dyn Writes) {
    for n in 0..KEYS {
        w.put_raw(Keyspace::Kv, &key(n), b"one").expect("put");
    }
    for n in (0..KEYS).step_by(2) {
        assert!(w.del_raw(Keyspace::Kv, &key(n)).expect("delete"));
    }
}

/// What a driver has copied that asks for the changes over and over while
/// `write` runs, and once more after it.
fn copied_while(store: &HeedStore, write: impl FnOnce() + Send) -> Rows {
    let k = NsKey::new(TENANT, "billing");
    let watches = store.watches();
    mv::follow(watches, "m-1", 1, k.clone());
    let done = AtomicBool::new(false);
    let mut copy = Rows::new();
    std::thread::scope(|s| {
        s.spawn(|| {
            write();
            done.store(true, Ordering::Release);
        });
        let mut got = 0;
        loop {
            let last = done.load(Ordering::Acquire);
            let (rows, left) = store
                .read(|r| {
                    let taken = mv::take_changes(watches, "m-1", got, 2_000);
                    let (at, left, answer) = taken.expect("it follows");
                    got = answer;
                    Ok((mv::changed_rows(r, &k, at)?, left))
                })
                .expect("read");
            for row in rows {
                match row.value {
                    Some(v) => copy.insert(row.key, v.into_vec()),
                    None => copy.remove(&row.key),
                };
            }
            if last && left == 0 {
                break;
            }
        }
    });
    mv::unfollow(watches, "m-1");
    copy
}

/// A write is shown to the move that follows it before it lands. A driver that
/// asked for the changes between the two read the row as it was, and the
/// write was never told again: the copy lacked a row, or kept one that was
/// deleted, and the move was called off once the two sides were compared. The
/// busier the source, the more often. Until 2026-12-25.
#[test]
fn a_write_that_lands_as_its_change_is_taken_is_in_the_copy() {
    let dir = scratch("source-writes");
    let store = HeedStore::open(&dir, &store_opts()).expect("store");
    let by_apply = || {
        let mut w = store.write().expect("write");
        write_all(&mut w);
        w.commit().expect("commit");
    };
    let by_a_shard = || write_all(&mut store.shard_writer().expect("shard"));
    let writers: [(&str, &(dyn Fn() + Sync)); 2] =
        [("the apply thread", &by_apply), ("a shard", &by_a_shard)];
    for (who, write) in writers {
        let copy = copied_while(&store, write);
        let mut held = Rows::new();
        store
            .read(|r| {
                r.scan_raw(Keyspace::Kv, &[], &[], usize::MAX, &mut |k, v| {
                    held.insert(k.to_vec(), v.to_vec());
                    true
                })
            })
            .expect("read");
        assert_eq!(held.len(), KEYS / 2, "{who}");
        let lacks = held.keys().filter(|k| !copy.contains_key(*k)).count();
        let too_many = copy.keys().filter(|k| !held.contains_key(*k)).count();
        assert_eq!(
            (lacks, too_many),
            (0, 0),
            "{who}: rows lacking, rows too many"
        );
        assert!(copy == held, "{who}: the values differ");
        // The next writer starts from nothing.
        let mut w = store.write().expect("write");
        for k in held.keys() {
            w.del_raw(Keyspace::Kv, k).expect("delete");
        }
        w.commit().expect("commit");
    }
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The driver reaches the comparison after the freeze has ended (a network cut
/// longer than the freeze, Jepsen 2026-12-24): the source serves its clients
/// again, and its rows are not those of the copy any more. The move is off
/// because of that, and says so. "The copy differs from the source" is said of
/// a frozen source alone, where it means that the copy went wrong.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_compares_after_its_freeze_ended_says_that_it_ended() {
    let dir = scratch("late-compare");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    billing_workload(g0).await;
    let g = MoveGroups {
        source: through(&gs[0], |g, ctx, req| {
            Box::pin(async move {
                if matches!(req, MoveReq::Digest { .. }) {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let look = mover::watch(0, &*g, &|_| None, &|_| 0, &|_| false, 1000).await;
                    let look = look.map_err(|e| (e.code, e.message)).expect("a look");
                    assert_eq!(look.thawed, 1, "the freeze ended");
                    let one = json!([item("billing.orders", "p0", 900)]);
                    push(&*g, one).await.expect("the source serves again");
                }
                g.moving(ctx, req).await
            })
        }),
        ..groups_of(&gs, 0, 1)
    };
    let opts = MoveOptions {
        freeze_max_ms: 400,
        ..MoveOptions::default()
    };
    let e = mover::run(&g, spec("m-late", "billing", 0, 1), opts, &|_p| {})
        .await
        .expect_err("the move is off");
    assert_eq!(e.code, MOVE_NOT_HERE, "{}", e.message);
    assert!(!e.open, "{}", e.message);
    assert!(rows_of(&gs[1], "billing").is_empty(), "the copy is dropped");
    serves(&gs, 0, "after the move that came too late").await;
    drop(g);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
