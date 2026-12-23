//! KV rows that have expired in a group where their namespace is not active:
//! those of a copy that a move brings in, which its source deletes. The
//! leader's sweep passes over them, however many there are, and deletes the
//! others (`planner/due.rs`).
//!
//! Until 2026-12-23 each sweep read the first 1,024 expired keys of the index,
//! and only then dropped the rows it may not delete. With as many rows of a
//! copy at the front, no other expired row of the sub-cluster was deleted for
//! as long as the copy was there.

use super::super::retry::until_answered;
use super::super::timers::moved::{
    coming, moves, open, page, starts, take, until, wall_us, wire, Planning, BILLING, HOUR,
};
use super::super::timers::{ctx, fast_cfg, scratch};
use super::*;
use crate::rsm::batcher::{BatcherConfig, Command};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{KvReq, Rsm};
use crate::rsm::moving::WireRow;
use crate::rsm::store::{keys, rows};

/// A KV namespace that is active here.
const SESSIONS: &str = "sessions";

/// The rows of a copy: `n` keys of KV namespace `billing`, the first expired
/// at `at_us` and each one after it a microsecond later.
fn expired(tenant: &str, n: usize, at_us: i64) -> Vec<WireRow> {
    let copied = |i: usize| {
        let row = KvRow {
            value: b"1".to_vec(),
            version: i as u64 + 1,
            expires_at_us: Some(at_us + i as i64),
            created_at_us: at_us - HOUR,
            updated_at_us: at_us - HOUR,
        };
        let key = keys::kv(tenant, BILLING, &format!("k{i:05}"));
        wire(Keyspace::Kv, key, rows::kv_encode(&row))
    };
    (0..n).map(copied).collect()
}

/// How many rows of KV namespace `ns` the node holds, expired or not.
fn stored(f: &RaftFacade, ns: &str) -> usize {
    let of = keys::kv_ns_prefix("default", ns);
    let mut each = |_: &[u8], _: &[u8]| true;
    f.with_store_for_test(|r| r.scan_raw(Keyspace::Kv, &[], &of, usize::MAX, &mut each))
}

/// A cycle that stores `key` for `ttl_s` seconds in a KV namespace that is
/// active here.
fn puts(p: &mut Planning, key: &str, ttl_s: i64) {
    let put = json!([{"op":"put","ns":SESSIONS,"key":key,"value":1,"ttlSeconds":ttl_s}]);
    let ops = ops_for(TENANT, &put);
    p.runs(|request_id| {
        Command::Kv(KvCommand {
            request_id,
            tenant: TENANT.into(),
            ops,
        })
    });
}

/// The keys that `effects` delete.
fn swept(effects: &[Effect]) -> Vec<String> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::KvDelete { key, .. } => Some(key.clone()),
            _ => None,
        })
        .collect()
}

/// Behind the expired rows of a copy, more of them than a sweep reads, the
/// group's own are deleted. Those of the copy stay until the group has taken
/// the namespace, and go then. Before, the group's own stayed as long.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_row_is_deleted_behind_those_of_a_copy_that_comes_in() {
    const N: usize = 1_100;
    let dir = scratch("kv-behind");
    let cfg = BatcherConfig {
        kv_sweep_every_ms: 20,
        ..fast_cfg()
    };
    let f = open(&dir, cfg).await;
    let copy = coming("default");
    for op in starts(&copy) {
        moves(&f, op).await;
    }
    let rows = expired("default", N, wall_us() - HOUR);
    moves(&f, page(&copy, rows)).await;

    let put = json!({"op":"put","ns":SESSIONS,"key":"s","value":1,"ttlSeconds":1});
    let req = KvReq { ops: vec![put] };
    // A new request at each try: how long it lives counts from there.
    let out = until_answered(ctx(), |_| f.kv(ctx(), req.clone())).await;
    let out = out.expect("a put");
    assert!(applied(&out.results[0]), "{:?}", out.results);
    until("it is deleted", || stored(&f, SESSIONS) == 0).await;
    assert_eq!(stored(&f, BILLING), N, "rows of the copy");

    moves(&f, take(copy)).await;
    until("the copy's are deleted", || stored(&f, BILLING) == 0).await;

    f.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A sweep reads at most 1,024 keys of the index, whatever they are, and the
/// next one goes on behind them. So the sweeps find the row to delete behind
/// any number of others, none is read twice, and the last sweep does not ask
/// for another. Before, each one read the same 1,024 again, and deleted
/// nothing.
#[test]
fn a_sweep_goes_on_behind_the_rows_it_may_not_delete() {
    let mut p = Planning::new("kv-three-thousand");
    p.brings(expired(TENANT, 3_000, BASE_US - HOUR));
    puts(&mut p, "s", 1);
    p.lands();
    p.passes(2 * SEC);
    let steps = p.sweeps(4);
    assert_eq!(steps, [(0, true), (0, true), (1, false), (0, false)]);
}

/// A row that expires while the entry that writes it is on its way lands at a
/// place that the sweep has read past, and the next sweep deletes it all the
/// same. This held before too, when every sweep began at the front of the
/// index: one that goes on where it was has to go back for it.
#[test]
fn a_row_that_lands_expired_is_deleted() {
    let mut p = Planning::new("kv-lands-expired");
    puts(&mut p, "late", 3);
    p.lands();
    puts(&mut p, "early", 1);
    p.passes(5 * SEC);
    assert_eq!(swept(&p.ticks()), ["late"]);
    p.lands();
    assert_eq!(swept(&p.ticks()), ["early"]);
}
