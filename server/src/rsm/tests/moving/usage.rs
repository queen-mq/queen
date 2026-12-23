//! What a tenant's limits are checked against when its namespaces live in
//! several groups ([`Rsm::kv_usage`], for the quota gate).

use super::*;
use crate::rsm::facade::KvCaps;
use crate::rsm::planner::catalog::CatalogOp;

/// The tenant's rows, the bytes of their values and its timers, by a count
/// through `r`.
async fn held(r: &dyn Rsm) -> (i64, i64, i64) {
    let all = Some(i64::MAX);
    let caps = KvCaps {
        rows: all,
        bytes: all,
        timers: all,
    };
    let held = r.kv_usage(ctx(), caps).await.expect("a count");
    (held.rows, held.bytes, held.timers)
}

/// A count goes to every group the tenant has a namespace in, and takes each
/// row once, where its namespace is served: a KV namespace and a lock that an
/// alias gives to another namespace are counted there. The copy that a move
/// leaves behind for an hour is not counted, nor are the broker's own rows, as
/// the tenant's directory. Until 2026-12-23 a node counted, when it started,
/// all that the first group it runs had, copies included, and no other group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenants_rows_are_counted_once_wherever_its_namespaces_live() {
    let dir = scratch("usage");
    let gs = open_groups(&dir, 50).await;
    let g0: &dyn Rsm = &*gs[0];
    // `{"v":2}`, `{"s":1}` and a timer.
    billing_workload(g0).await;
    let puts = json!([
        {"op": "put", "ns": "rates", "key": "eur", "value": 110, "forever": true},
        {"op": "put", "ns": "queen-locks", "key": "invoice-run#0", "value": "w1", "forever": true},
        {"op": "put", "ns": "queen-locks", "key": "other-run#0", "value": "w2", "forever": true},
        {"op": "put", "ns": "audit", "key": "a", "value": 7, "forever": true},
    ]);
    kv(g0, puts).await.expect("rows");
    for (kind, name) in [("kv", "rates"), ("lock", "invoice-run")] {
        let op = CatalogOp::Alias {
            kind: kind.into(),
            name: name.into(),
            namespace: "billing".into(),
        };
        g0.catalog_change(ctx(), op).await.expect("an alias");
    }
    let r = router_of(&gs);
    let all = (6, 7 + 7 + 3 + 4 + 4 + 1, 1);
    assert_eq!(held(g0).await, all);
    assert_eq!(held(&r).await, all);

    moves_of(&gs, "m-usage", "billing", 0, 1).await;
    assert_eq!(held(&*gs[1]).await, (4, 7 + 7 + 3 + 4, 1), "what moved");
    assert_eq!(held(g0).await, (2, 4 + 1, 0), "what stayed");
    // Through a node that knew where billing was, and one that has read
    // nothing.
    for node in [&r, &router_of(&gs)] {
        assert_eq!(held(node).await, all);
    }

    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
