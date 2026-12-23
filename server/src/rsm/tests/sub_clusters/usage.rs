//! The limits of a tenant whose namespaces live in several sub-clusters: every
//! node checks them against what all of them hold ([`Rsm::kv_usage`],
//! `handlers/kv_control.rs`).

use super::*;
use crate::handlers::kv_control::kv_control_tests::{self as brokers, until, Broker};
use crate::rsm::facade::{KvCaps, TimersReq};

/// A count through any node covers both sub-clusters: the one that the node
/// does not run is asked over the network. So a limit set through a node of one
/// holds in both, and what lives in one leaves less room in the other. Until
/// 2026-12-23 a node counted its own sub-cluster alone, when it started.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_limit_counts_what_lives_in_every_sub_cluster() {
    let (root, nodes) = two_sub_clusters("usage").await;
    let all: Vec<&Node> = nodes.iter().collect();
    let r = &nodes[0].router;
    let place = json!({"group": 1});
    let (s, b) = api(&**r, "PUT", "/api/v1/namespaces/billing", place).await;
    assert!(s < 300, "place: {s} {b}");
    let queue = json!({"queue": "billing.orders", "namespace": "billing"});
    let (s, b) = api(&**r, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "configure: {s} {b}");

    // One row at home and two in the other sub-cluster, and a timer in each.
    for (ns, key, value) in [
        ("orders", "a", 1),
        ("billing", "b", 22),
        ("billing", "c", 333),
    ] {
        let put = json!({"op": "put", "ns": ns, "key": key, "value": value, "forever": true});
        kv(&**r, json!([put])).await.expect("a row");
    }
    for queue in ["orders", "billing.orders"] {
        let timer = json!({"op": "schedule", "queue": queue, "timerKey": "t", "txn": "t",
                           "delayMs": 3_600_000, "payload": "e30="});
        let req = TimersReq {
            ops: vec![timer],
            producer_sub: None,
        };
        let set = until_answered(ctx(), |cx| r.timers_apply(cx, req.clone())).await;
        set.expect("a timer");
    }

    // Each sub-cluster counts what has a limit, and stops once it is past it.
    let up_to = |rows, bytes, timers| KvCaps {
        rows,
        bytes,
        timers,
    };
    let counts = [
        (up_to(Some(1), None, None), (3, 6, 0)),
        (up_to(None, Some(1), None), (2, 3, 0)),
        (up_to(None, None, Some(1)), (0, 0, 2)),
    ];
    for n in &nodes {
        for (caps, want) in counts {
            let held = until_answered(ctx(), |cx| n.router.kv_usage(cx, caps)).await;
            let held = held.expect("a count");
            let held = (held.rows, held.bytes, held.timers);
            assert_eq!(held, want, "node {}, {caps:?}", n.id);
        }
    }

    // A broker in each sub-cluster, and a limit that leaves room for one row.
    assert_eq!(brokers::TENANT, TENANT, "whose calls they take");
    let here = Broker::over(r.clone(), false);
    let there = Broker::over(nodes[3].router.clone(), false);
    here.limit(json!({"maxRows": 4})).await;
    let limited = || async {
        // As the nodes do every few seconds: a sub-cluster that could not take
        // the limit when it was set takes it then.
        report_all(&all).await;
        (here.limited().await, there.limited().await)
    };
    until("the limit", limited, (1, 1)).await;
    there.adds("d").await;
    for b in [&here, &there] {
        b.refuses("a").await;
    }

    here.stop().await;
    there.stop().await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
