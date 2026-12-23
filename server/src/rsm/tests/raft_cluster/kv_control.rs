//! The KV and timer limits and switches in a cluster of three nodes, with a
//! whole broker on each (`tests_unit/kv_control.rs`): a change is asked of one
//! node, and the next call reaches another.

use serde_json::json;

use super::*;
use crate::handlers::kv_control::kv_control_tests::{full, said, taken, until, Broker};

/// A limit, a switch and the removal of a tenant, each asked of one node, hold
/// on all three. What a node let in fills the tenant on the others, and what is
/// deleted through one leaves room on all. Until 2026-12-23 the other two nodes
/// had what they found when they started, and each counted its own calls only.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_limit_and_a_switch_set_through_one_node_hold_on_all_three() {
    let _one = serial().await;
    log_init();
    let dirs: Vec<PathBuf> = (0..3).map(|_| scratch("kv-control")).collect();
    let ports = free_ports(3);
    let opts = vec![test_opts(); 3];
    let nodes = open_facades(&dirs, &opts, |id| cluster_config(&ports, id)).await;
    let l = facade_leader(&nodes).await;
    let brokers: Vec<Broker> = nodes
        .iter()
        .flatten()
        .map(|node| Broker::over(node.clone(), false))
        .collect();
    let leader = &brokers[l];
    let (one, other) = (&brokers[(l + 1) % 3], &brokers[(l + 2) % 3]);

    // A limit of nine rows, set through a follower. Each node lets three in.
    one.limit(json!({"maxRows": 9})).await;
    for b in &brokers {
        until("the limit", || b.limited(), 1).await;
    }
    for (i, b) in brokers.iter().enumerate() {
        for n in 0..3 {
            b.adds(&format!("n{i}-{n}")).await;
        }
    }
    for b in &brokers {
        b.refuses("n0-0").await;
        assert_eq!(b.put("more").await, full());
    }

    // Six of them are deleted through the leader.
    for i in 1..3 {
        for n in 0..3 {
            let key = format!("n{i}-{n}");
            until(&key, || leader.delete(&key), taken()).await;
        }
    }
    for (i, b) in brokers.iter().enumerate() {
        b.adds(&format!("again-{i}")).await;
    }

    // KV is switched off through the leader, and on through a follower.
    leader.switch(json!({"kv": false})).await;
    for b in &brokers {
        until("off", || b.put("n0-0"), said(503, "kv_disabled")).await;
    }
    other.switch(json!({"kv": true})).await;
    for b in &brokers {
        until("on", || b.put("n0-0"), taken()).await;
    }

    // The tenant is deleted, and its limit with it.
    other.delete_tenant().await;
    for b in &brokers {
        until("no limit", || b.limited(), 0).await;
    }

    for b in brokers {
        b.stop().await;
    }
    for node in nodes.into_iter().flatten() {
        close_facade(node).await;
    }
    for dir in dirs {
        let _ = std::fs::remove_dir_all(dir);
    }
}
