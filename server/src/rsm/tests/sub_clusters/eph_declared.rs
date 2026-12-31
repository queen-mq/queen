//! An ephemeral queue declared a moment ago, called through a node that
//! hasn't read the tenant's catalog since: what its namespace's sub-cluster
//! and the tenant's home answer.

use super::*;
use crate::rsm::facade::EphHome;

const SUB2: &[u64] = &[7];

/// The node sends the call to the tenant's home, as its copy names no other
/// place. The home has the queue's row in the catalog, so it says where the
/// queue is: serving the call puts the message where no consumer looks.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_home_does_not_serve_a_queue_declared_in_another_sub_cluster() {
    let root = scratch("eph-declared");
    let ports = free_port_runs(SUB0.len() + SUB1.len() + SUB2.len(), 2);
    let sub0 = open_nodes(&root, &ports, SUB0, 0, SUB0).await;
    let sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await;
    let sub2 = open_nodes(&root, &ports, SUB2, 2, SUB2).await;
    let all: Vec<&Node> = sub0.iter().chain(&sub1).chain(&sub2).collect();
    ready(&all).await;
    report_all(&all).await;
    report_all(&all).await;
    let r = sub0[0].router.clone();
    let place = json!({"group": 1});
    let (s, b) = api(&*r, "PUT", "/api/v1/namespaces/ledger", place).await;
    assert!(s < 300, "{s} {b}");
    // Node 7 reads the catalog now, and again in 10 seconds.
    let seven = &sub2[0].router;
    let _ = seven
        .ephemeral_sub_cluster_addrs(TENANT, "other", None)
        .await;
    let declare = json!({"queue": "inbox", "namespace": "ledger", "options": {}});
    let (s, b) = api(&*r, "POST", "/api/v1/ephemeral/configure", declare).await;
    assert_eq!(s, 201, "{b}");

    let to = |addrs: Option<Vec<String>>, node: u64| {
        addrs.is_some_and(|a| a.iter().any(|a| a.contains(&format!("{}", 18000 + node))))
    };
    let first = seven
        .ephemeral_sub_cluster_addrs(TENANT, "inbox", None)
        .await;
    assert!(to(first.clone(), 1), "node 7 knows already: {first:?}");
    // Every node of the home says where it is, whatever it has applied.
    let mut said = None;
    for n in &sub0 {
        assert_eq!(
            n.router.ephemeral_home(TENANT, "inbox", None),
            EphHome::Here,
            "the rows of the home's own group know the queues declared in it only"
        );
        let at = n
            .router
            .ephemeral_declared_elsewhere(TENANT, "inbox")
            .await
            .unwrap_or_else(|| panic!("node {} serves the queue: lost", n.id));
        assert_eq!(
            (at.group, at.namespace.as_deref(), at.queue.as_deref()),
            (1, Some("ledger"), Some("inbox")),
            "{at:?}"
        );
        assert!(at.placed, "{at:?}");
        said = Some(at);
    }
    // Told so, node 7 sends the next one to the queue's own sub-cluster.
    seven.learn_placement(TENANT, &said.expect("three nodes"));
    let next = seven
        .ephemeral_sub_cluster_addrs(TENANT, "inbox", None)
        .await;
    assert!(to(next.clone(), 4), "{next:?}");

    // Its owners serve it, and the home serves an inbox nobody declared.
    for n in &sub1 {
        let at = n.router.ephemeral_declared_elsewhere(TENANT, "inbox").await;
        assert_eq!(at, None, "node {}", n.id);
    }
    for n in &sub0 {
        let at = n
            .router
            .ephemeral_declared_elsewhere(TENANT, "reply-7")
            .await;
        assert_eq!(at, None, "node {}", n.id);
        // The name of a declared one begins with it: not the same queue.
        let at = n.router.ephemeral_declared_elsewhere(TENANT, "inbo").await;
        assert_eq!(at, None, "node {}", n.id);
    }
    drop(r);
    close(sub0.into_iter().chain(sub1).chain(sub2).collect()).await;
    let _ = std::fs::remove_dir_all(&root);
}
