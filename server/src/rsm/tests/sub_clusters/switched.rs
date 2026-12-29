//! A cluster that becomes one of sub-clusters: each node restarts once, with
//! `QUEEN_SUB_CLUSTER=0`, and the last one founds the catalog.

use super::*;
use crate::rsm::replicator::raft::shared_port::says_plain;

/// Node `id` before its restart: its data group, and a router that knows of no
/// sub-clusters.
fn open_plain(root: &Path, ports: &[u16], id: u64) -> Node {
    let dir = root.join(format!("node-{id}"));
    std::fs::create_dir_all(&dir).expect("node dir");
    let data = open_group(&dir, ports, (id, None), 0, SUB0, None);
    let own: Vec<Arc<dyn Rsm>> = vec![data.clone()];
    let router = GroupRouter::with_remote(own, vec![true], 1, HashMap::new());
    Node {
        id,
        router: Arc::new(router),
        data,
        catalog: None,
    }
}

/// The nodes `ids` before their restart, opened at once.
async fn open_all_plain(root: &Path, ports: &[u16], ids: &[u64]) -> Vec<Node> {
    let mut opening = Vec::new();
    for id in ids {
        let (root, ports, id) = (root.to_path_buf(), ports.to_vec(), *id);
        let rt = tokio::runtime::Handle::current();
        opening.push(tokio::task::spawn_blocking(move || {
            let _guard = rt.enter();
            open_plain(&root, &ports, id)
        }));
    }
    let mut plain = Vec::new();
    for o in opening {
        plain.push(o.await.expect("open"));
    }
    plain
}

/// Every kind of call is answered by node `n`, as a client gets it: sent again
/// on a refusal, for 15 s at most.
async fn serves(n: &Node, when: &str) {
    let (r, at) = (&n.router, format!("node {}, {when}", n.id));
    let order = json!([{"queue": "orders", "partition": "p0", "payload": {"at": &at}}]);
    let out = push(&**r, order).await;
    let out = out.unwrap_or_else(|e| panic!("{at}: a push: {e}"));
    let items: Value = serde_json::from_str(&out.body).expect("json");
    assert_eq!(items[0]["status"], "queued", "{at}: {items}");
    let group = format!("reads-{}-{}", n.id, SEQ.fetch_add(1, Ordering::Relaxed));
    let popped = until_answered(ctx(), |cx| r.pop_wildcard(cx, pop_all("orders", &group)));
    let popped = popped.await.unwrap_or_else(|e| panic!("{at}: a pop: {e}"));
    assert!(!popped.empty, "{at}: nothing to pop");
    let write = json!([{"op": "put", "ns": "state", "key": &group, "value": 1, "forever": true}]);
    if let Err(e) = kv(&**r, write).await {
        panic!("{at}: a KV write: {e:?}");
    }
    let (s, b) = api(&**r, "GET", "/api/v1/resources/queues", Value::Null).await;
    let names = b["queues"].as_array().into_iter().flatten();
    let names: Vec<&str> = names.filter_map(|q| q["name"].as_str()).collect();
    assert_eq!((s, names), (200, vec!["orders"]), "{at}: {b}");
    let body = json!({"queue": "orders", "options": {"leaseTime": 30}});
    let (s, b) = api(&**r, "POST", "/api/v1/configure", body).await;
    assert!(s < 300, "{at}: configure: {s} {b}");
    // Served here, not by another sub-cluster.
    let inbox = r.ephemeral_sub_cluster_addrs(TENANT, "inbox", None).await;
    assert_eq!(inbox, None, "{at}: an ephemeral queue");
}

/// Until 2026-12-29 a node that had restarted refused every call until the last
/// one had restarted too, and while that one did, all of them did: on a real
/// cluster 3 min 13 s, and 47 s with nobody serving.
///
/// It has not reached the new catalog at once either: the founder has a new
/// address, which the others found up to 4 s later.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cluster_serves_while_it_becomes_one_of_sub_clusters() {
    let root = scratch("switch");
    let ports = node_ports();
    let mut plain = open_all_plain(&root, &ports, SUB0).await;
    ready(&plain.iter().collect::<Vec<_>>()).await;
    let queue = json!({"queue": "orders"});
    let (s, b) = api(&*plain[0].router, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "{s} {b}");

    let mut switched: Vec<Node> = Vec::new();
    while let Some(old) = plain.pop() {
        let (id, last) = (old.id, plain.is_empty());
        close(vec![old]).await;
        // While it is down, those that restarted before it serve.
        for n in &switched {
            serves(n, &format!("while node {id} is down")).await;
        }
        let began = Instant::now();
        let n = open_nodes(&root, &ports, &[id], 0, SUB0).await.remove(0);
        // Another member said that there is no catalog: nothing to wait for
        // (it was 30 s, `catalog_found_wait`).
        assert!(began.elapsed() < Duration::from_secs(20), "node {id}");
        let view = n.router.cluster_view().expect("a view");
        assert_eq!(view.none_yet(), !last, "node {id}");
        switched.push(n);
        for n in switched.iter().take(2) {
            serves(n, &format!("once node {id} has restarted")).await;
        }
    }

    // Node 1 has founded the catalog and reads it. The others have not reached
    // it yet, and serve as before.
    ready(&switched.iter().collect::<Vec<_>>()).await;
    assert!(switched[2].router.report_once().await > 0);
    serves(&switched[2], "with the catalog").await;
    // No other sub-cluster is listed meanwhile, whichever of them it is that
    // has not read the catalog.
    let sub1 = open_nodes(&root, &ports, SUB1, 1, SUB1).await;
    let listed = || switched[2].router.cluster_view().expect("a view").copy();
    for n in 0..2 {
        let joining = sub1.iter().map(|n| n.router.report_once());
        let told = futures_util::future::join_all(joining).await;
        assert_eq!(told, vec![0, 0, 0], "sub-cluster 1 joined");
        switched[2].router.report_once().await;
        assert_eq!(listed().subs.len(), 1, "{:?}", listed().subs);
        let late = &switched[n];
        let view = late.router.cluster_view().expect("a view");
        assert!(view.none_yet() && !view.heard(), "node {}", late.id);
        serves(late, "while it has not read the catalog").await;
        assert!(late.router.report_once().await > 0, "node {}", late.id);
        assert!(!view.none_yet() && view.heard(), "node {}", late.id);
        serves(late, "with the catalog").await;
    }

    // Now it joins: it is a cluster of sub-clusters like any other.
    switched.extend(sub1);
    let all: Vec<&Node> = switched.iter().collect();
    ready(&all).await;
    report_all(&all).await;
    assert_eq!(switched[0].router.group_count(), 2);
    close(switched).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The first node restarts into sub-cluster 0 while it reaches no other one, for
/// longer than it waits for them (`catalog_found_wait`). It cannot know whether
/// there is a catalog, and refuses. Once the others are back, it serves: until
/// 2026-12-29 it refused until the last of them had restarted too.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_reached_nobody_serves_once_it_does() {
    let root = scratch("alone");
    let ports = node_ports();
    let mut plain = open_all_plain(&root, &ports, SUB0).await;
    ready(&plain.iter().collect::<Vec<_>>()).await;
    let queue = json!({"queue": "orders"});
    let (s, b) = api(&*plain[0].router, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "{s} {b}");
    let first = SUB0[0];
    close(std::mem::take(&mut plain)).await;
    // Longer than `open_nodes` waits: 30 s for a leader, 30 for the catalog.
    let (at, on, rt) = (
        root.clone(),
        ports.clone(),
        tokio::runtime::Handle::current(),
    );
    let opening = tokio::task::spawn_blocking(move || {
        let _guard = rt.enter();
        open_node(&at, &on, first, 0, SUB0)
    });
    let alone = opening.await.expect("open");
    let view = alone.router.cluster_view().expect("a view");
    assert!(!view.none_yet() && !view.heard(), "it cannot know");
    assert_eq!(alone.router.report_once().await, 0);
    let order = json!({"items": [{"queue": "orders", "partition": "p0", "payload": 1}]});
    let raw = order.to_string().into_bytes();
    let refused = alone.router.push(ctx(), PushReq { raw }).await;
    assert!(refused.is_err(), "{refused:?}");

    let others = open_all_plain(&root, &ports, &SUB0[1..]).await;
    let began = Instant::now();
    while !view.none_yet() {
        assert!(began.elapsed() < Duration::from_secs(15), "it still waits");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Its catalog group has no leader yet: only their data group is asked.
    ready(&[&others[0], &others[1]]).await;
    serves(&alone, "once the others are back").await;
    close(vec![alone]).await;
    close(others).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The last node restarts while it does not reach node 1, for longer than it
/// waits (`catalog_found_wait`). The others have left the founding of the
/// catalog to it, so it founds it once all of them answer. Until 2026-12-29 it
/// asked on only whether there is none: nobody founded the catalog before
/// another node restarted, and until then this one refused every write (Jepsen
/// `sw5-log-part`).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_last_node_founds_the_catalog_once_all_the_others_answer() {
    let root = scratch("cut-off");
    let mut ports = free_port_runs(SUB0.len() + SUB1.len() + 1, 2);
    let way = ports.pop().expect("a port");
    let mut plain = open_all_plain(&root, &ports, SUB0).await;
    ready(&plain.iter().collect::<Vec<_>>()).await;
    let queue = json!({"queue": "orders"});
    let (s, b) = api(&*plain[0].router, "POST", "/api/v1/configure", queue).await;
    assert!(s < 300, "{s} {b}");
    let last = plain.pop().expect("the last");
    let mut nodes = Vec::new();
    for old in plain {
        let id = old.id;
        close(vec![old]).await;
        nodes.extend(open_nodes(&root, &ports, &[id], 0, SUB0).await);
    }

    // Its way to node 1 is shut: nobody listens there yet.
    let mut seen = ports.clone();
    seen[0] = way;
    let id = last.id;
    close(vec![last]).await;
    let (at, rt) = (root.clone(), tokio::runtime::Handle::current());
    let opening = tokio::task::spawn_blocking(move || {
        let _guard = rt.enter();
        open_node(&at, &seen, id, 0, SUB0)
    });
    nodes.push(opening.await.expect("open"));
    let view = nodes[2].router.cluster_view().expect("a view");
    assert!(!view.none_yet() && !view.heard(), "it cannot know");
    for n in &nodes[..2] {
        serves(n, "while the last one is cut off").await;
    }

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", way)).await;
    let listener = listener.expect("the way opens");
    let to = ports[0];
    let relay = tokio::spawn(async move {
        while let Ok((mut from, _)) = listener.accept().await {
            tokio::spawn(async move {
                let to = tokio::net::TcpStream::connect(("127.0.0.1", to)).await;
                if let Ok(mut to) = to {
                    let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                }
            });
        }
    });
    ready(&nodes.iter().collect::<Vec<_>>()).await;
    // Each reports as `GroupRouter::spawn_reporter` does: again and again.
    let began = Instant::now();
    for n in nodes.iter().rev() {
        while n.router.report_once().await == 0 {
            let waited = began.elapsed();
            assert!(waited < Duration::from_secs(20), "node {}", n.id);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let view = n.router.cluster_view().expect("a view");
        assert!(view.heard() && !view.none_yet(), "node {}", n.id);
        serves(n, "with the catalog").await;
    }
    close(nodes).await;
    relay.abort();
    let _ = std::fs::remove_dir_all(&root);
}

/// Nodes of sub-clusters that start again together, one of them without its
/// copy of the catalog: the others run their data group a moment before the
/// catalog's. None of them says meanwhile that it is not a node of sub-clusters,
/// or the first would serve as if there were no catalog (Jepsen
/// `mv-streams-lz-kill`: a stream of another sub-cluster was "not found").
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_is_starting_is_not_taken_for_one_without_sub_clusters() {
    let root = scratch("starting");
    let ports = node_ports();
    let one = [1u64];
    let (a, b) = (root.join("a"), root.join("b"));
    std::fs::create_dir_all(&a).expect("dir");
    std::fs::create_dir_all(&b).expect("dir");
    let starting = open_group(&a, &ports, (1, Some(0)), 0, &one, None);
    let plain = open_group(&b, &ports, (2, None), 0, &[2], None);
    let at = |id: u64| group_raft_addr(&raft_addr(&ports, id), cat::GROUP).expect("addr");
    assert!(!says_plain(&at(1), cat::GROUP, Some(TOKEN)).await);
    assert!(says_plain(&at(2), cat::GROUP, Some(TOKEN)).await);
    assert!(!says_plain(&at(2), cat::GROUP, Some("another")).await);
    assert!(!says_plain(&at(3), cat::GROUP, Some(TOKEN)).await, "down");
    for f in [starting, plain] {
        let f = Arc::try_unwrap(f).unwrap_or_else(|_| panic!("still shared"));
        f.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
