//! A node that starts again. What there is beside its own sub-cluster it knows
//! from the catalog. Until that has answered, it goes by the list on its disk,
//! which can be lost with the power, or be from before a sub-cluster joined.

use super::super::retry::NotNow;
use super::limits::{changed, for_streams, QUOTA};
use super::placed::{configured, cycle};
use super::*;

/// The router of node `n` when the node has just started, with `list` on its
/// disk, or nothing.
fn just_started(n: &Node, dir: &Path, list: Option<&cat::CatalogCopy>) -> Arc<GroupRouter> {
    let path = dir.join(format!("list-{}.json", SEQ.fetch_add(1, Ordering::Relaxed)));
    if let Some(list) = list {
        list.save(&path).expect("the list on the disk");
    }
    let view = n.router.cluster_view().expect("a view");
    let (me, members) = (view.me.clone(), view.members().to_vec());
    let view = ClusterView::new(me, members, Some(path), dir.into(), Some(TOKEN.into()));
    let own: Vec<Arc<dyn Rsm>> = vec![n.data.clone()];
    let router = GroupRouter::with_remote(own, vec![true], 1, HashMap::new());
    Arc::new(router.with_cluster(view))
}

/// A call of the API that is made once.
async fn once(r: &GroupRouter, method: &str, path: &str, body: &Value) -> String {
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query: None,
        body: match body {
            Value::Null => Vec::new(),
            body => body.to_string().into_bytes(),
        },
    };
    match r.api(ctx(), req).await {
        Err(e) if e.not_now() => "not now".into(),
        Err(e) => format!("{e:?}"),
        Ok(out) => format!("{} {}", out.status, out.body),
    }
}

/// One message pushed once into `queue`: `"queued"` when it was taken.
async fn push_once(r: &GroupRouter, queue: &str) -> String {
    let items = json!({"items": [{"queue": queue, "partition": "p0", "payload": {}}]});
    let raw = items.to_string().into_bytes();
    match r.push(ctx(), PushReq { raw }).await {
        Err(e) if e.not_now() => "not now".into(),
        Err(e) => format!("{e:?}"),
        Ok(out) => {
            let items: Value = serde_json::from_str(&out.body).expect("json");
            items[0]["status"].as_str().unwrap_or("?").to_string()
        }
    }
}

/// Until the catalog has answered a node of sub-cluster 0, the node does not
/// say of what another sub-cluster has that it is not there, does not do its own
/// part of what goes to all of them and call it done, and takes in nothing that
/// is not its own. It says that it cannot now, and the call is sent again.
///
/// Until 2026-12-25 it took its own sub-cluster for the whole cluster then. When
/// the list on its disk was lost, that was so for each call: a stream of another
/// sub-cluster was "not found" (Jepsen `mv-streams-lz-kill`, 16 times).
///
/// What it has a home for in its list it serves at once: the catalog may be
/// down for long.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_starts_does_not_take_itself_for_the_whole_cluster() {
    let (root, nodes) = two_sub_clusters("starts").await;
    let all: Vec<&Node> = nodes.iter().collect();
    changed(&nodes[1].router, QUOTA, for_streams(5)).await;
    let place = "/api/v1/namespaces/billing";
    let (s, b) = api(&*nodes[1].router, "PUT", place, json!({"subCluster": 1})).await;
    assert!(s < 300, "{s} {b}");
    report_all(&all).await;
    for queue in ["billing.orders", "billing.sums"] {
        configured(&nodes[4], queue, "billing").await;
    }
    configured(&nodes[1], "loose", "").await;
    let inbox = json!({"queue": "inbox", "namespace": "billing"});
    let declare = "/api/v1/ephemeral/configure";
    let (s, b) = api(&*nodes[4].router, "POST", declare, inbox).await;
    assert!(s < 300, "{s} {b}");
    let stream = json!({"name": "sums", "source_queue": "billing.orders",
                        "sink_queue": "billing.sums", "config_hash": "h1"});
    let (s, b) = api(&*nodes[4].router, "POST", "/streams/v1/queries", stream).await;
    assert_eq!(s, 200, "{b}");
    let query = b["query_id"].as_str().expect("an id").to_string();
    let pid = cycle(&nodes[4], &query, 1).await;

    let state = json!({"query_id": &query, "partition_id": &pid, "keys": ["last"]});
    let message = format!("/api/v1/messages/{pid}/o-1");
    let calls = [
        ("a stream's state", "POST", "/streams/v1/state/get", state),
        ("a message by its id", "GET", &message, Value::Null),
        (
            "a queue's delete",
            "DELETE",
            "/api/v1/resources/queues/no-queue",
            Value::Null,
        ),
        (
            "a group's delete",
            "DELETE",
            "/api/v1/consumer-groups/audit",
            Value::Null,
        ),
    ];

    // Its list from before sub-cluster 1 joined.
    let mut before = nodes[0].router.cluster_view().expect("a view").copy();
    before.subs.remove(&1);
    before.nodes.retain(|_, n| n.sub_cluster == 0);
    let mut wrong = Vec::new();
    for (disk, list) in [("lost", None), ("old", Some(&before))] {
        let r = just_started(&nodes[0], &root, list);
        let mut judge = |what: &str, want: &str, said: String| {
            if said != want {
                wrong.push(format!("list {disk}, {what}: {said}"));
            }
        };
        for (what, method, path, body) in &calls {
            // The tenant's home knows where a queue of this name is.
            let at_home = *what == "a queue's delete" && list.is_some();
            let said = once(&r, method, path, body).await;
            match at_home {
                true => judge(what, "200", said[..3].to_string()),
                false => judge(what, "not now", said),
            }
        }
        judge(
            "a push there",
            "not now",
            push_once(&r, "billing.orders").await,
        );
        let at_home = if list.is_some() { "queued" } else { "not now" };
        judge("a push at home", at_home, push_once(&r, "loose").await);
        // `None`: this node serves it.
        let inbox = r.ephemeral_sub_cluster_addrs(TENANT, "inbox", None).await;
        judge("an ephemeral queue", "Some([])", format!("{inbox:?}"));
        // `Ok(None)`: a topic needs no place, as there is one sub-cluster.
        let bucket = r.ensure_kafka_bucket(TENANT, 1).await;
        let waits = matches!(&bucket, Err(e) if e.not_now());
        judge("a topic's place", "true", waits.to_string());

        while r.report_once().await == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for (what, method, path, body) in &calls {
            let (s, b) = api(&*r, method, path, body.clone()).await;
            assert_eq!(
                s, 200,
                "list {disk}, {what}, once the catalog answered: {b}"
            );
        }
        let inbox = r.ephemeral_sub_cluster_addrs(TENANT, "inbox", None).await;
        assert_eq!(inbox.map(|to| to.len()), Some(3), "list {disk}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
