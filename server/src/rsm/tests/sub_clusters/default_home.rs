//! A tenant without a `home/<tenant>` row in the catalog lives in sub-cluster 0:
//! the routers and every sub-cluster's own log say the same
//! (`catalog::HOME_WITHOUT_A_ROW`).
//!
//! Until 2026-12-30 `PUT /api/v1/cluster/homes/default` changed it for the
//! routers alone, by the catalog's row `default-home`. From then on every tenant
//! whose home had never moved was sent to a sub-cluster that refused it: a push
//! said `queue_not_configured`, and nothing that the tenant had could be read.

use super::placed::{configured, popped, pushed};
use super::retired::{in_an_hour, of, timer, written};
use super::*;
use crate::config::{DEFAULT_TENANT, PROXY_SYSTEM_TENANT};
use crate::rsm::store::TypedReads;

const DEFAULT_HOME: &str = "/api/v1/cluster/homes/default";

/// Three tenants whose home never moved. The proxy keeps its users and keys
/// under the last one.
const TENANTS: [&str; 3] = [TENANT, DEFAULT_TENANT, PROXY_SYSTEM_TENANT];

/// The catalog says that sub-cluster 1 is the default home, as an older release
/// wrote it, and every node has read that.
async fn default_home_was_changed(nodes: &[Node]) {
    let (key, value) = (cat::DEFAULT_HOME_KEY.into(), json!({"subCluster": 1}));
    written(nodes, key, value).await;
    report_all(&nodes.iter().collect::<Vec<_>>()).await;
    for n in nodes {
        let copy = n.router.cluster_view().expect("a view").copy();
        assert_eq!(copy.default_home, 1, "node {}", n.id);
    }
}

/// KV op `op` of `tenant` through node `n`: its result.
async fn kv_of(n: &Node, tenant: &str, op: Value) -> Value {
    let req = KvReq { ops: vec![op] };
    let out = until_answered(of(tenant), |cx| n.router.kv(cx, req.clone())).await;
    let out = out.unwrap_or_else(|e| panic!("{tenant} via node {}: {e:?}", n.id));
    out.results[0].clone()
}

/// A message that `tenant` pushes to its queue `first` through node `n` is
/// taken. Nobody configured the queue: the first message makes it.
async fn starts(n: &Node, tenant: &str) {
    let items = json!([{"queue": "first", "partition": "p0", "payload": {}}]);
    let raw = json!({ "items": items }).to_string().into_bytes();
    let push = |cx| n.router.push(cx, PushReq { raw: raw.clone() });
    let out = until_answered(of(tenant), push).await;
    let taken = matches!(&out, Ok(o) if o.body.contains("queued"));
    assert!(taken, "{tenant} via node {}: {out:?}", n.id);
}

/// Sub-cluster `at` has queue `first` of `tenant`, and the other one has not: by
/// the rows of each, and by what a node of each says.
async fn lives_in(nodes: &[Node], tenant: &str, at: usize) {
    for (g, its_nodes) in nodes.chunks(3).enumerate() {
        let n = leading(its_nodes).await;
        let row = n.data.with_store_for_test(|r| r.queue(tenant, "first"));
        let owns = n.router.owns_queue(tenant, "first").await;
        let here = g == at;
        assert_eq!(
            (row.is_some(), owns),
            (here, here),
            "{tenant}, sub-cluster {g}"
        );
    }
}

/// An older release has made sub-cluster 1 the default home, and pinned the home
/// of the default tenant alone. Every tenant has what it had: its messages, KV
/// rows and timers, and a namespace in the other sub-cluster. A tenant that is
/// new starts in sub-cluster 0. All of it through a node of either sub-cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tenant_without_a_home_row_stays_in_sub_cluster_0() {
    let (root, nodes) = two_sub_clusters("home-no-row").await;
    let first = &nodes[0];
    pushed(first, "orders", "before").await;
    for tenant in TENANTS {
        let put = json!({"op": "put", "ns": "settings", "key": "k", "value": 1, "forever": true});
        let said = kv_of(first, tenant, put).await;
        assert_eq!(said["applied"], true, "{tenant}: {said}");
    }
    let set = timer(&first.router, TENANT, in_an_hour("orders")).await;
    assert_eq!(set["status"], "scheduled", "{set}");
    let path = "/api/v1/namespaces/billing";
    let (s, b) = api(&*first.router, "PUT", path, json!({"group": 1})).await;
    assert_eq!(s, 200, "{b}");
    configured(first, "billing.orders", "billing").await;

    let pin = cat::HomeRow {
        tenant: DEFAULT_TENANT.into(),
        sub_cluster: 0,
        version: 1,
        updated_us: 1,
    };
    written(&nodes, cat::home_key(DEFAULT_TENANT), json!(pin)).await;
    default_home_was_changed(&nodes).await;
    let mut all = vec!["before"];
    for (n, txn) in [(&nodes[1], "second"), (&nodes[4], "fifth")] {
        let (r, via) = (&n.router, format!("via node {}", n.id));
        pushed(n, "orders", txn).await;
        all.push(txn);
        popped(n, "orders", &all).await;
        pushed(n, "billing.orders", txn).await;
        for tenant in TENANTS {
            let get = json!({"op": "get", "ns": "settings", "key": "k"});
            let row = kv_of(n, tenant, get).await;
            assert_eq!(row["value"], 1, "{tenant} {via}: {row}");
        }
        // The timer that was set before. The next node finds this one's.
        let cancel = json!({"op": "cancel", "queue": "orders", "timerKey": "t"});
        let gone = timer(r, TENANT, cancel).await;
        assert_eq!(gone["status"], "cancelled", "{via}: {gone}");
        let set = timer(r, TENANT, in_an_hour("orders")).await;
        assert_eq!(set["status"], "scheduled", "{via}: {set}");
        let queue = json!({"queue": format!("new-{txn}")});
        let (s, b) = api(&**r, "POST", "/api/v1/configure", queue).await;
        assert!(s < 300, "{via}: {s} {b}");
        let new = format!("globex-{}", n.id);
        starts(n, &new).await;
        lives_in(&nodes, &new, 0).await;
    }
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The default home is sub-cluster 0, whatever row an older release left, and
/// the API says so. A call that names another one is refused, says how a tenant
/// comes to live there, and writes nothing. One that names sub-cluster 0 puts the
/// row right, for the nodes that still run the older release: they go by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_default_home_is_sub_cluster_0_and_no_other() {
    let (root, nodes) = two_sub_clusters("home-default").await;
    let r = &*nodes[4].router;
    for to in [1, 7] {
        let (s, b) = api(r, "PUT", DEFAULT_HOME, json!({"subCluster": to})).await;
        assert_eq!((s, &b["code"]), (409, &json!("default_home_fixed")), "{b}");
        let says = b["error"].as_str().unwrap_or_default();
        assert!(says.contains("POST /api/v1/cluster/homes/move"), "{says}");
        assert_eq!(b["defaultHome"], 0, "{b}");
    }
    for key in [
        cat::DEFAULT_HOME_KEY.to_string(),
        cat::home_key(DEFAULT_TENANT),
    ] {
        assert_eq!(catalog_row(&nodes, &key).await, None, "{key}");
    }

    default_home_was_changed(&nodes).await;
    let (_, homes) = api(r, "GET", "/api/v1/cluster/homes", Value::Null).await;
    assert_eq!(homes["defaultHome"], 0, "{homes}");
    let one = &homes["homes"][0];
    let says = (&one["tenant"], &one["subCluster"]);
    assert_eq!(says, (&json!(DEFAULT_TENANT), &json!(0)), "{homes}");
    let (_, all) = api(r, "GET", "/api/v1/cluster", Value::Null).await;
    assert_eq!(all["defaultHome"], 0, "{all}");
    let at_home = [0, 1].map(|n| &all["subClusters"][n]["tenantsAtHome"]);
    assert_eq!(at_home, [&json!(1), &json!(0)], "{all}");

    let (s, b) = api(r, "PUT", DEFAULT_HOME, json!({"subCluster": 0})).await;
    assert_eq!((s, b), (200, json!({"defaultHome": 0})));
    let row = catalog_row(&nodes, cat::DEFAULT_HOME_KEY).await;
    assert_eq!(row.expect("a row").0, json!({"subCluster": 0}));
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A tenant's home moves before its first message, as the refusal of another
/// default home says. The move begins in sub-cluster 0, where every tenant
/// without a row lives. Until 2026-12-30 it was refused once the default home was
/// changed: the tenant's home "already lives in sub-cluster 1".
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_home_moves_before_the_tenants_first_message() {
    let (root, nodes) = two_sub_clusters("home-first").await;
    default_home_was_changed(&nodes).await;
    let body = json!({"tenant": "globex", "to": 1});
    let path = "/api/v1/cluster/homes/move";
    let (s, b) = api(&*nodes[0].router, "POST", path, body).await;
    assert_eq!(s, 201, "{b}");
    let id = b["id"].as_str().expect("an id");
    let row = move_row(&nodes, id, cat::MoveRow::ended).await;
    assert_eq!((row.step.as_str(), row.from), ("keeping", 0), "{row:?}");
    let home = catalog_row(&nodes, &cat::home_key("globex")).await;
    let (home, _) = home.expect("a row");
    assert_eq!(home["subCluster"], 1, "{home}");
    // These two have not read that row: sub-cluster 0 sends them on.
    for n in [&nodes[1], &nodes[4]] {
        starts(n, "globex").await;
    }
    lives_in(&nodes, "globex", 1).await;
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
