//! `POST /api/v1/consumer-groups/<g>/subscription` in a cluster of two
//! sub-clusters. Its body holds one change or two: `where`, what the group
//! takes of the one queue that the body names, and `subscriptionTimestamp`,
//! where the group starts in each of its queues. The first is for the
//! sub-cluster that has the queue, the second for every one.

use super::*;

use crate::rsm::effect::SubscriptionMode;
use crate::rsm::route::{self, cond, hidden_queue};
use crate::rsm::store::TypedReads;

/// A queue of namespace `billing`, and one of the tenant's home.
const BILLING: &str = "billing.orders";
const HOME: &str = "orders";

/// What a group that filters takes of [`BILLING`] at first.
const KIND_A: &str = "data.kind = 'a'";
/// What a change makes it take.
const KIND_B: &str = "data.kind = 'b'";

/// The start that a change gives a group.
const START: &str = "2100-01-01T00:00:00Z";

/// What came of a change.
#[derive(Debug, PartialEq)]
struct Came {
    /// The status, and in how many queues the group got the start.
    answer: Result<(u16, Option<u64>), String>,
    /// What the group takes of [`BILLING`] now, when it filters it.
    takes: Option<String>,
    /// Whether it starts at [`START`] now, in [`BILLING`] and in [`HOME`].
    starts: [bool; 2],
}

/// The first pop of `group` from `queue`, which is empty, through node `n`.
/// From now on the group takes of it what `filter` says, or everything.
async fn joins(n: &Node, queue: &str, group: &str, filter: Option<&str>) {
    let mut req = pop_all(queue, group);
    req.options.subscription_mode = "new".into();
    req.options.where_filter = filter.map(str::to_string);
    let out = until_answered(ctx(), |cx| n.router.pop_wildcard(cx, req.clone())).await;
    assert!(out.is_ok(), "{group} from {queue}: {out:?}");
}

/// What `group` takes of `queue`, when it filters it, and whether it starts
/// there at [`START`]: as node `n` has them, once it has applied all that is
/// committed.
async fn has(n: &Node, queue: &str, group: &str) -> (Option<String>, bool) {
    // This read waits until the node has applied it.
    let read = json!({"consumerGroup": group});
    let (s, b) = api(&*n.data, "POST", "/api/v1/consumer-groups/positions", read).await;
    assert_eq!(s, 200, "node {}: {b}", n.id);
    let start = crate::util::parse_iso_ms(START).expect("a time") * 1000;
    let hidden = hidden_queue(queue, group);
    n.data.with_store_for_test(|r| {
        let takes = r.queue(TENANT, &hidden)?.and_then(|cfg| {
            let source = cfg.route()?.sources.first()?;
            Some(cond::to_text(&route::compiled(&source.where_json)))
        });
        // A group that filters pops a queue of its own, and starts there.
        let popped = if takes.is_some() {
            hidden.as_str()
        } else {
            queue
        };
        let meta = r.group(TENANT, popped, group)?.expect("the group").meta;
        let dated = meta.mode == SubscriptionMode::Timestamp;
        Ok((takes, dated && meta.subscription_timestamp_us == start))
    })
}

/// Send the change `body` of `group` through `nodes[via]`: the call, and what
/// came of it. `there`: a node of the sub-cluster that has [`BILLING`] now.
async fn change(
    nodes: &[Node],
    via: usize,
    there: usize,
    group: &str,
    body: Value,
) -> (String, Came) {
    let call = format!("{group}, {body}, via node {}", nodes[via].id);
    let req = ApiReq {
        method: "POST".into(),
        path: format!("/api/v1/consumer-groups/{group}/subscription"),
        query: None,
        body: body.to_string().into_bytes(),
    };
    let out = api_until_answered(&*nodes[via].router, ctx(), req).await;
    let answer = out.map_err(|e| format!("{e:?}")).map(|out| {
        let says: Value = serde_json::from_str(&out.body).unwrap_or_default();
        (out.status, says["rowsUpdated"].as_u64())
    });
    let (takes, in_billing) = has(&nodes[there], BILLING, group).await;
    let (_, at_home) = has(&nodes[0], HOME, group).await;
    let came = Came {
        answer,
        takes,
        starts: [in_billing, at_home],
    };
    (call, came)
}

/// Until 2026-12-23 every sub-cluster was sent the whole body, and the first
/// one that refused it gave the answer.
///
/// - `where` alone: `404`, from the sub-cluster without the queue, although the
///   `where` was set.
/// - Both changes: `404` too. The start was set where the queue is, and not for
///   the group's queue at home.
/// - After a move of the queue: `wrong_group`, from the sub-cluster that it had
///   left, although the change was made in the new place.
///
/// The group `plain` does not filter: its `where` is refused, and its start
/// then stays as it is. So it was before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_groups_where_goes_to_one_sub_cluster_and_its_start_to_all() {
    let (root, nodes) = two_sub_clusters("subscription").await;
    let r = &nodes[0].router;
    let place = json!({"group": 1});
    let (s, b) = api(&**r, "PUT", "/api/v1/namespaces/billing", place).await;
    assert!(s < 300, "place: {s} {b}");
    let billing = json!({"queue": BILLING, "namespace": "billing"});
    for queue in [billing, json!({"queue": HOME})] {
        let (s, b) = api(&**r, "POST", "/api/v1/configure", queue).await;
        assert!(s < 300, "configure: {s} {b}");
    }
    let kind_a = Some(KIND_A);
    for (group, filter) in [("audit", kind_a), ("late", kind_a), ("plain", None)] {
        joins(&nodes[0], BILLING, group, filter).await;
        joins(&nodes[0], HOME, group, None).await;
    }

    let filter = |to: &str| json!({"queue": BILLING, "where": to});
    let both = |to: &str| json!({"queue": BILLING, "where": to, "subscriptionTimestamp": START});
    let wanted = |status: u16, rows: Option<u64>, takes: Option<&str>, start: bool| Came {
        answer: Ok((status, rows)),
        takes: takes.map(str::to_string),
        starts: [start; 2],
    };
    // Nodes 4 to 6 have `billing`.
    let sent = |via: usize, group: &'static str, body: Value| change(&nodes, via, 3, group, body);
    let before = [
        (
            sent(0, "audit", filter(KIND_B)).await,
            wanted(200, None, Some(KIND_B), false),
        ),
        (
            sent(3, "audit", filter(KIND_A)).await,
            wanted(200, None, Some(KIND_A), false),
        ),
        (
            sent(0, "audit", both(KIND_B)).await,
            wanted(200, Some(2), Some(KIND_B), true),
        ),
        (
            sent(0, "plain", both(KIND_B)).await,
            wanted(404, None, None, false),
        ),
    ];

    // Now nodes 1 to 3 have it. The others keep the copy that it left.
    let to_home = json!({"tenant": TENANT, "namespaces": ["billing"], "to": 0});
    let (s, b) = api(&*nodes[4].router, "POST", "/api/v1/cluster/moves", to_home).await;
    assert_eq!(s, 201, "{b}");
    let id = b["id"].as_str().expect("an id");
    let ended = move_row(&nodes, id, cat::MoveRow::ended).await;
    assert_eq!(ended.step, "keeping", "{ended:?}");
    let sent = |via: usize, group: &'static str, body: Value| change(&nodes, via, 0, group, body);
    let after = [
        (
            sent(0, "late", filter(KIND_B)).await,
            wanted(200, None, Some(KIND_B), false),
        ),
        (
            sent(3, "late", both(KIND_A)).await,
            wanted(200, Some(2), Some(KIND_A), true),
        ),
    ];

    let mut wrong = Vec::new();
    for ((call, came), wanted) in before.into_iter().chain(after) {
        if came != wanted {
            wrong.push(format!("{call}: {came:?}, not {wanted:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    close(nodes).await;
    let _ = std::fs::remove_dir_all(&root);
}
