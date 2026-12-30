//! A list made of every sub-cluster's part, while one of them gives no part: the
//! list says so, and programs that act on it get none.
//!
//! Until 2026-12-28 nothing said so. The queues and consumer groups of a
//! sub-cluster that was down were not in the lists, and read as gone.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

use super::parts::Part;
use crate::membudget::ByteBudget;
use crate::rsm::catalog::NodeRow;
use crate::rsm::facade::groups::cluster::ClusterView;
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::pop_stream::Budget;
use crate::rsm::facade::{ApiOut, ApiReq, Deadline, KvFailure, KvOut, ReqCtx, Rsm, RsmError};

fn router(parts: Vec<Part>) -> GroupRouter {
    let groups = parts.into_iter().map(|p| Arc::new(p) as Arc<dyn Rsm>);
    GroupRouter::with_namespaces(groups.collect(), 1, HashMap::new())
}

/// An operator's call, of one second.
fn ctx() -> ReqCtx {
    let mut ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(1)));
    ctx.sees_sub_clusters = true;
    ctx
}

fn req(method: &str, path: &str, body: Value) -> ApiReq {
    let (path, query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q.to_string())),
        None => (path, None),
    };
    ApiReq {
        method: method.into(),
        path: path.into(),
        query,
        body: match body {
            Value::Null => Vec::new(),
            body => body.to_string().into_bytes(),
        },
    }
}

/// The answer to `req`. One that waits for a sub-cluster that hangs, and not for
/// its own time, does not come.
async fn ask(r: &GroupRouter, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
    tokio::time::timeout(Duration::from_secs(60), r.api(ctx, req))
        .await
        .expect("a list ends at its time")
}

async fn get(r: &GroupRouter, ctx: ReqCtx, path: &str) -> (ApiOut, Value) {
    let out = ask(r, ctx, req("GET", path, Value::Null)).await;
    let out = out.unwrap_or_else(|e| panic!("{path}: {e}"));
    let body = serde_json::from_str(&out.body).expect("json");
    (out, body)
}

const QUEUES: &str = "/api/v1/resources/queues";
const GROUPS: &str = "/api/v1/consumer-groups";

fn orders() -> Part {
    Part::answers(200, json!({"queues": [{"name": "orders"}]}))
}

/// Every way in which a sub-cluster gives no part.
fn ways() -> Vec<(&'static str, Part)> {
    let old = json!({"error": "not found", "code": "no_such_route"});
    vec![
        ("it has no leader", Part::down()),
        ("it hangs", Part::hangs()),
        ("it refuses", Part::answers(503, json!({"error": "no"}))),
        ("it has no such route", Part::answers(404, old)),
    ]
}

#[tokio::test]
async fn a_list_says_which_sub_clusters_it_lacks() {
    for (way, part) in ways() {
        let r = router(vec![orders(), orders(), part]);
        let (out, body) = get(&r, ctx(), QUEUES).await;
        assert_eq!(out.status, 200, "{way}: {body}");
        assert_eq!(out.missing, Some(vec![2]), "{way}");
        assert_eq!(body["incomplete"], true, "{way}: {body}");
        assert_eq!(body["subClustersMissing"], json!([2]), "{way}: {body}");
        assert_eq!(body["queues"][0]["name"], "orders", "{way}: {body}");
    }
    // The home of the tenant, whose answer is the first one otherwise.
    let r = router(vec![Part::down(), orders()]);
    let (out, body) = get(&r, ctx(), QUEUES).await;
    assert_eq!(out.missing, Some(vec![0]), "{body}");
    // A bare array stays one: only [`ApiOut::missing`] tells.
    let groups = || Part::answers(200, json!([{"name": "audit", "kind": "kafka"}]));
    let r = router(vec![groups(), Part::down()]);
    let (out, body) = get(&r, ctx(), GROUPS).await;
    assert_eq!(out.missing, Some(vec![1]));
    assert_eq!(body, json!([{"name": "audit", "kind": "kafka"}]));
    // So does an object whose keys are the tenant's queues.
    let audit = Part::answers(200, json!({"orders": {"kind": "kafka"}}));
    let r = router(vec![audit, Part::down()]);
    let (out, body) = get(&r, ctx(), "/api/v1/consumer-groups/audit").await;
    assert_eq!(out.missing, Some(vec![1]));
    assert_eq!(body, json!({"orders": {"kind": "kafka"}}));
}

#[tokio::test]
async fn a_whole_list_says_that_nothing_is_missing() {
    let r = router(vec![orders(), orders()]);
    for path in [QUEUES, "/api/v1/resources/queues?stats=lanes"] {
        let (out, body) = get(&r, ctx(), path).await;
        assert_eq!((out.status, &out.missing), (200, &None), "{path}: {body}");
        assert_eq!(body["incomplete"], false, "{path}: {body}");
        assert_eq!(body["subClustersMissing"], json!([]), "{path}: {body}");
    }
}

/// A sub-cluster without the group, or without traces of the message, has
/// answered.
#[tokio::test]
async fn what_a_sub_cluster_does_not_have_is_not_missing() {
    for path in ["/api/v1/consumer-groups/audit", "/api/v1/traces/17/order-1"] {
        let has = Part::answers(200, json!({"traces": {"kind": "kafka"}}));
        let not = || Part::answers(404, json!({"error": "not found"}));
        let r = router(vec![not(), has]);
        let (out, body) = get(&r, ctx(), path).await;
        assert_eq!((out.status, &out.missing), (200, &None), "{path}: {body}");
        // Nobody has it, and nobody failed to say so.
        let (out, body) = get(&router(vec![not(), not()]), ctx(), path).await;
        assert_eq!((out.status, &out.missing), (404, &None), "{path}: {body}");
        // One may have it.
        for (way, part) in ways() {
            let r = router(vec![not(), part]);
            let out = ask(&r, ctx(), req("GET", path, Value::Null)).await;
            // Neither "here it is" nor "nobody has it".
            let has_not = |o: &ApiOut| o.status == 404 && !o.body.contains("no_such_route");
            let said = matches!(&out, Ok(o) if o.status < 300 || has_not(o));
            assert!(!said, "{path}, {way}: {out:?}");
        }
    }
}

/// A caller that may not see the numbers of sub-clusters reads that a part is
/// missing, and not which.
#[tokio::test]
async fn a_tenant_is_told_that_a_part_is_missing_and_not_which() {
    let tenant = || ReqCtx::new("acme", Deadline::after(Duration::from_secs(1)));
    assert!(!tenant().sees_sub_clusters, "that takes a yes");
    let r = router(vec![orders(), orders(), Part::down()]);
    let (out, body) = get(&r, tenant(), QUEUES).await;
    assert_eq!(out.missing, Some(vec![]));
    let said = json!({"queues": [{"name": "orders"}, {"name": "orders"}], "incomplete": true});
    assert_eq!(body, said);
    let (out, body) = get(&r, tenant(), "/api/v1/resources/queues?stats=cached").await;
    assert_eq!((out.status, &out.missing), (503, &Some(vec![])));
    assert_eq!(body["code"], "list_incomplete", "{body}");
    assert!(body.get("subClustersMissing").is_none(), "{body}");
    assert!(!out.body.contains('2'), "{body}");
}

/// To the programs that read them, a queue or a position that is not there is
/// gone. So these are answered whole or with a 503.
#[tokio::test]
async fn a_read_that_programs_act_on_is_whole_or_refused() {
    let every = json!({"consumerGroup": "audit"});
    let reads = || {
        [
            req("GET", "/api/v1/resources/queues?stats=cached", Value::Null),
            req("GET", "/api/v1/resources/queues?stats=lanes", Value::Null),
            req("POST", "/api/v1/consumer-groups/positions", every.clone()),
        ]
    };
    for (way, part) in ways() {
        let r = router(vec![orders(), part]);
        for read in reads() {
            let what = format!("{} {:?}, {way}", read.path, read.query);
            let out = ask(&r, ctx(), read).await.expect(&what);
            let body: Value = serde_json::from_str(&out.body).expect("json");
            assert_eq!(out.status, 503, "{what}: {body}");
            assert_eq!(body["code"], "list_incomplete", "{what}: {body}");
            assert_eq!(body["incomplete"], true, "{what}: {body}");
            assert_eq!(body["subClustersMissing"], json!([1]), "{what}: {body}");
            assert!(body.get("queues").is_none(), "{what}: {body}");
        }
        // For a reader that says it can do with a part.
        let path = "/api/v1/resources/queues?stats=lanes&partial=true";
        let (out, body) = get(&r, ctx(), path).await;
        assert_eq!((out.status, &out.missing), (200, &Some(vec![1])), "{way}");
        assert_eq!(body["queues"][0]["name"], "orders", "{way}: {body}");
    }
    let whole = router(vec![orders(), orders()]);
    for read in reads() {
        assert_eq!(ask(&whole, ctx(), read).await.expect("whole").status, 200);
    }
}

/// The router of a node of sub-cluster 0, `own`, that has no answer of the
/// catalog yet.
fn router_that_starts(own: Part) -> GroupRouter {
    let me = NodeRow {
        id: 1,
        name: "node-1".into(),
        sub_cluster: 0,
        raft: "127.0.0.1:1".into(),
        http: "127.0.0.1:1".into(),
        kafka: None,
        zone: None,
        catalog_member: false,
    };
    let members = vec![Arc::new(Part::down()) as Arc<dyn Rsm>];
    let view = ClusterView::new(me, members, None, std::env::temp_dir(), None);
    let own = vec![Arc::new(own) as Arc<dyn Rsm>];
    GroupRouter::with_remote(own, vec![true], 1, HashMap::new()).with_cluster(view)
}

/// A node that starts does not know the other sub-clusters before the catalog's
/// first answer. It has no number for what its lists lack until then.
#[tokio::test]
async fn a_node_that_does_not_know_every_sub_cluster_yet_says_so() {
    let r = router_that_starts(orders());
    let (out, body) = get(&r, ctx(), QUEUES).await;
    assert_eq!((out.status, &out.missing), (200, &Some(vec![])), "{body}");
    assert_eq!(body["incomplete"], true, "{body}");
    assert_eq!(body["subClustersMissing"], json!([]), "{body}");
}

/// Whether a group is a Kafka one is known to the tenant's home. While the home
/// does not say, no group is called a Queen one: the console would raise its
/// alarms about it.
#[tokio::test]
async fn a_group_that_nobody_could_check_has_no_kind() {
    let list = || json!([{"name": "audit", "kind": "queen"}, {"name": "ledger", "kind": "kafka"}]);
    let one = || json!({"orders": {"kind": "queen"}});
    let lagging = || json!([{"consumer_group": "audit", "kind": "queen"}]);
    let hangs: fn() -> Option<Result<KvOut, KvFailure>> = || None;
    let fails: fn() -> Option<Result<KvOut, KvFailure>> =
        || Some(Err(KvFailure::Rsm(RsmError::NoLeader)));
    for (way, kv) in [("hangs", hangs), ("fails", fails)] {
        for (path, answer, kinds) in [
            (
                GROUPS,
                list(),
                json!([{"name": "audit", "kind": null}, {"name": "ledger", "kind": "kafka"}]),
            ),
            (
                "/api/v1/consumer-groups/audit",
                one(),
                json!({"orders": {"kind": null}}),
            ),
            (
                "/api/v1/consumer-groups/lagging",
                lagging(),
                json!([{"consumer_group": "audit", "kind": null}]),
            ),
        ] {
            let home = Part::answers(200, answer).with_kv(move |_, _| kv());
            let r = router(vec![home, Part::answers(404, json!({}))]);
            let (out, body) = get(&r, ctx(), path).await;
            assert_eq!(out.status, 200, "{path}, its KV {way}: {body}");
            assert_eq!(body, kinds, "{path}, its KV {way}");
            assert_eq!(out.missing, Some(vec![0]), "{path}, its KV {way}");
        }
    }
    // It says that they are none of Kafka's.
    let r = router(vec![
        Part::answers(200, list()),
        Part::answers(200, json!([])),
    ]);
    let (out, body) = get(&r, ctx(), GROUPS).await;
    assert_eq!((&out.missing, body), (&None, list()));
}

/// A sub-cluster that takes the whole time of the parts leaves the time to mark
/// the Kafka groups.
#[tokio::test]
async fn the_kafka_groups_are_marked_after_a_part_took_its_whole_time() {
    let row = json!({"key": "qk:groups:audit", "value": {}});
    let home = Part::answers(
        200,
        json!([{"name": "audit", "kind": "queen", "queueName": "orders"}]),
    )
    .with_kv(move |ctx, _| {
        assert!(!ctx.deadline.expired(), "no time was left");
        Some(Ok(KvOut {
            results: vec![json!({"rows": [row]})],
        }))
    });
    let r = router(vec![home, Part::hangs()]);
    let (out, body) = get(&r, ctx(), GROUPS).await;
    assert_eq!(out.missing, Some(vec![1]), "{body}");
    assert_eq!(body[0]["kind"], "kafka", "{body}");
}

// ---------------------------------------------------------------------------
// Dashboard reads: a part that finds no room on its node
// ---------------------------------------------------------------------------

const STATUS: &str = "/api/v1/status";

/// The answers budget of the tests below, and a call of a node that has it.
fn budget() -> (ByteBudget, ReqCtx) {
    let budget = ByteBudget::new("t", 4 << 20);
    let mut ctx = ctx();
    ctx.answers = Some(Budget(budget.clone()));
    (budget, ctx)
}

/// A list of 600 points, with room for its text twice, as each part of a
/// dashboard read has.
fn paid(budget: &ByteBudget, list: &str) -> Result<ApiOut, RsmError> {
    let one = |i| json!({"timestamp": format!("{i:06}"), "pushMessages": i});
    let points: Vec<Value> = (0..600).map(one).collect();
    let mut out = ApiOut::json(200, json!({ list: points }).to_string());
    let room = budget.try_acquire(2 * out.body.len()).expect("room");
    out.permit = Some(Arc::new(room));
    Ok(out)
}

fn no_room() -> Result<ApiOut, RsmError> {
    Err(RsmError::Overloaded { retry_after_s: 1 })
}

fn too_large() -> Result<ApiOut, RsmError> {
    Err(RsmError::Rejected {
        code: "read_too_large".into(),
        message: "ask for a shorter time".into(),
    })
}

/// A sub-cluster that says `says(n)` to the nth call it gets, from 0 on, and
/// how many it got.
fn counted(
    says: impl Fn(usize) -> Result<ApiOut, RsmError> + Send + Sync + 'static,
) -> (Part, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let part = Part::new(move |_, _| Some(says(count.fetch_add(1, Relaxed))));
    (part, calls)
}

/// The router asks again, for every part, and holds room for none of them while
/// it waits: two reads that kept a part each would wait for each other.
#[tokio::test]
async fn parts_without_room_are_asked_again() {
    for path in [
        STATUS,
        "/api/v1/analytics/worker-metrics",
        "/api/v1/analytics/queue-ops",
        "/api/v1/analytics/workload",
        "/api/v1/analytics/queue-lag",
        "/api/v1/analytics/queue-parked-replicas",
        "/api/v1/analytics/retention",
    ] {
        let (budget, ctx) = budget();
        let room = budget.clone();
        let (has, has_calls) = counted(move |_| paid(&room, "series"));
        let room = budget.clone();
        let (short, short_calls) = counted(move |n| match n {
            0 | 1 => no_room(),
            _ => paid(&room, "series"),
        });
        // The test has one thread, and only the router's waits give it to this
        // task.
        let seen = Arc::new((AtomicUsize::new(0), AtomicU64::new(0)));
        let (looks, held) = (seen.clone(), budget.clone());
        let watch = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(5)).await;
                looks.0.fetch_add(1, Relaxed);
                looks.1.fetch_max(held.stats().held_bytes, Relaxed);
            }
        });
        let (out, body) = get(&router(vec![has, short]), ctx, path).await;
        watch.abort();
        assert_eq!((out.status, &out.missing), (200, &None), "{path}");
        assert_eq!(body["incomplete"], false, "{path}");
        let points = body["series"].as_array().map(Vec::len);
        assert_eq!(points, Some(1_200), "{path}");
        let calls = (has_calls.load(Relaxed), short_calls.load(Relaxed));
        assert_eq!(calls, (3, 3), "{path}");
        assert!(seen.0.load(Relaxed) > 0, "{path}: nobody looked");
        assert_eq!(seen.1.load(Relaxed), 0, "{path}: held while it waits");
        assert!(budget.stats().held_bytes >= out.body.len() as u64, "{path}");
        drop(out);
        assert_eq!(budget.stats().held_bytes, 0, "{path}");
    }
}

/// Points are values while they are joined, which takes room of its own. A read
/// that finds none gives its parts back and comes again too.
#[tokio::test]
async fn a_read_without_room_to_join_its_parts_comes_again() {
    let (budget, ctx) = budget();
    let others = Mutex::new(budget.try_acquire(5 << 19));
    let room = budget.clone();
    let (first, calls) = counted(move |n| {
        if n == 1 {
            others.lock().unwrap().take();
        }
        paid(&room, "timeSeries")
    });
    let room = budget.clone();
    let (second, _) = counted(move |_| paid(&room, "timeSeries"));
    let (out, body) = get(&router(vec![first, second]), ctx, STATUS).await;
    assert_eq!((out.status, &out.missing), (200, &None));
    assert_eq!(body["timeSeries"].as_array().map(Vec::len), Some(600));
    assert_eq!(calls.load(Relaxed), 2);
}

/// A part that finds no room for as long as the read may last is missing, like
/// one that does not come. When no part comes, the reader is told to come back.
#[tokio::test]
async fn a_part_that_never_finds_room_is_missing() {
    let (budget, ctx) = budget();
    let room = budget.clone();
    let (has, _) = counted(move |_| paid(&room, "series"));
    let (short, calls) = counted(|_| no_room());
    let (out, body) = get(&router(vec![has, short]), ctx, STATUS).await;
    assert_eq!((out.status, &out.missing), (200, &Some(vec![1])));
    assert_eq!(body["subClustersMissing"], json!([1]));
    assert_eq!(body["series"].as_array().map(Vec::len), Some(600));
    // Again after 50, 100, 200 and 400 ms: 800 more are past the time of the
    // parts.
    let asked = calls.load(Relaxed);
    assert!((2..=5).contains(&asked), "asked {asked} times");

    // With more time it goes on for two seconds.
    let (first, calls) = counted(|_| no_room());
    let r = router(vec![first, Part::new(|_, _| Some(no_room()))]);
    let mut ctx = self::ctx();
    ctx.deadline = Deadline::after(Duration::from_secs(30));
    let out = ask(&r, ctx, req("GET", STATUS, Value::Null)).await;
    assert!(matches!(out, Err(RsmError::Overloaded { .. })), "{out:?}");
    let asked = calls.load(Relaxed);
    assert!((2..=6).contains(&asked), "asked {asked} times");
}

/// A part that is too large will never have room, and what another list lacks is
/// not a matter of room: nobody is asked twice.
#[tokio::test]
async fn only_a_part_without_room_is_asked_again() {
    for (path, says) in [
        (STATUS, too_large as fn() -> Result<ApiOut, RsmError>),
        (STATUS, || Err(RsmError::NoLeader)),
        (QUEUES, no_room),
    ] {
        let (budget, ctx) = budget();
        let (has, calls) = counted(move |_| paid(&budget, "series"));
        let lacks = Part::new(move |_, _| Some(says()));
        let (out, _) = get(&router(vec![has, lacks]), ctx, path).await;
        assert_eq!((out.status, &out.missing), (200, &Some(vec![1])), "{path}");
        assert_eq!(calls.load(Relaxed), 1, "{path}");
    }
    // Where every part is too large, the read says so.
    let large = || Part::new(|_, _| Some(too_large()));
    let r = router(vec![large(), large()]);
    let out = ask(&r, ctx(), req("GET", STATUS, Value::Null)).await;
    let says_why = matches!(&out, Err(RsmError::Rejected { code, .. }) if code == "read_too_large");
    assert!(says_why, "{out:?}");
}

/// The Cluster page's read of every node's samples comes again in the same way,
/// and where no sub-cluster has an answer it says why. Until 2026-12-30 it then
/// answered 200, with every node missing.
#[tokio::test]
async fn the_cluster_page_comes_again_and_says_why_it_has_nothing() {
    let path = "/api/v1/analytics/system-metrics";
    let samples = || {
        let one = json!({"replicas": [{"hostname": "node-1"}], "replicaCount": 1,
                         "pointCount": 60, "nodesMissing": []});
        Ok(ApiOut::json(200, one.to_string()))
    };
    let (own, calls) = counted(move |n| if n < 2 { no_room() } else { samples() });
    let (out, body) = get(&router_that_starts(own), ctx(), path).await;
    assert_eq!((out.status, &body["replicaCount"]), (200, &json!(1)));
    assert_eq!(calls.load(Relaxed), 3);

    let (own, calls) = counted(|_| too_large());
    let r = router_that_starts(own);
    let out = ask(&r, ctx(), req("GET", path, Value::Null)).await;
    let says_why = matches!(&out, Err(RsmError::Rejected { code, .. }) if code == "read_too_large");
    assert!(says_why, "{out:?}");
    assert_eq!(calls.load(Relaxed), 1);

    // One that hangs takes the time of the parts, and no more.
    let (out, body) = get(&router_that_starts(Part::hangs()), ctx(), path).await;
    assert_eq!((out.status, &body["replicaCount"]), (200, &json!(0)));

    // What paid for the parts pays for the page until that is sent.
    let (room, ctx) = budget();
    let pays = room.clone();
    let own = Part::new(move |_, _| Some(paid(&pays, "replicas")));
    let (out, body) = get(&router_that_starts(own), ctx, path).await;
    assert_eq!(body["replicas"].as_array().map(Vec::len), Some(600));
    assert!(room.stats().held_bytes >= out.body.len() as u64);
    drop(out);
    assert_eq!(room.stats().held_bytes, 0);
}
