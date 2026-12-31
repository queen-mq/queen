//! Raft groups on their own nodes (PLAN_NAMESPACES.md phase 2,
//! `QUEEN_GROUP_MEMBERS`): four nodes, the tenant group 0 on nodes 1-3 and the
//! namespace group 1 on nodes 2-4, each a real openraft cluster over
//! localhost. Node 1 does not run group 1 and node 4 does not run group 0:
//! their routers hold a remote group for it, and every call of it goes to a
//! member's Raft port (`/raft/v1/call`), where the member's facade answers it.
//!
//! What it proves: a namespace is placed from a node that does not run its
//! group; a push, a pop, an ack, a renew, a KV call and the catalog itself
//! all work from every node, whichever group they need and whether or not
//! the node runs it; and the data of each group lives only on its members.
//! All of it twice: with each group on its own Raft port (port + g), and with
//! every group on its node's one Raft port (`QUEEN_RAFT_GROUP_PORTS=0`,
//! `replicator::raft::shared_port`), where nothing listens on port + g.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::namespaces;
use crate::rsm::batcher::BatcherConfig;
use crate::rsm::facade::groups::remote::RemoteGroup;
use crate::rsm::facade::groups::{group_place, placement_with, served, GroupRouter};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiOut, ApiReq, Deadline, KvReq, PopReq, PushReq, RenewReq, ReqCtx, Rsm, RsmBuildCtx,
    TxnReq,
};
use crate::rsm::link::driver::LinkSetup;
use crate::rsm::replicator::raft::cluster::group_raft_addr;
use crate::rsm::replicator::raft::{ClusterConfig, RaftOpts};

use super::ports::free_port_runs;
use super::retry::{api_until_answered, step_until_answered, until_answered};

const TENANT: &str = "acme";
const TOKEN: &str = "the-clusters-token";
/// Node ids of each group's members.
const MEMBERS: [&[u64]; 2] = [&[1, 2, 3], &[2, 3, 4]];

static SEQ: AtomicU64 = AtomicU64::new(0);
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-nsnodes-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

/// Node `n`'s client (HTTP) address in these tests: `127.0.0.1:n`, a port
/// nothing listens on (no call here goes to a client address), one a node so
/// the routing map's addresses can be told apart.
fn client_addr(n: u64) -> String {
    format!("127.0.0.1:{n}")
}

fn cluster_config(ports: &[u16], id: u64) -> ClusterConfig {
    let peers = ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{}=127.0.0.1:{p}/{}", i + 1, client_addr(i as u64 + 1)))
        .collect::<Vec<_>>()
        .join(",");
    ClusterConfig::parse(
        id,
        &peers,
        Some(&format!("127.0.0.1:{}", ports[id as usize - 1])),
        Some(TOKEN.to_string()),
    )
    .expect("cluster config")
}

fn test_opts() -> RaftOpts {
    RaftOpts {
        exit_on_restart: false,
        purge_hold: Duration::from_secs(600),
        log_keep: 4096,
        purge_batch: 1024,
        cache_cap: 512 << 20,
        join: false,
        force_recover: None,
        apply_skip: Vec::new(),
        promote_max_lag: 1000,
        kinds: Some(crate::rsm::effect::SUPPORTED_KINDS_VERSION),
        link_hold: Duration::from_secs(3600),
        link_hold_disk_pct: 100.0,
        member_hold: Duration::ZERO,
        member_hold_disk_pct: 100.0,
    }
}

fn build_ctx(dir: &Path) -> RsmBuildCtx {
    RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    }
}

struct Node {
    router: GroupRouter,
    /// This node's facades of the groups it runs, by group.
    local: Vec<Option<Arc<RaftFacade>>>,
}

/// Node `id`: the groups it is a member of, opened; the others, remote.
/// `own_ports`: `QUEEN_RAFT_GROUP_PORTS` (off: every group on the node's one
/// Raft port).
fn open_node(dir: &Path, ports: &[u16], id: u64, own_ports: bool) -> Node {
    open_node_in(dir, ports, id, own_ports, &MEMBERS)
}

/// [`open_node`] in a cluster whose group `g` runs on `members[g]`: group 0
/// the tenant group, the others namespace groups.
fn open_node_in(dir: &Path, ports: &[u16], id: u64, own_ports: bool, members: &[&[u64]]) -> Node {
    let mut base = cluster_config(ports, id);
    base.group_ports = own_ports;
    let pins = Arc::new(HashMap::new());
    let mut local = Vec::new();
    for (g, m) in members.iter().enumerate() {
        if m.contains(&id) {
            let cluster = base.for_group_members(g, m).expect("group config");
            let f = RaftFacade::open_link_group_for_test(
                &build_ctx(dir),
                BatcherConfig {
                    maintenance_every_ms: 0,
                    ..BatcherConfig::from_env()
                },
                (cluster, test_opts()),
                LinkSetup::default(),
                placement_with(g, 1, members.len() - 1, &pins),
                group_place(g, 1, &pins),
            )
            .unwrap_or_else(|e| panic!("open node {id}, group {g}: {e}"));
            let f = Arc::new(f);
            f.serve_group_calls(tokio::runtime::Handle::current());
            local.push(Some(f));
        } else {
            local.push(None);
        }
    }
    Node {
        router: router_of(&local, ports, members),
        local,
    }
}

/// A node's router over the groups it runs (`local`) and, for the others,
/// their members over the network.
fn router_of(local: &[Option<Arc<RaftFacade>>], ports: &[u16], members: &[&[u64]]) -> GroupRouter {
    let mut groups: Vec<Arc<dyn Rsm>> = Vec::new();
    let mut flags = Vec::new();
    for (g, m) in members.iter().enumerate() {
        match &local[g] {
            Some(f) => {
                groups.push(f.clone());
                flags.push(true);
            }
            None => {
                let addrs: Vec<String> = m
                    .iter()
                    .map(|n| {
                        group_raft_addr(&format!("127.0.0.1:{}", ports[*n as usize - 1]), g)
                            .expect("addr")
                    })
                    .collect();
                groups.push(Arc::new(RemoteGroup::new(g, addrs, Some(TOKEN.into()))));
                flags.push(false);
            }
        }
    }
    GroupRouter::with_remote(groups, flags, 1, HashMap::new())
}

fn ctx() -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(15)))
}

fn parse(s: &str) -> Value {
    serde_json::from_str(s).unwrap_or_else(|e| panic!("json {s}: {e}"))
}

fn item(queue: &str, n: u64, txn: &str) -> Value {
    json!({"queue": queue, "partition": "p0", "payload": {"n": n}, "transactionId": txn})
}

/// One call of the HTTP API through router `r`: its answer.
async fn api(r: &GroupRouter, method: &str, path: &str, body: Option<Value>) -> ApiOut {
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query: None,
        body: body.map_or_else(Vec::new, |b| b.to_string().into_bytes()),
    };
    api_until_answered(r, ctx(), req)
        .await
        .unwrap_or_else(|e| panic!("{method} {path}: {e}"))
}

/// Places namespace `ns` in group `g`, through router `r`.
async fn place(r: &GroupRouter, ns: &str, g: usize) {
    let path = format!("/api/v1/namespaces/{ns}");
    let out = api(r, "PUT", &path, Some(json!({ "group": g }))).await;
    assert_eq!(out.status, 200, "{}", out.body);
}

async fn push(r: &dyn Rsm, items: Value) -> Vec<Value> {
    push_by(r, items).await.0
}

/// [`push`], and who served it ([`served`]): each try has a scope of its own,
/// as every request has one at the HTTP edge.
async fn push_by(r: &dyn Rsm, items: Value) -> (Vec<Value>, Option<(usize, Option<u64>)>) {
    let raw = json!({ "items": items }).to_string().into_bytes();
    let call = |cx| async {
        let (out, by) = served::scope(r.push(cx, PushReq { raw: raw.clone() })).await;
        out.map(|out| (out, by))
    };
    let (out, by) = until_answered(ctx(), call).await.expect("push");
    (
        parse(&out.body).as_array().expect("push answer").clone(),
        by,
    )
}

async fn pop(r: &dyn Rsm, queue: &str) -> Value {
    let req = PopReq {
        queue: queue.into(),
        group: None,
        batch: 10,
        auto_ack: false,
        wait: false,
        timeout_ms: 1000,
        options: Default::default(),
    };
    let out = until_answered(ctx(), |cx| r.pop_wildcard(cx, req.clone()))
        .await
        .expect("pop");
    if out.empty {
        Value::Null
    } else {
        parse(&out.body)
    }
}

/// Every group this node runs has a leader and reads catalogue version 9.
async fn ready(nodes: &[Node]) {
    let end = Instant::now() + Duration::from_secs(60);
    for (i, n) in nodes.iter().enumerate() {
        for (g, f) in n.local.iter().enumerate() {
            let Some(f) = f else { continue };
            while !(f.cluster_allows(crate::rsm::effect::VERSION_9)
                && Rsm::health(&**f).leader_known)
            {
                assert!(
                    Instant::now() < end,
                    "node {}, group {g}: no leader at version 9",
                    i + 1
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

async fn close(nodes: Vec<Node>) {
    let mut facades = Vec::new();
    for n in nodes {
        drop(n.router);
        facades.extend(n.local.into_iter().flatten());
    }
    for f in facades {
        let mut f = f;
        // The call handler holds a weak reference only.
        let end = Instant::now() + Duration::from_secs(10);
        let f = loop {
            match Arc::try_unwrap(f) {
                Ok(f) => break f,
                Err(back) => {
                    assert!(Instant::now() < end, "a facade is still shared");
                    f = back;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        f.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_node_serves_every_group_and_each_groups_data_lives_on_its_members() {
    every_node_serves_every_group(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_same_with_one_raft_port_per_node() {
    every_node_serves_every_group(false).await;
}

/// What a node's base Raft port says it serves.
async fn served_on(port: u16) -> Value {
    let client = crate::rsm::replicator::raft::rpc_client::http_client();
    let answer = crate::rsm::replicator::raft::rpc_client::post(
        &client,
        &format!("http://127.0.0.1:{port}/raft/v1/groups"),
        Some(TOKEN),
        "application/json",
        axum::body::Body::empty(),
        Duration::from_secs(2),
    )
    .await
    .expect("the base port answers");
    serde_json::from_slice(&answer).expect("json")
}

async fn every_node_serves_every_group(own_ports: bool) {
    let _one = ONE_AT_A_TIME.lock().await;
    let ports = free_port_runs(4, 2);
    let dirs: Vec<PathBuf> = (0..4).map(|_| scratch("node")).collect();
    let mut opening = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        let (dir, ports) = (dir.clone(), ports.clone());
        let rt = tokio::runtime::Handle::current();
        let (opened, open) = tokio::sync::oneshot::channel();
        // A thread of its own, not the runtime's blocking pool, which the
        // runtime waits for when the test ends: a fresh node waits for every
        // peer to answer before it starts a cluster, and one that reaches
        // none waits without end. The test fails instead.
        std::thread::spawn(move || {
            let _guard = rt.enter();
            let _ = opened.send(open_node(&dir, &ports, i as u64 + 1, own_ports));
        });
        opening.push(open);
    }
    let mut nodes = Vec::new();
    for o in opening {
        let opened = tokio::time::timeout(Duration::from_secs(60), o)
            .await
            .expect("every node opens within 60 s (its peers answer it)");
        nodes.push(opened.expect("open"));
    }
    ready(&nodes).await;
    // Every node's base port serves its groups; with one port per node,
    // nothing listens on port + 1, and group 1 got its leader over the base
    // ports alone.
    for (i, groups) in [json!([0]), json!([0, 1]), json!([0, 1]), json!([1])]
        .into_iter()
        .enumerate()
    {
        let said = served_on(ports[i]).await;
        assert_eq!(
            said,
            json!({"groups": groups, "ownPorts": own_ports, "subCluster": null}),
            "node {}",
            i + 1
        );
        let own = std::net::TcpStream::connect(("127.0.0.1", ports[i] + 1)).is_ok();
        assert_eq!(own, own_ports && i > 0, "node {}: port + 1", i + 1);
    }
    let (n1, n4) = (&nodes[0].router, &nodes[3].router);

    // Placed from node 1, which does not run group 1.
    place(n1, "billing", 1).await;
    // In billing by its configure (`.namespace()`), from node 4, which does
    // not run the default group that keeps its catalog row.
    configure_through(n4, json!({"queue": "billing.x", "namespace": "billing"})).await;

    // Pushed through node 1, popped through node 4, acked through node 1.
    let answers = push(
        n1,
        json!([item("billing.x", 1, "b1"), item("orders", 2, "o1")]),
    )
    .await;
    assert!(
        answers.iter().all(|a| a["status"] == "queued"),
        "{answers:?}"
    );
    let got = pop(n4, "billing.x").await;
    assert_eq!(got["messages"][0]["data"]["n"], 1, "{got}");
    let pid: u64 = got["partitionId"].as_str().unwrap().parse().unwrap();
    assert_eq!(namespaces::group_of_pid(pid), Some(1));
    let lease = got["leaseId"].as_str().unwrap().to_string();
    let renew = RenewReq {
        lease_id: lease.clone(),
        seconds: 30,
    };
    let renewed = until_answered(ctx(), |cx| n1.renew(cx, renew.clone()))
        .await
        .expect("renew through a node that does not run the group");
    assert_eq!(parse(&renewed.body)["success"], true, "{}", renewed.body);
    let ack = AckReq {
        queue: None,
        group: String::new(),
        raw: json!({"consumerGroup": "__QUEUE_MODE__", "acknowledgments": [{
            "transactionId": "b1", "partitionId": got["partitionId"],
            "leaseId": lease, "status": "completed"}]})
        .to_string()
        .into_bytes(),
    };
    let acked = until_answered(ctx(), |cx| n1.ack(cx, ack.clone()))
        .await
        .expect("ack");
    assert_eq!(parse(&acked.body)[0]["success"], true, "{}", acked.body);

    // The default group's queue, popped through node 4, which does not run it.
    let orders = pop(n4, "orders").await;
    assert_eq!(orders["messages"][0]["data"]["n"], 2, "{orders}");

    // KV of the default namespace written through node 4, read through node 1.
    let put = KvReq {
        ops: vec![json!({"op":"put","ns":"orders","key":"k","value":7,"ttlSeconds":600})],
    };
    // A new request each time: it sets a ttl ([`until_answered`]).
    until_answered(ctx(), |_| n4.kv(ctx(), put.clone()))
        .await
        .expect("put through node 4");
    let get = KvReq {
        ops: vec![json!({"op":"get","ns":"orders","key":"k"})],
    };
    let read = until_answered(ctx(), |cx| n1.kv(cx, get.clone()))
        .await
        .expect("get through node 1");
    assert_eq!(read.results[0]["value"], 7, "{:?}", read.results);
    // The HTTP layer reads raw values; through a group the node does not run
    // they come back plain (a raw value is spliced by the process that read
    // it, with its own token).
    let raw = until_answered(ctx(), |cx| n4.kv_raw(cx, get.clone()))
        .await
        .expect("raw get through node 4");
    assert_eq!(raw.results[0]["value"], 7, "{:?}", raw.results);

    // Each group's data is on its members only: node 1 has no group 1 at
    // all, node 4 no group 0.
    assert!(nodes[0].local[1].is_none() && nodes[3].local[0].is_none());
    assert!(!dirs[0].join("groups").join("g1").exists());

    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// `POST /api/v1/configure` `body` through router `r`.
async fn configure_through(r: &GroupRouter, body: Value) {
    let out = api(r, "POST", "/api/v1/configure", Some(body)).await;
    assert!(out.status < 300, "{}", out.body);
}

/// The four nodes, open and ready (as [`every_node_serves_every_group`]
/// opens them): `(nodes, their directories)`.
async fn open_cluster(own_ports: bool) -> (Vec<Node>, Vec<PathBuf>) {
    let (nodes, dirs, _) = open_cluster_in(own_ports, &MEMBERS).await;
    (nodes, dirs)
}

/// [`open_cluster`] with group `g` on `members[g]`: `(nodes, their
/// directories, their base ports)`.
async fn open_cluster_in(
    own_ports: bool,
    members: &'static [&'static [u64]],
) -> (Vec<Node>, Vec<PathBuf>, Vec<u16>) {
    let ports = free_port_runs(4, members.len());
    let dirs: Vec<PathBuf> = (0..4).map(|_| scratch("node")).collect();
    let mut opening = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        let (dir, ports) = (dir.clone(), ports.clone());
        let rt = tokio::runtime::Handle::current();
        let (opened, open) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _guard = rt.enter();
            let _ = opened.send(open_node_in(&dir, &ports, i as u64 + 1, own_ports, members));
        });
        opening.push(open);
    }
    let mut nodes = Vec::new();
    for o in opening {
        let opened = tokio::time::timeout(Duration::from_secs(60), o)
            .await
            .expect("every node opens within 60 s (its peers answer it)");
        nodes.push(opened.expect("open"));
    }
    ready(&nodes).await;
    (nodes, dirs, ports)
}

/// The member of group `g` that leads it now, by node index.
fn leader_of(nodes: &[Node], g: usize) -> Option<usize> {
    nodes.iter().position(|n| {
        n.local[g]
            .as_ref()
            .is_some_and(|f| Rsm::health(&**f).role == "leader")
    })
}

/// [`leader_of`], once there is one: a loaded machine can leave a group
/// without a leader for a while.
async fn leading(nodes: &[Node], g: usize) -> usize {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(leader) = leader_of(nodes, g) {
            return leader;
        }
        assert!(Instant::now() < end, "group {g} has no leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The leader of a step's group changes between its prepare and its finish
/// (2026-12-17): the new leader holds the step's partition for it (the
/// prepare's pin), and takes the rows the finish writes in ITS term — rows
/// it does not adopt as a rule — so the message the step acked never comes
/// again, and the stored cursor is past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_steps_ack_holds_across_a_change_of_leader_before_its_finish() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs) = open_cluster(false).await;
    let (n1, n4) = (&nodes[0].router, &nodes[3].router);
    place(n1, "billing", 1).await;
    configure_through(
        n4,
        json!({"queue": "billing.x", "namespace": "billing", "options": {"leaseTime": 1}}),
    )
    .await;
    push(n1, json!([item("billing.x", 1, "b1")])).await;
    let got = pop(n4, "billing.x").await;
    assert_eq!(got["messages"][0]["transactionId"], "b1", "{got}");

    // A step that acks it, prepared in group 1 and decided commit; its router
    // went away before the finish.
    let step = "0193b1c2-0000-7000-8000-00000000ac02".to_string();
    let ack = json!({"operations": [{
        "type": "ack", "transactionId": "b1",
        "partitionId": got["partitionId"], "leaseId": got["leaseId"],
        "status": "completed"}]});
    let hold = Duration::from_secs(5);
    prepare_part(&nodes, 1, 1, &step, hold, vec![1], ack).await;
    // Decided in its decision group: group 1, its only one.
    decide_commit(&nodes, 1, 1, &step).await;

    // Group 1's leader hands its leadership over.
    let old = leading(&nodes, 1).await;
    nodes[old].local[1]
        .as_ref()
        .expect("a member")
        .hand_off_leadership(Duration::from_secs(5))
        .await;
    let end = Instant::now() + Duration::from_secs(30);
    let new = loop {
        match leader_of(&nodes, 1) {
            Some(l) if l != old => break l,
            _ => {
                assert!(Instant::now() < end, "group 1 got no new leader");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    assert_ne!(new, old);

    // The new leader holds the step's cursor by its pin, read when it began
    // to lead (every entry of the terms before applied by then).
    let step_id = crate::frames::uuid_string_to_bytes(&step).expect("a uuid");
    let engine = nodes[new].local[1]
        .as_ref()
        .expect("the leader runs group 1")
        .engine_for_test();
    // A node's role is "leader" a moment before its engine is: the engine
    // reads the pins first and serves nothing until it has them.
    let end = Instant::now() + Duration::from_secs(30);
    while !engine.leads_for_test() {
        assert!(Instant::now() < end, "the new leader's engine never led");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        engine.step_settled(&step_id),
        "the new leader holds no pin of the step: {}",
        engine.pins_for_test()
    );
    // The lease ran out: the new leader still holds the message for the step.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(pop(n1, "billing.x").await, Value::Null, "the step holds it");

    // Past its deadline the resolver finishes it as decided: committed (the
    // resolver of the node that leads the group).
    let end = Instant::now() + Duration::from_secs(60);
    while nodes[new].router.resolve_cross_steps().await == 0 {
        assert!(Instant::now() < end, "the resolver never finished the step");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let after = pop(n1, "billing.x").await;
    if !after.is_null() {
        // What the step's group holds of it: its finished mark says how it
        // ended (a diagnostic for a failure seen 3 times on 12-17).
        let mut rows = Vec::new();
        for key in [
            namespaces::cross_done_key(&step),
            namespaces::cross_prep_key(&step),
            namespaces::cross_decision_key(&step),
        ] {
            let got = nodes[new].local[1]
                .as_ref()
                .expect("the leader runs group 1")
                .kv(
                    ctx(),
                    KvReq {
                        ops: vec![json!({"op":"get","ns":namespaces::CROSS_KV_NS,"key":key})],
                    },
                )
                .await;
            rows.push(format!("{key}: {got:?}"));
        }
        let now_leads = leader_of(&nodes, 1);
        panic!(
            "b1 was acked, but came again: {after}; step rows: {rows:?}; leader then {new}, \
             now {now_leads:?}; its engine's pins: {}",
            engine.pins_for_test()
        );
    }
    // Read on the leader, which applied the finish before it answered it (a
    // follower may not have yet).
    let depth = nodes[new].local[1]
        .as_ref()
        .expect("the leader runs group 1")
        .depth(
            ctx(),
            crate::rsm::facade::DepthReq {
                queue: "billing.x".into(),
                group: Some("__QUEUE_MODE__".into()),
            },
        )
        .await
        .expect("depth");
    assert_eq!(depth.pending, 0, "the stored cursor is past b1");
    // Nothing writes the old cursor back: the next message is the only one.
    push(n1, json!([item("billing.x", 2, "b2")])).await;
    let next = pop(n4, "billing.x").await;
    let txns: Vec<&str> = next["messages"]
        .as_array()
        .map(|m| {
            m.iter()
                .filter_map(|x| x["transactionId"].as_str())
                .collect()
        })
        .unwrap_or_default();
    if txns != ["b2"] {
        // A diagnostic for the failure seen on Linux CI on 12-17 (the next
        // message not delivered after the step finished).
        let pid: u64 = got["partitionId"].as_str().unwrap().parse().unwrap();
        let states: Vec<String> = nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| {
                n.local[1].as_ref().map(|f| {
                    format!(
                        "node {}: {}",
                        i + 1,
                        f.engine_for_test().part_for_test(pid, "__QUEUE_MODE__")
                    )
                })
            })
            .collect();
        let again = pop(n4, "billing.x").await;
        panic!(
            "b2 was not delivered: {next}; a second pop: {again}; leader then {new}, now \
             {:?}; group 1's engines: {states:?}",
            leader_of(&nodes, 1)
        );
    }

    drop(engine);
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Group `g`'s facade on node `n` stops: the node's router is built again
/// without it (the group, if the node runs it no more, reached over the
/// network), and the facade shuts down.
async fn stop_group(nodes: &mut [Node], n: usize, g: usize, ports: &[u16], members: &[&[u64]]) {
    let Some(f) = nodes[n].local[g].take() else {
        return;
    };
    // The old router held the facade too.
    nodes[n].router = router_of(&nodes[n].local, ports, members);
    let mut f = f;
    let end = Instant::now() + Duration::from_secs(10);
    let f = loop {
        match Arc::try_unwrap(f) {
            Ok(f) => break f,
            Err(back) => {
                assert!(
                    Instant::now() < end,
                    "node {}, group {g}: still shared",
                    n + 1
                );
                f = back;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    f.shutdown().await;
}

/// A read of `ns/key` through router `r`.
async fn kv_get(r: &GroupRouter, ns: &str, key: &str) -> Value {
    let get = KvReq {
        ops: vec![json!({"op": "get", "ns": ns, "key": key})],
    };
    let out = until_answered(ctx(), |cx| r.kv(cx, get.clone()))
        .await
        .unwrap_or_else(|e| panic!("get {ns}/{key}: {e:?}"));
    out.results[0]["value"].clone()
}

/// Every running member of groups `gs` has a leader at version 9 (after a
/// group stopped on some nodes: the others' leaders may have moved).
async fn ready_groups(nodes: &[Node], gs: &[usize]) {
    let end = Instant::now() + Duration::from_secs(60);
    for n in nodes {
        for &g in gs {
            let Some(f) = &n.local[g] else { continue };
            while !(f.cluster_allows(crate::rsm::effect::VERSION_9)
                && Rsm::health(&**f).leader_known)
            {
                assert!(Instant::now() < end, "group {g}: no leader");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// A part of step `step` in group `g`, prepared through node `n`'s facade of
/// it: `body` its share, `groups` the step's groups.
async fn prepare_part(
    nodes: &[Node],
    n: usize,
    g: usize,
    step: &str,
    deadline_in: Duration,
    groups: Vec<u32>,
    body: Value,
) {
    let f = nodes[n].local[g].as_ref().expect("the node runs the group");
    let raw = body.to_string().into_bytes();
    let out = until_answered(ctx(), |cx| {
        // From now, each time: past its deadline a part gets a no.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock");
        let cross = crate::rsm::facade::CrossRole::Prepare {
            step: step.to_string(),
            deadline_us: (now + deadline_in).as_micros() as i64,
            groups: groups.clone(),
            decider: None,
        };
        let cx = ReqCtx {
            cross: Some(cross),
            ..cx
        };
        f.transaction(cx, TxnReq { raw: raw.clone() })
    })
    .await
    .expect("prepare");
    assert_eq!(parse(&out.body)["vote"], "yes", "group {g}: {}", out.body);
}

/// Step `step` is decided commit in `g`, its decision group, through node
/// `n`'s facade of it.
async fn decide_commit(nodes: &[Node], n: usize, g: usize, step: &str) {
    let f = nodes[n].local[g].as_ref().expect("the node runs the group");
    let decide = crate::rsm::planner::catalog::CatalogOp::CrossDecide {
        step: step.to_string(),
        commit: true,
    };
    until_answered(ctx(), |cx| f.catalog_change(cx, decide.clone()))
        .await
        .expect("decided");
}

/// The finish of [`prepare_part`]'s part, committed.
async fn finish_part(nodes: &[Node], n: usize, g: usize, step: &str, body: Value) {
    let f = nodes[n].local[g].as_ref().expect("the node runs the group");
    let raw = body.to_string().into_bytes();
    let cx = ReqCtx {
        cross: Some(crate::rsm::facade::CrossRole::Finish {
            step: step.to_string(),
            commit: true,
        }),
        ..ctx()
    };
    until_answered(cx, |cx| f.transaction(cx, TxnReq { raw: raw.clone() }))
        .await
        .expect("finish");
}

/// The records of `queue`'s `partition` as node `n` reads them in group `g`,
/// in order: each one's payload field `m`.
async fn marks_of(nodes: &[Node], n: usize, g: usize, queue: &str, partition: &str) -> Vec<String> {
    let f = nodes[n].local[g].as_ref().expect("the node runs the group");
    let fetch = vec![crate::rsm::facade::RecordFetch {
        queue: queue.into(),
        partition: partition.into(),
        offset: 0,
        max_bytes: 1 << 20,
    }];
    // `Retry` when a step still holds the partition on this node.
    let got = until_answered(ctx(), |cx| f.fetch_records(cx, fetch.clone(), 0, 1))
        .await
        .expect("fetch");
    got.entries[0]
        .records
        .iter()
        .map(|r| {
            let v: Value = serde_json::from_slice(&r.payload).expect("json");
            v["m"].as_str().expect("m").to_string()
        })
        .collect()
}

/// [`marks_of`] once the partition holds `n` records, or after 30 s: a push is
/// answered when its entry is committed, and the node applies it a moment later.
async fn marks_when(nodes: &[Node], leader: usize, partition: &str, n: usize) -> Vec<String> {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let got = marks_of(nodes, leader, 1, "billing.x", partition).await;
        if got.len() >= n || Instant::now() > end {
            return got;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Namespace `billing` in group 1 with queue `billing.x`: `(nodes, their
/// directories, the node that leads group 1)`.
async fn open_with_billing() -> (Vec<Node>, Vec<PathBuf>, usize) {
    let (nodes, dirs) = open_cluster(false).await;
    place(&nodes[0].router, "billing", 1).await;
    configure_through(
        &nodes[3].router,
        json!({"queue": "billing.x", "namespace": "billing"}),
    )
    .await;
    let leader = leading(&nodes, 1).await;
    (nodes, dirs, leader)
}

/// A push over several partitions, one of them held by a step, through the
/// group's leader, a follower of it and a node that does not run it: the free
/// partitions are written at once, the held one when the step ends there, and
/// every message is answered `queued`. A push to the held partition alone does
/// the same; until 2026-12-22 one that named others too was answered at once,
/// with the held partition's messages as `error`, and they were lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_push_of_several_partitions_writes_the_held_one_when_its_step_ends() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, leader) = open_with_billing().await;
    let follower = (1..4)
        .find(|n| *n != leader)
        .expect("group 1 has followers");
    for (round, n) in [leader, follower, 0].into_iter().enumerate() {
        let step = format!("0193b1c2-0000-7000-8000-0000000b{round:04x}");
        let body = json!({"operations": [{"type": "push", "items": [
            {"queue": "billing.x", "partition": "held",
             "payload": {"m": format!("step-{round}")}, "transactionId": format!("s-{round}")}]}]});
        let hold = Duration::from_secs(60);
        prepare_part(&nodes, leader, 1, &step, hold, vec![1], body.clone()).await;
        let (free_a, free_b) = (format!("free-a-{round}"), format!("free-b-{round}"));
        let msg = |partition: &str, m: String| {
            json!({"queue": "billing.x", "partition": partition,
                   "payload": {"m": m}, "transactionId": m})
        };
        let raw = json!({"items": [
            msg(&free_a, format!("a-{round}")),
            msg("held", format!("h1-{round}")),
            msg("held", format!("h2-{round}")),
            msg(&free_b, format!("b-{round}")),
        ]})
        .to_string()
        .into_bytes();
        // When the last try was sent: a group that cannot take the push for a
        // moment refuses a try, and the push is sent again.
        let sent = std::cell::Cell::new(Instant::now());
        let pushing = until_answered(ctx(), |cx| {
            sent.set(Instant::now());
            nodes[n].router.push(cx, PushReq { raw: raw.clone() })
        });
        tokio::pin!(pushing);
        let waits = async {
            for (p, m) in [(&free_a, "a"), (&free_b, "b")] {
                assert_eq!(
                    marks_when(&nodes, leader, p, 1).await,
                    [format!("{m}-{round}")],
                    "node {}: a free partition does not wait for the held one",
                    n + 1
                );
            }
            // A push that is refused at once because of the step, instead of
            // waiting for it, never has a try this old.
            while sent.get().elapsed() < Duration::from_millis(600) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            out = &mut pushing => panic!("node {}: answered while the step holds one of its partitions: {out:?}", n + 1),
            _ = waits => {}
        }
        finish_part(&nodes, leader, 1, &step, body).await;
        let out = pushing.await.expect("the push");
        let v = parse(&out.body);
        for i in 0..4 {
            assert_eq!(v[i]["status"], "queued", "node {}, item {i}: {v}", n + 1);
        }
    }
    let held = marks_when(&nodes, leader, "held", 9).await;
    let want: Vec<String> = (0..3)
        .flat_map(|r| [format!("step-{r}"), format!("h1-{r}"), format!("h2-{r}")])
        .collect();
    assert_eq!(held, want, "each once, after the step that held it");
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// The caller of a pipelined push (the Kafka facade's produce) sends its next
/// one once this one is in the log: not while a partition of it, held by a
/// step, is still to be sent again. Told earlier, its next push would be in
/// the held partition before this one's messages.
///
/// The leader plans such a push or refuses it, and a busy machine can move the
/// leader in the middle: a try counts when the leader stayed, and each has
/// partitions of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pipelined_push_is_in_the_log_once_its_held_partition_is() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, _) = open_with_billing().await;
    for n in 1.. {
        let leader = leading(&nodes, 1).await;
        let led = || {
            let f = nodes[leader].local[1].as_ref().expect("runs group 1");
            let health = Rsm::health(&**f);
            (health.role, health.term)
        };
        let before = led();
        let Err(why) = pipelined_push_with_a_held_partition(&nodes, leader, n).await else {
            break;
        };
        assert!(n < 5 && led() != before, "try {n}, one leader: {why}");
    }
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// One try of [`a_pipelined_push_is_in_the_log_once_its_held_partition_is`];
/// the error says what went another way.
async fn pipelined_push_with_a_held_partition(
    nodes: &[Node],
    leader: usize,
    n: u32,
) -> Result<(), String> {
    use crate::rsm::facade::{OrderedPush, RecordPush};
    let (held, free) = (format!("held-{n}"), format!("free-{n}"));
    let step = format!("0193b1c2-0000-7000-8000-0000000c{n:04x}");
    let body = json!({"operations": [{"type": "push", "items": [
        {"queue": "billing.x", "partition": held,
         "payload": {"m": "step"}, "transactionId": "step"}]}]});
    let hold = Duration::from_secs(60);
    prepare_part(nodes, leader, 1, &step, hold, vec![1], body.clone()).await;
    let f = nodes[leader].local[1].as_ref().expect("runs group 1");
    let batch = |m: &str| -> Vec<RecordPush> {
        [&held, &free]
            .iter()
            .map(|p| RecordPush {
                queue: "billing.x".into(),
                partition: p.to_string(),
                payload: json!({ "m": m }).to_string().into_bytes(),
                txn: None,
                headers: Vec::new(),
            })
            .collect()
    };
    let ordered = |ordered| ReqCtx {
        ordered: Some(ordered),
        ..ctx()
    };
    let (hook, mut in_log) = OrderedPush::new();
    let first = f.push_records(ordered(hook), batch("1"));
    tokio::pin!(first);
    tokio::select! {
        said = &mut in_log => return Err(format!("told to send its next push ({said:?}) while the step holds one of its partitions")),
        out = &mut first => return Err(format!("answered while the step holds one of its partitions: {out:?}")),
        _ = tokio::time::sleep(Duration::from_millis(600)) => {}
    }
    finish_part(nodes, leader, 1, &step, body).await;
    // In the log: the next one is sent before this one is answered.
    let second = async {
        let told = in_log.await;
        let (hook, _) = OrderedPush::new();
        (told, f.push_records(ordered(hook), batch("2")).await)
    };
    let (first, (told, second)) = tokio::join!(first, second);
    if !told.as_ref().is_ok_and(|in_log| *in_log) {
        return Err(format!(
            "both partitions are in the log, and it says {told:?}"
        ));
    }
    for out in [first, second] {
        let queued = |r: &crate::rsm::facade::RecordPushed| r.status == "queued";
        if !out.as_ref().is_ok_and(|rs| rs.iter().all(queued)) {
            return Err(format!("not every message is queued: {out:?}"));
        }
    }
    for (partition, want) in [(&held, &["step", "1", "2"][..]), (&free, &["1", "2"][..])] {
        let got = marks_when(nodes, leader, partition, want.len()).await;
        if got != want {
            return Err(format!("{partition} holds {got:?}, not {want:?}"));
        }
    }
    Ok(())
}

/// The bad case of a push over many partitions: steps take some of them, others
/// each moment, all the while, so there is hardly a moment when every partition
/// is free. Each push still ends, with every message written once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_wide_push_ends_while_steps_keep_taking_its_partitions() {
    use std::sync::atomic::AtomicBool;
    const PARTITIONS: usize = 40;
    const STEPPERS: usize = 4;
    const PUSHES: usize = 15;
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, leader) = open_with_billing().await;
    let stop = AtomicBool::new(false);
    // Each has ten partitions of its own and always holds three of them, so
    // no step waits for another.
    let stepper = |k: usize| {
        let (nodes, stop) = (&nodes, &stop);
        async move {
            let mut n = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let items: Vec<Value> = (0..3)
                    .map(|j| {
                        let p = k * 10 + (n * 3 + j) % 10;
                        json!({"queue": "billing.x", "partition": format!("p{p}"),
                               "payload": {"m": "step"}, "transactionId": format!("s-{k}-{n}-{j}")})
                    })
                    .collect();
                let body = json!({"operations": [{"type": "push", "items": items}]});
                let step = format!("0193b1c2-0000-7000-8000-000{k:01x}{n:08x}");
                let hold = Duration::from_secs(60);
                prepare_part(nodes, leader, 1, &step, hold, vec![1], body.clone()).await;
                tokio::time::sleep(Duration::from_millis(30)).await;
                finish_part(nodes, leader, 1, &step, body).await;
                n += 1;
            }
            n
        }
    };
    let pusher = async {
        let mut took = Vec::new();
        for i in 0..PUSHES {
            let items: Vec<Value> = (0..PARTITIONS)
                .map(|p| {
                    json!({"queue": "billing.x", "partition": format!("p{p}"),
                           "payload": {"m": format!("w{i}")}, "transactionId": format!("w-{i}-{p}")})
                })
                .collect();
            let raw = json!({ "items": items }).to_string().into_bytes();
            let cx = ctx();
            let (t, deadline) = (Instant::now(), cx.deadline);
            let send = |cx| nodes[leader].router.push(cx, PushReq { raw: raw.clone() });
            let out = until_answered(cx, send).await;
            took.push(t.elapsed());
            // Its tries together have the time of one push.
            assert!(
                !deadline.expired(),
                "push {i} took {:?}: {:?}",
                t.elapsed(),
                out.as_ref().err()
            );
            let v = parse(&out.expect("the push ends within its deadline").body);
            for p in 0..PARTITIONS {
                assert_eq!(v[p]["status"], "queued", "push {i}, partition {p}: {v}");
            }
        }
        stop.store(true, Ordering::Relaxed);
        took
    };
    let (mut took, steps) = tokio::join!(
        pusher,
        futures_util::future::join_all((0..STEPPERS).map(stepper))
    );
    took.sort_unstable();
    eprintln!(
        "{PUSHES} pushes over {PARTITIONS} partitions, {} steps meanwhile: median {:?}, longest {:?}",
        steps.iter().sum::<usize>(),
        took[PUSHES / 2],
        took[PUSHES - 1]
    );
    // How many steps wrote each partition.
    let mut stepped = [0; PARTITIONS];
    for (k, n) in steps.iter().enumerate() {
        for i in 0..n * 3 {
            stepped[k * 10 + i % 10] += 1;
        }
    }
    let want: Vec<String> = (0..PUSHES).map(|i| format!("w{i}")).collect();
    for p in 0..PARTITIONS {
        let mut got = marks_when(&nodes, leader, &format!("p{p}"), PUSHES + stepped[p]).await;
        got.retain(|m| m != "step");
        assert_eq!(got, want, "p{p}: every push once, in order");
    }
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Every node's resolver, until `done` holds (at most 60 s).
async fn resolve_until<F, Fut>(nodes: &[Node], what: &str, done: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        for n in nodes {
            n.router.resolve_cross_steps().await;
        }
        if done().await {
            return;
        }
        assert!(Instant::now() < end, "never resolved: {what}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// The membership of [`a_step_between_namespace_groups_needs_no_default_group`]:
/// the tenant group on nodes 1-3, the namespace groups 1 and 2 on 2-4 and on
/// 1, 2 and 4; node 4 runs no tenant group.
const MEMBERS3: [&[u64]; 3] = [&[1, 2, 3], &[2, 3, 4], &[1, 2, 4]];

/// A step that cannot commit is told why, whichever node it is sent to: the one
/// that leads the part, one that follows and hears the reason from its leader,
/// and one that does not run the part's sub-cluster and hears it from a member.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_node_says_why_a_step_cannot_commit() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, _) = open_with_billing().await;
    let marker = |by: &str, op: &str| {
        json!({"op": op, "ns": "billing", "key": "done", "value": {"by": by},
               "ttlSeconds": 600, "required": true})
    };
    let first = &nodes[0].router;
    let seed = KvReq {
        ops: vec![marker("w1", "put")],
    };
    // A new request each time: it sets a ttl ([`until_answered`]).
    until_answered(ctx(), |_| first.kv(ctx(), seed.clone()))
        .await
        .expect("seed");
    let read = KvReq {
        ops: vec![json!({"op": "get", "ns": "billing", "key": "done"})],
    };
    let row = until_answered(ctx(), |cx| first.kv(cx, read.clone()))
        .await
        .expect("read the row")
        .results
        .remove(0);
    assert!(row["version"].is_u64(), "{row}");
    // The same for every node: had one of them written a message, the next
    // would be told `duplicate`.
    let step = json!({
        "operations": [{"type": "push", "items": [item("orders", 1, "o1"), item("billing.x", 1, "b1")]}],
        "kv": [marker("w2", "putIfAbsent")],
    });
    for (i, node) in nodes.iter().enumerate() {
        let raw = step.to_string().into_bytes();
        let out = step_until_answered(&node.router, ctx(), TxnReq { raw })
            .await
            .expect("an answer");
        let mut said = parse(&out.body);
        said["transactionId"].take();
        said["error"].take();
        assert_eq!(
            said,
            json!({"transactionId": null, "success": false, "reason": "kv_precondition",
                   "error": null, "results": [], "ok": false, "failedIndex": 2,
                   "kvReason": "exists", "version": row["version"], "value": {"by": "w1"}}),
            "node {}",
            i + 1
        );
    }
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// A step between two namespace groups is decided in the lower of them
/// (2026-12-17: in the tenant's default group until then), so with the
/// default group stopped on every node such a step still commits, one whose
/// router went away is aborted at its deadline, and one decided commit
/// survives a change of its decision group's leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_step_between_namespace_groups_needs_no_default_group() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (mut nodes, dirs, ports) = open_cluster_in(true, &MEMBERS3).await;
    // Placed and used through node 4, which runs no tenant group: its router
    // caches the tenant's catalog (and keeps it when a read of it fails).
    for (ns, g) in [("billing", 1), ("shop", 2)] {
        place(&nodes[3].router, ns, g).await;
    }
    let put = |ns: &str, v: u64| json!({"op":"put","ns":ns,"key":"k","value":v,"ttlSeconds":600});
    let both = |v: u64| TxnReq {
        raw: json!({"kv": [put("billing", v), put("shop", v)]})
            .to_string()
            .into_bytes(),
    };
    let out = step_until_answered(&nodes[3].router, ctx(), both(1))
        .await
        .expect("a step");
    assert!(out.committed, "{}", out.body);

    // The tenant group stops on nodes 1, 2 and 3: the default group is gone.
    for n in 0..3 {
        stop_group(&mut nodes, n, 0, &ports, &MEMBERS3).await;
    }
    ready_groups(&nodes, &[1, 2]).await;
    let short = ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(2)));
    let gone = nodes[3]
        .router
        .kv(
            short,
            KvReq {
                ops: vec![json!({"op":"put","ns":"orders","key":"k","value":1,"ttlSeconds":600})],
            },
        )
        .await;
    assert!(gone.is_err(), "the default group answers nothing: {gone:?}");

    // 1. A step between billing (group 1) and shop (group 2) commits.
    let out = step_until_answered(&nodes[3].router, ctx(), both(2))
        .await
        .expect("a step without the default group");
    assert!(out.committed, "{}", out.body);
    assert_eq!(kv_get(&nodes[3].router, "billing", "k").await, 2);
    assert_eq!(kv_get(&nodes[3].router, "shop", "k").await, 2);

    // 2. Decided commit in group 1, its decision group; group 1's leader
    //    hands over; the resolvers finish it as decided.
    let step = "0193b1c2-0000-7000-8000-0000000dec01";
    prepare_part(
        &nodes,
        3,
        1,
        step,
        Duration::from_secs(4),
        vec![1, 2],
        json!({"kv": [put("billing", 3)]}),
    )
    .await;
    prepare_part(
        &nodes,
        3,
        2,
        step,
        Duration::from_secs(4),
        vec![1, 2],
        json!({"kv": [put("shop", 3)]}),
    )
    .await;
    decide_commit(&nodes, 3, 1, step).await;
    let old = leading(&nodes, 1).await;
    nodes[old].local[1]
        .as_ref()
        .expect("a member")
        .hand_off_leadership(Duration::from_secs(5))
        .await;
    let end = Instant::now() + Duration::from_secs(30);
    while !matches!(leader_of(&nodes, 1), Some(l) if l != old) {
        assert!(Instant::now() < end, "group 1 got no new leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(4200)).await;
    let n4 = &nodes[3].router;
    resolve_until(&nodes, "the decided step", || async {
        kv_get(n4, "billing", "k").await == 3 && kv_get(n4, "shop", "k").await == 3
    })
    .await;

    // 3. A step whose router went away before deciding: aborted at its
    //    deadline, in group 1, nothing of it applied, its keys free.
    let step = "0193b1c2-0000-7000-8000-0000000dec02";
    prepare_part(
        &nodes,
        3,
        1,
        step,
        Duration::from_secs(2),
        vec![1, 2],
        json!({"kv": [put("billing", 4)]}),
    )
    .await;
    prepare_part(
        &nodes,
        3,
        2,
        step,
        Duration::from_secs(2),
        vec![1, 2],
        json!({"kv": [put("shop", 4)]}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(2200)).await;
    let free = || async {
        let w = nodes[3]
            .router
            .kv(
                ReqCtx::new(TENANT, Deadline::after(Duration::from_millis(500))),
                KvReq {
                    ops: vec![put("billing", 5)],
                },
            )
            .await;
        w.is_ok()
    };
    resolve_until(&nodes, "the step past its deadline", free).await;
    assert_eq!(
        kv_get(n4, "billing", "k").await,
        5,
        "its key was free again"
    );
    assert_eq!(kv_get(n4, "shop", "k").await, 3, "nothing of it applied");

    // Nodes 1-3 run no tenant group any more.
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Until every member of group `g` names `leader` as its leader (what a
/// member's answer header says, `Rsm::group_leader`), at most `within`.
async fn members_name(nodes: &[Node], g: usize, leader: u64, within: Duration) {
    let end = Instant::now() + within;
    loop {
        let said: Vec<Option<u64>> = nodes
            .iter()
            .filter_map(|n| n.local[g].as_ref())
            .map(|f| Rsm::group_leader(&**f))
            .collect();
        if said.iter().all(|l| *l == Some(leader)) {
            return;
        }
        assert!(
            Instant::now() < end,
            "group {g}: its members name {said:?}, not node {leader}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The routing call through router `r` (`GET /api/v1/namespaces`).
async fn routing_map(r: &GroupRouter) -> Value {
    let out = api(r, "GET", "/api/v1/namespaces", None).await;
    assert_eq!(out.status, 200, "{}", out.body);
    parse(&out.body)
}

/// Clients that route by namespace (PLAN_NAMESPACES.md): every node answers
/// the same routing map — each group's members by their CLIENT addresses and
/// its leader, under one version — and every answer the router serves names
/// the group that served it and the node that leads that group, as the node
/// that answered knows it (`groups::served`, the HTTP edge's two headers).
/// When group 1's leader hands over, the map and the answers name the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_node_answers_one_routing_map_and_names_who_served_and_leads() {
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs) = open_cluster(false).await;
    let (n1, n2, n4) = (&nodes[0].router, &nodes[1].router, &nodes[3].router);
    place(n1, "billing", 1).await;
    configure_through(n4, json!({"queue": "billing.x", "namespace": "billing"})).await;

    // Right after the start each group hands its leadership to its
    // preferred member (position g mod n, `ClusterConfig::for_group_members`),
    // which keeps it: wait until every member names it, so the leaders below
    // do not move under the answers.
    let preferred = |g: usize| MEMBERS[g][g % MEMBERS[g].len()];
    for g in 0..MEMBERS.len() {
        members_name(&nodes, g, preferred(g), Duration::from_secs(30)).await;
    }
    // From node 1 (no group 1) and node 4 (no group 0): one map.
    let end = Instant::now() + Duration::from_secs(20);
    let map = loop {
        let (a, b) = (routing_map(n1).await, routing_map(n4).await);
        let settled = (0..MEMBERS.len()).all(|g| a["routes"][g]["leader"] == preferred(g));
        if a == b && settled {
            break a;
        }
        assert!(
            Instant::now() < end,
            "nodes 1 and 4 never agreed: {a} / {b}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        map["namespaces"],
        json!([{"namespace": "billing", "group": 1}])
    );
    assert_eq!(
        map["queues"],
        json!([{"queue": "billing.x", "namespace": "billing"}])
    );
    assert_eq!(map["groups"]["default"], 0, "{map}");
    for (g, members) in MEMBERS.iter().enumerate() {
        let route = &map["routes"][g];
        let want: Vec<Value> = members
            .iter()
            .map(|n| json!({"id": n, "address": client_addr(*n), "voter": true}))
            .collect();
        assert_eq!(route["nodes"], Value::Array(want), "group {g}: {map}");
        let leads = leading(&nodes, g).await as u64 + 1;
        assert_eq!(route["leader"], leads, "group {g}: {map}");
    }
    let version = map["version"].as_str().expect("a version").to_string();
    let (leader0, leader1) = (
        map["routes"][0]["leader"]
            .as_u64()
            .expect("group 0's leader"),
        map["routes"][1]["leader"]
            .as_u64()
            .expect("group 1's leader"),
    );

    // Who served. A push of billing.x through node 2, a member of group 1:
    // group 1 and its leader.
    let (pushed, by) = push_by(n2, json!([item("billing.x", 1, "s1")])).await;
    assert_eq!(pushed[0]["status"], "queued", "{pushed:?}");
    assert_eq!(by, Some((1, Some(leader1))));
    // Through node 1, which does not run group 1: the group, and no leader
    // (its members answer for it).
    let (_, by) = push_by(n1, json!([item("billing.x", 2, "s2")])).await;
    assert_eq!(by, Some((1, None)));
    // A pop through node 4, a member of group 1; the default group's queue
    // through node 2, a member of group 0.
    let (got, by) = served::scope(pop(n4, "billing.x")).await;
    assert_eq!(got["messages"][0]["data"]["n"], 1, "{got}");
    assert_eq!(by, Some((1, Some(leader1))));
    let (_, by) = push_by(n2, json!([item("orders", 3, "s3")])).await;
    assert_eq!(by, Some((0, Some(leader0))));
    // One push over both groups is answered by both: it names neither.
    let (_, by) = push_by(
        n2,
        json!([item("billing.x", 4, "s4"), item("orders", 5, "s5")]),
    )
    .await;
    assert_eq!(by, None);

    // Group 1's leader hands over.
    let old = leading(&nodes, 1).await;
    nodes[old].local[1]
        .as_ref()
        .expect("a member")
        .hand_off_leadership(Duration::from_secs(5))
        .await;
    let end = Instant::now() + Duration::from_secs(30);
    let new = loop {
        match leader_of(&nodes, 1) {
            Some(l) if l != old => break l as u64 + 1,
            _ => {
                assert!(Instant::now() < end, "group 1 got no new leader");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    };
    // It keeps it: a node that handed leadership away is not handed it back
    // for a minute.
    members_name(&nodes, 1, new, Duration::from_secs(20)).await;
    // The map names it, under another version, from any node; and so does
    // the next answer of group 1 through a member.
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let m = routing_map(n1).await;
        if m["routes"][1]["leader"] == new {
            assert_ne!(m["version"], version.as_str(), "{m}");
            assert_eq!(routing_map(n4).await["version"], m["version"]);
            break;
        }
        assert!(
            Instant::now() < end,
            "the map never named the new leader: {m}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (_, by) = push_by(n2, json!([item("billing.x", 6, "s6")])).await;
    assert_eq!(
        by,
        Some((1, Some(new))),
        "the old leader was node {}",
        old + 1
    );

    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// One page of `ns`'s feed from position `from`, read as the SDKs do: from
/// the node they are given, then from the followers that a leader's 421 names,
/// each in its turn, for no more tries than there are nodes to ask and three.
async fn feed_page(nodes: &[Node], first: usize, known: &mut Vec<usize>, from: &Value) -> Value {
    let body = json!({"namespace": "billing", "from": from, "maxRecords": 3});
    let (mut at, mut tries) = (0, 0);
    while tries < known.len() + 3 {
        let node = known.get(at % known.len().max(1)).copied().unwrap_or(first);
        let out = api(
            &nodes[node].router,
            "POST",
            "/api/v1/feed",
            Some(body.clone()),
        )
        .await;
        let page = parse(&out.body);
        if out.status == 200 {
            // The next page is asked where this one was served.
            known.sort_by_key(|n| *n != node);
            return page;
        }
        assert_eq!((out.status, &page["code"]), (421, &json!("feed_on_leader")));
        for f in page["followers"].as_array().expect("followers") {
            let n = f["nodeId"].as_u64().expect("nodeId") as usize - 1;
            if !known.contains(&n) {
                known.push(n);
            }
        }
        (at, tries) = (at + 1, tries + 1);
    }
    panic!("from {from}, first node {first}: every node asked is a leader: {known:?}");
}

/// Two sub-clusters: no node has both groups.
const APART: [&[u64]; 2] = [&[1, 2], &[3, 4]];

/// A feed is read from followers, also from the copy that a move left in the
/// sub-cluster the namespace came from. Whichever node a reader begins at, it
/// gets every message once: no leader sends it to followers that would send it
/// back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn followers_serve_a_feed_through_a_move_whichever_node_is_asked() {
    let _one = ONE_AT_A_TIME.lock().await;
    a_feed_through_a_move(&MEMBERS).await;
    a_feed_through_a_move(&APART).await;
}

async fn a_feed_through_a_move(members: &'static [&'static [u64]]) {
    use crate::rsm::facade::groups::mover::{self, MoveGroups, MoveOptions};
    let (mut nodes, dirs, ports) = open_cluster_in(false, members).await;
    // A node without a group asks its leader first, as the catalog of a cluster
    // names it.
    let mut asked: Vec<Vec<u64>> = Vec::new();
    for (g, m) in members.iter().enumerate() {
        let leader = leading(&nodes, g).await as u64 + 1;
        let mut m = m.to_vec();
        m.sort_by_key(|n| *n != leader);
        asked.push(m);
    }
    let asked: Vec<&[u64]> = asked.iter().map(Vec::as_slice).collect();
    for n in &mut nodes {
        n.router = router_of(&n.local, &ports, &asked);
    }
    let r = &nodes[0].router;
    configure_through(r, json!({"queue": "invoices", "namespace": "billing"})).await;
    let push_all = |from: u64, to: u64| async move {
        for n in from..to {
            let out = push(r, json!([item("invoices", n, &format!("t{n}"))])).await;
            assert_eq!(out[0]["status"], "queued", "{out:?}");
        }
    };
    push_all(0, 12).await;
    let mut readers: Vec<(usize, Vec<usize>, Value, Vec<u64>)> = (0..nodes.len())
        .map(|n| (n, Vec::new(), json!("earliest"), Vec::new()))
        .collect();
    let take = |page: &Value, at: &mut Value, seen: &mut Vec<u64>| {
        let entries = page["entries"].as_array().expect("entries");
        seen.extend(entries.iter().map(|e| e["payload"]["n"].as_u64().unwrap()));
        // A follower that is behind says "caught up" at what it has applied.
        if page["next"].as_u64() > at.as_u64() {
            *at = page["next"].clone();
        }
    };
    for (first, known, at, seen) in &mut readers {
        let end = Instant::now() + Duration::from_secs(20);
        while seen.len() < 6 {
            assert!(Instant::now() < end, "node {first}: {seen:?}");
            let page = feed_page(&nodes, *first, known, at).await;
            take(&page, at, seen);
        }
    }
    let spec = crate::rsm::moving::MoveSpec {
        id: "m-feed-nodes".into(),
        tenant: TENANT.into(),
        namespace: "billing".into(),
        from: 0,
        to: 1,
        version: 0,
    };
    // Through its members, whichever leads.
    let group = |g: usize| -> Arc<dyn Rsm> {
        let addr = |n: &u64| {
            let node = format!("127.0.0.1:{}", ports[*n as usize - 1]);
            group_raft_addr(&node, g).expect("addr")
        };
        let addrs = members[g].iter().map(addr).collect();
        Arc::new(RemoteGroup::new(g, addrs, Some(TOKEN.into())))
    };
    let groups = MoveGroups {
        source: group(0),
        target: group(1),
        home: group(0),
    };
    mover::run(&groups, spec, MoveOptions::default(), &|_p| {})
        .await
        .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    drop(groups);
    push_all(12, 20).await;
    for (first, known, at, seen) in &mut readers {
        // Begun again on its node: a process that starts knows no follower.
        known.clear();
        let end = Instant::now() + Duration::from_secs(20);
        while seen.len() < 20 {
            assert!(Instant::now() < end, "node {first}, at {at}: {seen:?}");
            let page = feed_page(&nodes, *first, known, at).await;
            take(&page, at, seen);
        }
        assert_eq!(*seen, (0..20).collect::<Vec<_>>(), "node {first}");
    }
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// `orders` is in the tenant's home, `invoices` in a namespace placed in the
/// other sub-cluster. A feed of both is refused by every node, whatever it
/// runs: a follower of the home, a node without a member of it, and the home's
/// leader, which sends nobody to its followers for that.
///
/// A reader stops at this refusal. So a follower that is behind does not give
/// it for a queue that is deleted by now: it waits until it knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_feed_over_two_sub_clusters_is_refused_whichever_node_is_asked() {
    use super::apply_held::ApplyHeld;
    use crate::rsm::facade::RsmError;
    use crate::rsm::store::TypedReads;
    let _one = ONE_AT_A_TIME.lock().await;
    let (nodes, dirs, _) = open_cluster_in(false, &APART).await;
    let r = &nodes[0].router;
    place(r, "billing", 1).await;
    configure_through(r, json!({"queue": "invoices", "namespace": "billing"})).await;
    let items = json!([item("orders", 1, "t1"), item("invoices", 2, "t2")]);
    for one in items.as_array().expect("items") {
        let out = push(r, json!([one])).await;
        assert_eq!(out[0]["status"], "queued", "{out:?}");
    }
    let leader = leading(&nodes, 0).await;
    let follower = 1 - leader;
    let home = |n: usize| nodes[n].local[0].clone().expect("a member of the home");
    let lists = |n: usize| {
        let row =
            home(n).with_store_for_test(|r| r.kv(TENANT, namespaces::CATALOG_KV_NS, "q/invoices"));
        row.is_some()
    };
    let end = Instant::now() + Duration::from_secs(20);
    while !(lists(leader) && lists(follower)) {
        assert!(Instant::now() < end, "a member of the home is behind");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let ask = |n: usize| {
        let body = json!({"from": "earliest"}).to_string().into_bytes();
        let ask = ApiReq {
            method: "POST".into(),
            path: "/api/v1/feed".into(),
            query: None,
            body,
        };
        api_until_answered(&nodes[n].router, ctx(), ask)
    };
    for n in 0..nodes.len() {
        match ask(n).await {
            Err(RsmError::Rejected { code, message }) => {
                assert_eq!(code, namespaces::CROSS_NAMESPACE, "node {n}: {message}");
                assert!(message.contains("queue invoices"), "node {n}: {message}");
            }
            other => panic!("node {n}, the home's leader is {leader}: {other:?}"),
        }
    }

    let held = ApplyHeld::new(&home(follower));
    let queue = "/api/v1/resources/queues/invoices";
    let gone = api(&nodes[leader].router, "DELETE", queue, None).await;
    assert_eq!(gone.status, 200, "{}", gone.body);
    let (behind, answer) = {
        let mut asked = Box::pin(ask(follower));
        let early = tokio::time::timeout(Duration::from_millis(500), &mut asked).await;
        let behind = lists(follower);
        drop(held);
        match early {
            Ok(answer) => (behind, answer),
            Err(_) => (behind, asked.await),
        }
    };
    assert!(behind, "it did not know of the delete");
    let page = answer.expect("nothing is elsewhere any more");
    assert_eq!(page.status, 200, "{}", page.body);
    let seen = parse(&page.body);
    let seen = seen["entries"].as_array().expect("entries");
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0]["queue"], "orders", "{seen:?}");
    close(nodes).await;
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
