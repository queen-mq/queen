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
use crate::rsm::facade::groups::{group_place, placement_with, GroupRouter};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiReq, Deadline, KvReq, PopReq, PushReq, RenewReq, ReqCtx, Rsm, RsmBuildCtx,
};
use crate::rsm::link::driver::LinkSetup;
use crate::rsm::replicator::raft::cluster::group_raft_addr;
use crate::rsm::replicator::raft::{ClusterConfig, RaftOpts};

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

/// `n` runs of `groups` consecutive free ports (group `g` of a node listens
/// on its port + `g`), in a range of their own.
fn free_port_runs(n: usize, groups: usize) -> Vec<u16> {
    const FIRST: u64 = 29_000;
    const SPAN: u64 = 3_000;
    const STEP: u64 = 8;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let mut ports = Vec::new();
    while ports.len() < n {
        let slot = NEXT.fetch_add(1, Ordering::Relaxed);
        let offset = (std::process::id() as u64 * 7919 + slot * STEP) % SPAN;
        let port = (FIRST + offset / STEP * STEP) as u16;
        let free = (0..groups as u16)
            .all(|g| std::net::TcpListener::bind(("127.0.0.1", port + g)).is_ok());
        if free {
            ports.push(port);
        }
    }
    ports
}

fn cluster_config(ports: &[u16], id: u64) -> ClusterConfig {
    let peers = ports
        .iter()
        .enumerate()
        .map(|(i, p)| format!("{}=127.0.0.1:{p}/127.0.0.1:1", i + 1))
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
    let mut base = cluster_config(ports, id);
    base.group_ports = own_ports;
    let pins = Arc::new(HashMap::new());
    let mut groups: Vec<Arc<dyn Rsm>> = Vec::new();
    let mut local = Vec::new();
    let mut flags = Vec::new();
    for (g, members) in MEMBERS.iter().enumerate() {
        if members.contains(&id) {
            let cluster = base.for_group_members(g, members).expect("group config");
            let f = RaftFacade::open_link_group_for_test(
                &build_ctx(dir),
                BatcherConfig {
                    maintenance_every_ms: 0,
                    ..BatcherConfig::from_env()
                },
                (cluster, test_opts()),
                LinkSetup::default(),
                placement_with(g, 1, 1, &pins),
                group_place(g, 1, &pins),
            )
            .unwrap_or_else(|e| panic!("open node {id}, group {g}: {e}"));
            let f = Arc::new(f);
            f.serve_group_calls(tokio::runtime::Handle::current());
            groups.push(f.clone());
            local.push(Some(f));
            flags.push(true);
        } else {
            let addrs: Vec<String> = members
                .iter()
                .map(|m| {
                    group_raft_addr(&format!("127.0.0.1:{}", ports[*m as usize - 1]), g)
                        .expect("addr")
                })
                .collect();
            groups.push(Arc::new(RemoteGroup::new(g, addrs, Some(TOKEN.into()))));
            local.push(None);
            flags.push(false);
        }
    }
    Node {
        router: GroupRouter::with_remote(groups, flags, 1, HashMap::new()),
        local,
    }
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

async fn push(r: &dyn Rsm, items: Value) -> Vec<Value> {
    let out = r
        .push(
            ctx(),
            PushReq {
                raw: json!({ "items": items }).to_string().into_bytes(),
            },
        )
        .await
        .expect("push");
    parse(&out.body).as_array().expect("push answer").clone()
}

async fn pop(r: &dyn Rsm, queue: &str) -> Value {
    let out = r
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: queue.into(),
                group: None,
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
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
            json!({"groups": groups, "ownPorts": own_ports}),
            "node {}",
            i + 1
        );
        let own = std::net::TcpStream::connect(("127.0.0.1", ports[i] + 1)).is_ok();
        assert_eq!(own, own_ports && i > 0, "node {}: port + 1", i + 1);
    }
    let (n1, n4) = (&nodes[0].router, &nodes[3].router);

    // Placed from node 1, which does not run group 1.
    let out = n1
        .api(
            ctx(),
            ApiReq {
                method: "PUT".into(),
                path: "/api/v1/namespaces/billing".into(),
                query: None,
                body: json!({"group": 1}).to_string().into_bytes(),
            },
        )
        .await
        .expect("place");
    assert_eq!(out.status, 200, "{}", out.body);
    // In billing by its configure (`.namespace()`), from node 4, which does
    // not run the default group that keeps its catalog row.
    let out = n4
        .api(
            ctx(),
            ApiReq {
                method: "POST".into(),
                path: "/api/v1/configure".into(),
                query: None,
                body: json!({"queue": "billing.x", "namespace": "billing"})
                    .to_string()
                    .into_bytes(),
            },
        )
        .await
        .expect("configure");
    assert!(out.status < 300, "{}", out.body);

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
    let renewed = n1
        .renew(
            ctx(),
            RenewReq {
                lease_id: lease.clone(),
                seconds: 30,
            },
        )
        .await
        .expect("renew through a node that does not run the group");
    assert_eq!(parse(&renewed.body)["success"], true, "{}", renewed.body);
    let acked = n1
        .ack(
            ctx(),
            AckReq {
                queue: None,
                group: String::new(),
                raw: json!({"consumerGroup": "__QUEUE_MODE__", "acknowledgments": [{
                    "transactionId": "b1", "partitionId": got["partitionId"],
                    "leaseId": lease, "status": "completed"}]})
                .to_string()
                .into_bytes(),
            },
        )
        .await
        .expect("ack");
    assert_eq!(parse(&acked.body)[0]["success"], true, "{}", acked.body);

    // The default group's queue, popped through node 4, which does not run it.
    let orders = pop(n4, "orders").await;
    assert_eq!(orders["messages"][0]["data"]["n"], 2, "{orders}");

    // KV of the default namespace written through node 4, read through node 1.
    n4.kv(
        ctx(),
        KvReq {
            ops: vec![json!({"op":"put","ns":"orders","key":"k","value":7,"ttlSeconds":600})],
        },
    )
    .await
    .expect("put through node 4");
    let read = n1
        .kv(
            ctx(),
            KvReq {
                ops: vec![json!({"op":"get","ns":"orders","key":"k"})],
            },
        )
        .await
        .expect("get through node 1");
    assert_eq!(read.results[0]["value"], 7, "{:?}", read.results);
    // The HTTP layer reads raw values; through a group the node does not run
    // they come back plain (a raw value is spliced by the process that read
    // it, with its own token).
    let raw = n4
        .kv_raw(
            ctx(),
            KvReq {
                ops: vec![json!({"op":"get","ns":"orders","key":"k"})],
            },
        )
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
