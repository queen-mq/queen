//! Calls to a group one of whose members takes the connection and never
//! answers: its process is stopped, or its machine hangs.
//!
//! The members are small HTTP servers here, and every call has a short deadline.
//! A call that waited for the member that hangs ends in `Timeout`, one that went
//! to another member is answered. The tests look at that, and at how many calls
//! each member got. They measure no time.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};

use serde_json::json;

use super::super::cluster::ClusterView;
use super::super::GroupRouter;
use super::*;
use crate::namespaces::WrongGroup;
use crate::rsm::catalog::{
    self as cat, CatalogRow, CatalogWrite, ClusterOut, ClusterReq, NodeRow, ReportOut,
    SubClusterRow, SubState,
};
use crate::rsm::tests::ports::free_port_runs;

/// A member of a group. It gives every call the same answer, or none while it
/// hangs.
pub(super) struct Member {
    pub(super) addr: String,
    hangs: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
}

impl Member {
    pub(super) async fn start(answer: Answer, hangs: bool) -> Member {
        Member::at("127.0.0.1:0", answer, hangs).await
    }

    async fn at(addr: &str, answer: Answer, hangs: bool) -> Member {
        let listener = tokio::net::TcpListener::bind(addr).await.expect("a port");
        let member = Member {
            addr: listener.local_addr().expect("an address").to_string(),
            hangs: Arc::new(AtomicBool::new(hangs)),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let answer = bytes::Bytes::from(encode(&answer).expect("an answer"));
        let (hung, asked) = (member.hangs.clone(), member.calls.clone());
        let app = axum::Router::new().fallback(move |_call: bytes::Bytes| {
            let (answer, hung, asked) = (answer.clone(), hung.clone(), asked.clone());
            async move {
                asked.fetch_add(1, Relaxed);
                if hung.load(Relaxed) {
                    std::future::pending::<()>().await;
                }
                answer
            }
        });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        member
    }

    pub(super) fn calls(&self) -> usize {
        self.calls.load(Relaxed)
    }
}

fn body() -> Answer {
    Answer::Body("[]".into())
}

/// A group of two members, asked in this order: one that hangs, one that
/// answers.
async fn one_hangs() -> (Member, Member, RemoteGroup) {
    let hung = Member::start(body(), true).await;
    let well = Member::start(body(), false).await;
    let group = RemoteGroup::new(0, vec![hung.addr.clone(), well.addr.clone()], None);
    (hung, well, group)
}

fn ctx() -> ReqCtx {
    ReqCtx::new("acme", Deadline::after(Duration::from_secs(1)))
}

async fn push(group: &dyn Rsm) -> Result<String, RsmError> {
    let raw = b"{\"items\":[]}".to_vec();
    let out = group.push(ctx(), PushReq { raw }).await?;
    Ok(out.body)
}

async fn ack(group: &dyn Rsm) -> Result<String, RsmError> {
    let req = AckReq {
        queue: Some("orders".into()),
        group: "g".into(),
        raw: b"{\"acknowledgments\":[]}".to_vec(),
    };
    Ok(group.ack(ctx(), req).await?.body)
}

/// Give `call` up once `hung`, which it went to, has it.
async fn give_up<T: std::fmt::Debug>(call: impl Future<Output = T>, hung: &Member) {
    let got_it = async {
        while hung.calls() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        out = call => panic!("the member hangs, and the call ended: {out:?}"),
        () = got_it => {}
    }
}

/// The first call may wait for the member that hangs. The calls after it are
/// answered by the other one. Until 2026-12-23 each of them began with the member
/// that hung, and ended in `Timeout` like the first, for as long as it hung.
#[tokio::test]
async fn a_member_that_hangs_costs_one_call_and_no_more() {
    let (hung, well, group) = one_hangs().await;
    let first = push(&group).await;
    assert!(matches!(first, Err(RsmError::Timeout)), "{first:?}");
    for _ in 0..3 {
        let next = push(&group).await;
        assert_eq!(next.expect("the other member answers"), "[]");
    }
    assert_eq!((hung.calls(), well.calls()), (1, 3));
}

/// The same when the caller gave the first call up, as a client does that ends
/// its wait. Until 2026-12-23 such a call left no trace, and the next one ended
/// in `Timeout`.
#[tokio::test]
async fn a_call_that_was_given_up_is_one_without_an_answer() {
    let (hung, well, group) = one_hangs().await;
    give_up(push(&group), &hung).await;
    let next = push(&group).await;
    assert_eq!(next.expect("the other member answers"), "[]");
    assert_eq!((hung.calls(), well.calls()), (1, 1));
}

/// When it is known who leads the group, also the first call goes there, and
/// none to the member that hangs. Until 2026-12-23 the first call began with the
/// first member of the list, and ended in `Timeout`.
#[tokio::test]
async fn the_leader_is_asked_first() {
    let (hung, well, group) = one_hangs().await;
    group.led_by(&well.addr).await;
    assert_eq!(push(&group).await.expect("the leader answers"), "[]");
    assert_eq!((hung.calls(), well.calls()), (0, 1));
}

/// The reports name a leader that has stopped until the next one has reported.
/// No call begins with it for that. Once it answers again, calls do.
#[tokio::test]
async fn a_leader_that_does_not_answer_is_not_asked_first() {
    let (hung, well, group) = one_hangs().await;
    let first = push(&group).await;
    assert!(matches!(first, Err(RsmError::Timeout)), "{first:?}");

    group.led_by(&hung.addr).await;
    let next = push(&group).await;
    assert_eq!(next.expect("the other member answers"), "[]");
    assert_eq!(well.calls(), 1);

    hung.hangs.store(false, Relaxed);
    let until = Deadline::after(Duration::from_secs(30));
    while group.asking.is_silent(0) {
        assert!(!until.expired(), "it answers, and counts as silent");
        group.led_by(&hung.addr).await;
    }
    assert_eq!(push(&group).await.expect("the leader answers"), "[]");
    assert_eq!(well.calls(), 1, "the call went to the leader");
}

/// An ack runs once, so it is sent once: without an answer it is in doubt, and
/// no other member has seen it. The next ack is another one, and is answered.
/// Until 2026-12-23 that one was in doubt too, and so was each one after it.
#[tokio::test]
async fn an_ack_without_an_answer_is_not_sent_again() {
    let (hung, well, group) = one_hangs().await;
    let first = ack(&group).await;
    assert!(matches!(first, Err(RsmError::InDoubt)), "{first:?}");
    assert_eq!((hung.calls(), well.calls()), (1, 0));
    let next = ack(&group).await;
    assert_eq!(next.expect("the other member answers"), "[]");
    assert_eq!((hung.calls(), well.calls()), (1, 1));
}

/// A member that does not lead, and cannot send a call on, says so. The next one
/// takes the call, and the calls after it begin there.
#[tokio::test]
async fn a_member_that_sends_a_call_away_is_asked_once() {
    let away = Member::start(Answer::Err(WireErr::NoLeader), false).await;
    let well = Member::start(body(), false).await;
    let group = RemoteGroup::new(0, vec![away.addr.clone(), well.addr.clone()], None);
    for _ in 0..3 {
        let out = push(&group).await;
        assert_eq!(out.expect("the other member answers"), "[]");
    }
    assert_eq!((away.calls(), well.calls()), (1, 3));
}

fn says(out: ClusterOut) -> Answer {
    Answer::Cluster(serde_json::to_string(&out).expect("json"))
}

/// Node `id` of sub-cluster `sub`, with this base address.
fn node(sub: usize, id: u64, raft: &str) -> NodeRow {
    NodeRow {
        id,
        name: format!("sc{sub}-node-{id}"),
        sub_cluster: sub,
        raft: raft.into(),
        http: raft.into(),
        kafka: None,
        zone: None,
        catalog_member: false,
    }
}

/// The router of a node of sub-cluster 0. `catalog`: the catalog's members, as
/// it reaches them. Its own group does nothing here.
fn router_of(catalog: &[&Member]) -> GroupRouter {
    let handle =
        |m: &&Member| -> Arc<dyn Rsm> { Arc::new(RemoteGroup::new(0, vec![m.addr.clone()], None)) };
    let members = catalog.iter().map(handle).collect();
    let me = node(0, 1, "127.0.0.1:1");
    let view = ClusterView::new(me, members, None, std::env::temp_dir(), None);
    let own: Arc<dyn Rsm> = Arc::new(RemoteGroup::new(0, Vec::new(), None));
    GroupRouter::with_remote(vec![own], vec![true], 1, HashMap::new()).with_cluster(view)
}

fn at(port: u16) -> String {
    format!("127.0.0.1:{port}")
}

/// The catalog's answer to a report: there is a sub-cluster 1, on two nodes with
/// these base ports, and the second one leads it.
fn a_sub_cluster(ports: &[u16]) -> Answer {
    let sub = SubClusterRow {
        id: 1,
        state: SubState::Active,
        created_us: 1,
        retired_us: None,
    };
    let row = |key: String, value, version| CatalogRow {
        key,
        value,
        version,
    };
    says(ClusterOut::Report(ReportOut {
        version: 3,
        rows: vec![
            row(cat::sub_key(1), json!(sub), 1),
            row(cat::node_key(1, 1), json!(node(1, 1, &at(ports[0]))), 2),
            row(cat::node_key(1, 2), json!(node(1, 2, &at(ports[1]))), 3),
        ],
        refused: None,
        leaders: BTreeMap::from([(1, 2)]),
    }))
}

/// A node that starts knows the sub-clusters once the first member of the
/// catalog has answered. Until 2026-12-25 it was once each member had answered,
/// or had not within 6 s.
#[tokio::test]
async fn one_answer_to_a_report_is_enough() {
    let answer = || a_sub_cluster(&free_port_runs(2, 2));
    let hung = Member::start(answer(), true).await;
    let well = Member::start(answer(), false).await;
    let router = router_of(&[&hung, &well]);
    let knows = async {
        while router.group_count() < 2 || !router.knows_all() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        n = router.report_once() => panic!("{n} answered, one hangs, and it knew nothing before"),
        () = knows => {}
    }
}

fn not_here() -> Answer {
    Answer::Api {
        status: 404,
        body: "{}".into(),
        lives: None,
        permit: None,
    }
}

/// `GET path`, asked of a router whose groups are these members.
async fn get(groups: &[&Member], path: &str) -> Result<ApiOut, RsmError> {
    let group =
        |m: &&Member| -> Arc<dyn Rsm> { Arc::new(RemoteGroup::new(0, vec![m.addr.clone()], None)) };
    let groups = groups.iter().map(group).collect();
    let router = GroupRouter::with_namespaces(groups, 1, HashMap::new());
    let req = ApiReq {
        method: "GET".into(),
        path: path.into(),
        query: None,
        body: Vec::new(),
    };
    router.api(ctx(), req).await
}

/// A group says that what is looked for is in a sub-cluster that this node does
/// not know yet, and another group has no such thing: it is not "not found".
#[tokio::test]
async fn what_is_in_a_sub_cluster_not_known_yet_is_not_missing() {
    let there = WrongGroup {
        group: 2,
        namespace: Some("billing".into()),
        queue: None,
        placed: true,
        version: Some(3),
    };
    let refused = WireErr::Rejected(crate::namespaces::WRONG_GROUP.into(), there.message());
    let left = Member::start(Answer::Err(refused), false).await;
    let never = Member::start(not_here(), false).await;
    let out = get(&[&left, &never], "/api/v1/messages/7/order-1").await;
    assert!(matches!(out, Err(RsmError::Retry { .. })), "{out:?}");
    assert_eq!((left.calls(), never.calls()), (1, 1), "each was asked");
}

/// A consumer group can be in any sub-cluster, and all are asked. While one of
/// them has no leader, it is not "not found" for the others that do not have it.
/// Until 2026-12-25 it was.
#[tokio::test]
async fn what_a_sub_cluster_that_is_down_may_have_is_not_missing() {
    let never = Member::start(not_here(), false).await;
    let down = Member::start(Answer::Err(WireErr::NoLeader), false).await;
    let group = "/api/v1/consumer-groups/audit";
    let out = get(&[&never, &down], group).await;
    assert!(matches!(out, Err(RsmError::Retry { .. })), "{out:?}");
    let out = get(&[&never, &never], group).await;
    assert_eq!(out.expect("each says so").status, 404);
}

/// A node learns from its reports who leads each sub-cluster: its first call
/// goes there. Until 2026-12-23 it went to the sub-cluster's first node,
/// whatever the reports said, and ended in `Timeout`.
#[tokio::test]
async fn a_report_brings_the_leader_that_calls_begin_with() {
    // Group 1 of a node is reached at the node's port plus one.
    let ports = free_port_runs(2, 2);
    let hung = Member::at(&at(ports[0] + 1), body(), true).await;
    let well = Member::at(&at(ports[1] + 1), body(), false).await;
    let catalog = Member::start(a_sub_cluster(&ports), false).await;
    let router = router_of(&[&catalog]);
    assert_eq!(router.report_once().await, 1);
    let out = push(&*router.group(1)).await;
    assert_eq!(out.expect("the leader answers"), "[]");
    assert_eq!((hung.calls(), well.calls()), (0, 1));
}

/// A write goes to one member of the catalog at a time, as two of them could
/// both store it. The next write leaves a member that hangs for the last. Until
/// 2026-12-23 every write waited 6 s for that member first.
#[tokio::test]
async fn a_write_to_the_catalog_waits_once_for_a_member_that_hangs() {
    let written = || says(ClusterOut::Written(Some(7)));
    let hung = Member::start(written(), true).await;
    let well = Member::start(written(), false).await;
    let router = router_of(&[&hung, &well]);
    let write = || {
        router.ask_catalog(ClusterReq::Write(CatalogWrite {
            key: cat::DEFAULT_HOME_KEY.into(),
            value: json!({"subCluster": 0}),
            if_version: None,
        }))
    };
    give_up(write(), &hung).await;
    assert_eq!(well.calls(), 0, "one member at a time");
    let next = write().await;
    let stored = matches!(next, Ok(ClusterOut::Written(Some(7))));
    assert!(stored, "the other member answers: {next:?}");
    assert_eq!((hung.calls(), well.calls()), (1, 1));
}
