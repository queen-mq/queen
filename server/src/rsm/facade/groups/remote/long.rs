//! A sub-cluster's part of a dashboard read can be megabytes long: the member
//! that sends it and the node that asks for it pay for it, each from its own
//! answers budget.

use super::silent::Member;
use super::*;
use crate::rsm::facade::pop_stream::Budget;
use crate::rsm::tests::parts::Part;

const STATUS: &str = "/api/v1/status";
const MB: u64 = 1 << 20;

fn ctx(budget: &ByteBudget) -> ReqCtx {
    ReqCtx {
        answers: Some(Budget(budget.clone())),
        ..ReqCtx::new("acme", Deadline::after(Duration::from_secs(30)))
    }
}

/// Two members that answer every call with `body`.
async fn two(body: &str) -> (Member, Member, RemoteGroup) {
    let answer = || Answer::Api {
        status: 200,
        body: body.into(),
        lives: None,
        permit: None,
    };
    let first = Member::start(answer(), false).await;
    let second = Member::start(answer(), false).await;
    let group = RemoteGroup::new(0, vec![first.addr.clone(), second.addr.clone()], None);
    (first, second, group)
}

async fn get(group: &RemoteGroup, budget: &ByteBudget, path: &str) -> Result<ApiOut, RsmError> {
    let req = ApiReq {
        method: "GET".into(),
        path: path.into(),
        query: None,
        body: Vec::new(),
    };
    group.api(ctx(budget), req).await
}

/// The node that asks has room for the text twice before it reads any of it, or
/// does not read it. Until 2026-12-30 it read whatever came, and paid for none.
#[tokio::test]
async fn a_long_answer_is_paid_for_before_it_is_read() {
    let body = "x".repeat(MB as usize);
    let (first, second, group) = two(&body).await;
    let budget = ByteBudget::new("t", 8 * MB);
    let held = || budget.stats().held_bytes;
    let out = get(&group, &budget, STATUS).await.expect("an answer");
    assert!(out.body == body, "{} bytes", out.body.len());
    assert!((2 * MB..2 * MB + 4_096).contains(&held()), "{}", held());
    drop(out);
    assert_eq!(held(), 0);

    // The others hold too much. The member did its part, and the next one's
    // answer would be as long.
    let others = budget.try_acquire(5 << 20).expect("room");
    let out = get(&group, &budget, STATUS).await;
    assert!(matches!(out, Err(RsmError::Overloaded { .. })), "{out:?}");
    assert_eq!(held(), others.bytes());
    assert_eq!((first.calls(), second.calls()), (2, 0));
    assert!(!group.asking.is_silent(0), "it has answered");

    // What is no dashboard read is read as it comes, and a short answer too.
    let queues = "/api/v1/resources/queues";
    let out = get(&group, &budget, queues).await.expect("an answer");
    assert!(out.permit.is_none());
    let (_, _, brief) = two("{}").await;
    let rest = budget.try_acquire(3 << 20).expect("the rest");
    let out = get(&brief, &budget, STATUS).await.expect("an answer");
    assert_eq!((out.body.as_str(), out.permit.is_none()), ("{}", true));
    drop((others, rest));
    // A member that does not say how long its answer is may send so much.
    let (room, most) = part_room(&budget, None).expect("room");
    assert_eq!((room.map(|p| p.bytes()), most), (Some(2 * MB), MB as usize));

    // More than one read may hold on this node at any time.
    let small = ByteBudget::new("t", 3 * MB);
    match get(&group, &small, STATUS).await {
        Err(RsmError::Rejected { code, .. }) => assert_eq!(code, "read_too_large"),
        other => panic!("{:?}", other.map(|out| out.body.len())),
    }
    assert_eq!(small.stats().held_bytes, 0);
    assert_eq!((first.calls(), second.calls()), (4, 0));
}

/// What paid for a member's answer pays for its frame until that is sent, and
/// the frame is the same as without it.
#[tokio::test]
async fn a_frame_is_paid_for_until_it_is_sent() {
    let budget = ByteBudget::new("t", 8 * MB);
    let body = "x".repeat(MB as usize);
    let member = |pays: bool| {
        let (budget, body) = (budget.clone(), body.clone());
        Part::new(move |_, _| {
            let mut out = ApiOut::json(200, body.clone());
            if pays {
                let room = budget.try_acquire(2 * body.len()).expect("room");
                out.permit = Some(Arc::new(room));
            }
            Some(Ok(out))
        })
    };
    let call = Call::Api {
        method: "GET".into(),
        path: STATUS.into(),
        query: None,
        body: Vec::new(),
    };
    let frame = frame_of(&ctx(&budget), call).expect("a frame");
    let unpaid = serve(&member(false), &frame).await.expect("an answer");
    assert_eq!(budget.stats().held_bytes, 0);
    let paid = serve(&member(true), &frame).await.expect("an answer");
    assert!(paid == unpaid);
    let held = budget.stats().held_bytes;
    assert!(held >= paid.len() as u64, "{held}");
    drop(paid);
    assert_eq!(budget.stats().held_bytes, 0);
}
