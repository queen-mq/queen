//! A call to a cluster, sent again while the cluster cannot take it.
//!
//! On a loaded machine a group of several nodes has no leader for a while, or
//! its leader has no answer of its quorum for longer than its lease. It then
//! answers `Retry`, `NoLeader` or `Timeout`, and it is right: a client sends
//! the call again. Until 2026-12-23 many tests sent each call once, and failed
//! now and then with nothing wrong in the broker. A test sends its calls
//! through [`until_answered`], [`api_until_answered`] or
//! [`step_until_answered`], unless that answer is what the test is about. A
//! group of one node cannot lose its lease: a test of such groups needs none
//! of this.

use std::future::Future;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::rsm::facade::{
    ApiOut, ApiReq, Deadline, KvFailure, ReqCtx, Rsm, RsmError, TxnOut, TxnReq,
};

/// For how long a call is sent again. Less than the 60 s for which a leader
/// knows a request again by its id (`QUEEN_RAFT_REQUEST_ID_WINDOW_S`).
const PATIENCE: Duration = Duration::from_secs(45);

/// Between two tries.
const PAUSE: Duration = Duration::from_millis(50);

/// The error of a call, which can say that the cluster does not take it now.
pub(super) trait NotNow {
    fn not_now(&self) -> bool;
}

impl NotNow for RsmError {
    fn not_now(&self) -> bool {
        matches!(
            self,
            RsmError::Retry { .. } | RsmError::NoLeader | RsmError::Timeout
        )
    }
}

impl NotNow for KvFailure {
    fn not_now(&self) -> bool {
        matches!(self, KvFailure::Rsm(e) if e.not_now())
    }
}

/// Send `call` until the cluster answers it. `Retry`, `NoLeader` and `Timeout`
/// are sent again for [`PATIENCE`]; any other error comes back at once.
///
/// Each try has as much time as `cx` gives, and is the same request, by its
/// id: a write that was carried out and whose answer was lost is answered from
/// the leader's record, not carried out twice. A call that has to be a new
/// request each time does not use the context it is handed and makes its own:
/// a KV call that writes and also reads or sets a ttl, whose answer is not in
/// that record.
pub(super) async fn until_answered<T, E, Fut>(
    cx: ReqCtx,
    call: impl FnMut(ReqCtx) -> Fut,
) -> Result<T, E>
where
    E: NotNow,
    Fut: Future<Output = Result<T, E>>,
{
    let busy = |out: &Result<T, E>| matches!(out, Err(e) if e.not_now());
    again(PATIENCE, cx, call, busy).await
}

/// A call of the HTTP API through `r`, as an HTTP client sends it again: a new
/// request each time, and after a 503 too. A route that needs several groups
/// answers one when a group of them cannot take its part.
pub(super) async fn api_until_answered(
    r: &dyn Rsm,
    cx: ReqCtx,
    req: ApiReq,
) -> Result<ApiOut, RsmError> {
    let call = |cx: ReqCtx| r.api(ReqCtx::new(cx.tenant, cx.deadline), req.clone());
    again(PATIENCE, cx, call, api_busy).await
}

fn api_busy(out: &Result<ApiOut, RsmError>) -> bool {
    match out {
        Ok(out) => out.status == 503,
        Err(e) => e.not_now(),
    }
}

/// A step across namespaces through router `r`. When a group cannot take its
/// part, the router rolls the step back and gives that group's answer as the
/// reason: the step is sent again, as a client does.
pub(super) async fn step_until_answered(
    r: &dyn Rsm,
    cx: ReqCtx,
    req: TxnReq,
) -> Result<TxnOut, RsmError> {
    let call = |cx: ReqCtx| r.transaction(cx, req.clone());
    again(PATIENCE, cx, call, step_busy).await
}

fn step_busy(out: &Result<TxnOut, RsmError>) -> bool {
    match out {
        Ok(out) if out.committed => false,
        Ok(out) => {
            let body: Value = serde_json::from_str(&out.body).unwrap_or_default();
            let busy = [
                RsmError::Retry { leader_hint: None },
                RsmError::NoLeader,
                RsmError::Timeout,
            ];
            busy.iter().any(|e| body["reason"] == e.code())
        }
        Err(e) => e.not_now(),
    }
}

/// Send `call` until its answer is not `busy`, or until `patience` is over: the
/// last answer then comes back, and the test that needed another one fails.
async fn again<T, Fut>(
    patience: Duration,
    cx: ReqCtx,
    mut call: impl FnMut(ReqCtx) -> Fut,
    busy: impl Fn(&T) -> bool,
) -> T
where
    Fut: Future<Output = T>,
{
    let (began, budget) = (Instant::now(), cx.deadline.remaining());
    let mut tries = 0;
    loop {
        tries += 1;
        let this = ReqCtx {
            deadline: Deadline::after(budget),
            ..cx.clone()
        };
        let out = call(this).await;
        if !busy(&out) {
            return out;
        }
        if began.elapsed() >= patience {
            eprintln!("sent {tries} times in {:?}, never taken", began.elapsed());
            return out;
        }
        tokio::time::sleep(PAUSE).await;
    }
}

fn cx() -> ReqCtx {
    ReqCtx::new("t", Deadline::after(Duration::from_secs(5)))
}

/// A group that cannot take the call three times and then does: the call is
/// answered. Every try is the same request, with the whole time again.
#[tokio::test]
async fn a_call_is_sent_again_until_the_group_takes_it() {
    let cx = cx();
    let mut says = [
        Err(RsmError::Retry { leader_hint: None }),
        Err(RsmError::NoLeader),
        Err(RsmError::Timeout),
        Ok(7),
    ]
    .into_iter();
    let mut sent = Vec::new();
    let out = until_answered(cx.clone(), |cx| {
        sent.push((cx.request_id, cx.deadline.instant()));
        std::future::ready(says.next().expect("no try after the answer"))
    })
    .await;
    assert!(matches!(out, Ok(7)), "{out:?}");
    assert_eq!(sent.len(), 4);
    assert!(sent.iter().all(|(id, _)| *id == cx.request_id), "{sent:?}");
    assert!(sent.windows(2).all(|w| w[0].1 < w[1].1), "{sent:?}");
}

/// Any other error is for the test to judge: it comes back at the first try.
#[tokio::test]
async fn any_other_error_comes_back_at_once() {
    for e in [
        RsmError::InDoubt,
        RsmError::Standby,
        RsmError::StorageFull,
        RsmError::Overloaded { retry_after_s: 1 },
        RsmError::Rejected {
            code: "bad_request".into(),
            message: "no".into(),
        },
        RsmError::Internal("broken".into()),
    ] {
        let mut tries = 0;
        let out: Result<(), RsmError> = until_answered(cx(), |_| {
            tries += 1;
            std::future::ready(Err(e.clone()))
        })
        .await;
        assert_eq!(out.expect_err("an error").code(), e.code());
        assert_eq!(tries, 1, "{e:?}");
    }
}

/// A group that never takes the call: once the time is up, what it answered
/// last comes back, and the test that sent the call fails.
#[tokio::test]
async fn a_call_no_group_takes_ends_with_the_last_answer() {
    let mut tries = 0;
    let call = |_| {
        tries += 1;
        std::future::ready(Err::<(), _>(KvFailure::Rsm(RsmError::NoLeader)))
    };
    let busy = |out: &Result<(), KvFailure>| matches!(out, Err(e) if e.not_now());
    let out = again(Duration::ZERO, cx(), call, busy).await;
    assert!(
        matches!(out, Err(KvFailure::Rsm(RsmError::NoLeader))),
        "{out:?}"
    );
    assert_eq!(tries, 1);
}

/// The two answers that are no error and still say "not now": a 503, and a
/// step rolled back because a group could not take its part. Any other status
/// or reason is the answer.
#[test]
fn a_503_and_a_step_rolled_back_for_a_busy_group_are_sent_again() {
    assert!(api_busy(&Ok(ApiOut::json(503, "{}"))));
    for status in [200, 202, 400, 404, 409, 500] {
        assert!(!api_busy(&Ok(ApiOut::json(status, "{}"))), "{status}");
    }
    let step = |committed: bool, reason: &str| {
        Ok(TxnOut {
            status: 200,
            body: serde_json::json!({"success": committed, "reason": reason}).to_string(),
            committed,
        })
    };
    for reason in ["retry", "no_leader", "timeout"] {
        assert!(step_busy(&step(false, reason)), "{reason}");
        assert!(!step_busy(&step(true, reason)), "{reason}");
    }
    for reason in ["kv_precondition_failed", "reserved", "cross_vote_no"] {
        assert!(!step_busy(&step(false, reason)), "{reason}");
    }
}
