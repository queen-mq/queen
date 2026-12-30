//! A placement that the tenant's home refuses.
//!
//! The group that the call names accepts the namespace first, and then the home
//! names the group (`GroupRouter::place_by_home`). When the home refuses, the
//! group takes its acceptance back, and nothing else.
//!
//! One node runs three groups. The home is in group 0.

use std::sync::atomic::AtomicBool;

use super::given_names::router_by;
use super::restored_queues::{configure, declare, delete, done, has_queue, place};
use super::*;
use crate::namespaces::feed_floor;
use crate::rsm::planner::catalog::{CatalogOp, NAMESPACE_HAS_DATA};

const STEP: &str = "0193b1c2-0000-7000-8000-00000000f0ab";

/// Group `g` is told to take back its acceptance of namespace `ns`: the code of
/// its refusal, or nothing.
async fn unplace(g: &dyn Rsm, ns: &str) -> String {
    let op = CatalogOp::Unplace {
        namespace: ns.to_string(),
    };
    match until_answered(ctx(), |cx| g.catalog_change(cx, op.clone())).await {
        Ok(()) => String::new(),
        Err(RsmError::Rejected { code, .. }) => code,
        Err(e) => panic!("{ns}: {e}"),
    }
}

/// The call that places namespace `ns` in group 1, through `r`: its status, and
/// the code of a refusal.
async fn placed(r: &dyn Rsm, ns: &str) -> (u16, Value) {
    let req = ApiReq {
        method: "PUT".into(),
        path: format!("/api/v1/namespaces/{ns}"),
        query: None,
        body: json!({"group": 1}).to_string().into_bytes(),
    };
    let out = r.api(short_ctx(45_000), req).await.expect("an answer");
    (out.status, parse(&out.body)["code"].clone())
}

/// A group keeps its acceptance of a namespace that has something there: a
/// queue, an ephemeral queue, a KV row, an alias or an open step. The rows of
/// a move are no acceptances, nor is what the tenant's home says of its
/// namespaces: they stay too. Only an acceptance with nothing behind it goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_an_acceptance_with_nothing_behind_it_is_taken_back() {
    let dir = scratch("unplaced-in-use");
    let gs = open_groups(&dir, 0).await;
    let r = router_of(&gs);
    let used = ["billing", "queued", "declared", "rates", "named"];
    for ns in used.iter().chain(&["left", "bare"]) {
        place(&r, ns, 1).await;
    }
    place(&r, "own", 0).await;
    configure(&r, "jobs", "queued").await;
    declare(&r, "inbox", "declared").await;
    let put = json!({"op": "put", "ns": "rates", "key": "eur", "value": 1, "forever": true});
    kv(&r, json!([put])).await.expect("a row");
    let locks = json!({"locks": ["nightly"]});
    done(&r, "PUT", "/api/v1/namespaces/named/aliases", locks).await;
    moves_of(&gs, "m-left", "left", 1, 2).await;
    let part = billing_part("k");
    let vote = prepare_part(&*gs[1], ctx(), STEP, &part).await;
    assert_eq!(vote.expect("a vote")["vote"], "yes");

    let not_its_own = [(1, "left"), (2, "left"), (0, "own"), (0, "bare")];
    for (g, ns) in used.map(|ns| (1, ns)).into_iter().chain(not_its_own) {
        let row = owner_row(&*gs[g], ns).await;
        assert!(row.is_some(), "{ns} in group {g}");
        let refused = match used.contains(&ns) {
            true => NAMESPACE_HAS_DATA,
            false => "",
        };
        assert_eq!(unplace(&*gs[g], ns).await, refused, "{ns} in group {g}");
        assert_eq!(owner_row(&*gs[g], ns).await, row, "{ns} in group {g}");
    }
    assert_eq!(unplace(&*gs[1], "bare").await, "");
    assert_eq!(owner_row(&*gs[1], "bare").await, None);
    finish_part(&*gs[1], STEP, false, &part).await;
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Until 2026-12-30 the row of an acceptance gave the namespace's feed no
/// numbers. The placement sent again finds a row of that form or of the new one
/// and leaves it as it is, and a placement that the home refused takes either
/// back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acceptance_is_known_in_both_forms() {
    let dir = scratch("unplaced-forms");
    let gs = open_groups(&dir, 0).await;
    let r = router_of(&gs);
    for ns in ["new", "old"] {
        place(&r, ns, 1).await;
    }
    let plain = json!({"group": 1});
    set_owner_row(&gs[1], "old", |_| Some(plain.clone())).await;
    for (ns, start) in [("new", Some(feed_floor(1))), ("old", None)] {
        let row = owner_row(&*gs[1], ns).await;
        let said = row.as_ref().and_then(|o| o.feed.as_ref()).map(|f| f.start);
        assert_eq!(said, start, "{ns}");
        let again = CatalogOp::Place {
            namespace: ns.to_string(),
            group: 1,
        };
        until_answered(ctx(), |cx| gs[1].catalog_change(cx, again.clone()))
            .await
            .unwrap_or_else(|e| panic!("{ns}, sent again: {e}"));
        assert_eq!(owner_row(&*gs[1], ns).await, row, "{ns}, sent again");
        assert_eq!(unplace(&*gs[1], ns).await, "", "{ns}");
        assert_eq!(owner_row(&*gs[1], ns).await, None, "{ns}, taken back");
    }
    drop(r);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two nodes place a namespace in group 1 at the same moment. It has a queue at
/// home, so the first one is refused. The queue is deleted then, and the second
/// one is not refused. The first one takes the acceptance back, which the
/// second one counts on: after the home has named group 1, or before. Either
/// way the namespace lives in group 1 in the end, and gets its queue there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_placement_takes_nothing_from_another_one() {
    let dir = scratch("unplaced-beside");
    let gs = open_groups(&dir, 0).await;
    let other = Arc::new(router_of(&gs));
    let has_data = (409, json!(NAMESPACE_HAS_DATA));
    for (ns, refused_ends_last) in [("billing", true), ("shop", false)] {
        let queue = format!("{ns}.orders");
        configure(&*other, &queue, ns).await;
        // The home hears the call of `r`, and the other call runs whole after
        // that, or before.
        let r = {
            let (other, there) = (other.clone(), gs[1].clone());
            let (queue, has_data) = (queue.clone(), has_data.clone());
            let to_come = Arc::new(AtomicBool::new(true));
            router_by(&gs, move |home, cx, op| {
                let (other, there) = (other.clone(), there.clone());
                let (queue, has_data) = (queue.clone(), has_data.clone());
                let to_come = to_come.clone();
                Box::pin(async move {
                    if !to_come.swap(false, Ordering::Relaxed) {
                        return home.catalog_change(cx, op).await;
                    }
                    if refused_ends_last {
                        let refused = home.catalog_change(cx, op).await;
                        delete(&*other, &queue).await;
                        place(&*other, ns, 1).await;
                        return refused;
                    }
                    assert_eq!(placed(&*other, ns).await, has_data);
                    assert_eq!(owner_row(&*there, ns).await, None, "it leaves nothing");
                    delete(&*other, &queue).await;
                    home.catalog_change(cx, op).await
                })
            })
        };
        let said = match refused_ends_last {
            true => has_data.clone(),
            false => (200, Value::Null),
        };
        assert_eq!(placed(&r, ns).await, said, "{ns}");
        for (g, group) in gs.iter().take(2).enumerate() {
            let row = owner_row(&**group, ns).await;
            assert_eq!(row.map(|o| o.group), Some(1), "{ns}, as group {g} has it");
        }
        configure(&router_of(&gs), &queue, ns).await;
        assert!(has_queue(&gs[1], &queue), "{ns}");
    }
    drop(other);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
