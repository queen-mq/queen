//! The status of connectors that other sub-clusters run, while one of those gives
//! no answer: only its own connectors are without one.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use super::parts::Part;
use crate::rsm::facade::groups::GroupRouter;
use crate::rsm::facade::{ConnectorAt, ConnectorHome, Deadline, ReqCtx, Rsm, RsmError};

/// A sub-cluster that says `phase` of every connector.
fn says(phase: &'static str) -> Part {
    Part::answers(200, json!({}))
        .with_connectors(move |_, names| Some(Ok(vec![Some(json!({"phase": phase})); names.len()])))
}

/// The router of a node of sub-cluster 0. `billing` is in sub-cluster 1, which
/// is `first`, and `sales` in sub-cluster 2, which is `second`.
fn router(first: Part, second: Part) -> GroupRouter {
    let own = Part::answers(200, json!({})).with_catalog(json!([
        {"key": "ns/billing", "value": {"group": 1}},
        {"key": "ns/sales", "value": {"group": 2}},
    ]));
    let parts = [own, first, second];
    let groups = parts.into_iter().map(|p| Arc::new(p) as Arc<dyn Rsm>);
    let local = vec![true, false, false];
    GroupRouter::with_remote(groups.collect(), local, 1, HashMap::new())
}

/// The phases of four connectors, one of this node's sub-cluster (`here`).
async fn phases(r: &GroupRouter) -> Vec<Value> {
    let ns = |ns: &str, name: &str| (ConnectorHome::Namespace(ns.into()), name.into());
    let asks = vec![
        ns("sales", "s-1"),
        ns("billing", "b-1"),
        ns("", "own"),
        ns("sales", "s-2"),
    ];
    let ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(1)));
    let at = tokio::time::timeout(Duration::from_secs(60), r.connectors_at(ctx, asks))
        .await
        .expect("it ends at its time");
    at.into_iter()
        .map(|at| match at {
            ConnectorAt::Here => json!("here"),
            ConnectorAt::There(said) => said.expect("a status")["phase"].clone(),
            ConnectorAt::NoAnswer => json!("no answer"),
        })
        .collect()
}

#[tokio::test]
async fn each_connector_has_the_status_of_its_own_sub_cluster() {
    let r = router(says("streaming"), says("standby"));
    let want = ["standby", "streaming", "here", "standby"];
    assert_eq!(phases(&r).await, want);
}

#[tokio::test]
async fn a_sub_cluster_without_an_answer_hides_no_others() {
    let silent = || says("").with_connectors(|_, _| None);
    let down = || says("").with_connectors(|_, _| Some(Err(RsmError::NoLeader)));
    for (way, first) in [("hangs", silent()), ("down", down())] {
        let r = router(first, says("standby"));
        let want = ["standby", "no answer", "here", "standby"];
        assert_eq!(phases(&r).await, want, "{way}");
    }
}
