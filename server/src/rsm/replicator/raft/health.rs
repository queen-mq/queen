//! The members' storage health, as the leader asks it (2.12).
//!
//! The leader cannot see a follower's disk or memory, and a commit needs a
//! quorum of them to WRITE: with two of three followers' disks critically
//! full, every push the leader took was written there next, until their
//! writes failed and they stopped. Each second the leader asks every other
//! voter `POST /raft/v1/state`, the route a joining node already asks
//! (`NodeState`), whose answer now carries the node's own report
//! (`storage`: disk critically full, memory at the hard level). The write
//! gate ([`crate::rsm::facade::gate`]) refuses new data at once while fewer
//! than a quorum (the leader included) can take it.
//!
//! Across releases: a 2.11 node answers without `storage` (read as healthy),
//! and a 2.11 leader never asks; the field is optional JSON a 2.11 node
//! ignores when it reads a 2.12 node's state (adding a learner). Nothing in
//! the raft log, the appends or any stored row changes.

use std::time::Duration;

use super::{network, NodeState, RaftReplicator};
use crate::rsm::facade::gate::StorageReport;
use crate::rsm::store::Store;

impl<S: Store + 'static> RaftReplicator<S> {
    /// While this node leads: the voters' count (itself included) and the
    /// report of every OTHER voter (`None`: no answer within `ttl`, or a node
    /// that does not report, which counts as healthy). `None` when this node
    /// does not lead, or is no cluster node.
    pub(crate) async fn member_storage(
        &self,
        ttl: Duration,
    ) -> Option<(usize, Vec<Option<StorageReport>>)> {
        let view = self.cluster_view();
        if view.leader != Some(view.node_id) {
            return None;
        }
        let (client, token) = self.rpc.clone()?;
        let voters: Vec<_> = view.members.iter().filter(|m| m.voter).collect();
        let asks = voters
            .iter()
            .filter(|m| m.node_id != view.node_id && !m.raft_addr.trim().is_empty())
            .map(|m| {
                let addr = m.raft_addr.trim().to_string();
                let group = self.shared.group;
                let (client, token) = (client.clone(), token.clone());
                async move {
                    let url =
                        super::shared_port::url(&addr, group, "/raft/v1/state", token.as_deref())
                            .await;
                    let b = network::post(
                        &client,
                        &url,
                        token.as_deref(),
                        "application/json",
                        axum::body::Body::empty(),
                        ttl,
                    )
                    .await
                    .ok()?;
                    serde_json::from_slice::<NodeState>(&b).ok()?.storage
                }
            });
        let reports = futures_util::future::join_all(asks).await;
        Some((voters.len(), reports))
    }
}
