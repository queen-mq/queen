//! Administrative and observability endpoints.
//!
//! These back dashboards and operator tooling rather than application traffic.
//! Most return the broker's JSON verbatim as [`serde_json::Value`]: the shapes
//! are report-shaped, they change with the dashboard, and typing them here
//! would turn every cosmetic addition into a client release. The endpoints
//! whose shape is part of the contract — DLQ, lease renewal — are typed.

use std::sync::Arc;

use queen_protocol::{
    DlqParams, DlqResponse, RenewLeaseRequest, RenewLeaseResponse, SeekRequest,
    SubscriptionRequest, TraceRequest, TraceResponse,
};

use crate::error::Result;
use crate::http::Opts;
use crate::inner::Inner;
use crate::namespace_router::{parse_route_map, RouteHint, RouteMap, ROUTES_PATH};
use crate::queue::{encode_pairs, urlencode};

/// Administrative API. Obtained from [`crate::Queen::admin`].
pub struct Admin {
    inner: Arc<Inner>,
}

impl Admin {
    pub(crate) fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }

    async fn get(&self, path: &str) -> Result<serde_json::Value> {
        let out: Option<serde_json::Value> =
            self.inner.http.get_json(path, &Opts::default()).await?;
        Ok(out.unwrap_or(serde_json::Value::Null))
    }

    async fn post<B: serde::Serialize>(&self, path: &str, body: &B) -> Result<serde_json::Value> {
        let out: Option<serde_json::Value> = self
            .inner
            .http
            .post_json(path, body, &Opts::default())
            .await?;
        Ok(out.unwrap_or(serde_json::Value::Null))
    }

    async fn put<B: serde::Serialize>(&self, path: &str, body: &B) -> Result<serde_json::Value> {
        let out: Option<serde_json::Value> = self
            .inner
            .http
            .put_json(path, body, &Opts::default())
            .await?;
        Ok(out.unwrap_or(serde_json::Value::Null))
    }

    async fn delete(&self, path: &str) -> Result<serde_json::Value> {
        let out: Option<serde_json::Value> =
            self.inner.http.delete_json(path, &Opts::default()).await?;
        Ok(out.unwrap_or(serde_json::Value::Null))
    }

    // ---------------------------------------------------------- resources

    pub async fn overview(&self) -> Result<serde_json::Value> {
        self.get("/api/v1/resources/overview").await
    }

    pub async fn namespaces(&self) -> Result<serde_json::Value> {
        self.get("/api/v1/resources/namespaces").await
    }

    // --------------------------------------------------- namespace routing

    /// Place namespace `ns` in raft group `group`
    /// (`PUT /api/v1/namespaces/<ns>` with `{"group": group}`).
    pub async fn place_namespace(&self, ns: &str, group: usize) -> Result<serde_json::Value> {
        let path = format!("{ROUTES_PATH}/{}", urlencode(ns));
        self.put(&path, &serde_json::json!({ "group": group }))
            .await
    }

    /// Read one namespace's placement (`GET /api/v1/namespaces/<ns>`).
    pub async fn get_namespace(&self, ns: &str) -> Result<serde_json::Value> {
        let path = format!("{ROUTES_PATH}/{}", urlencode(ns));
        self.get(&path).await
    }

    /// Read the broker's routing map (`GET /api/v1/namespaces`).
    ///
    /// Returns an error against an older broker without the routing endpoint.
    pub async fn routes(&self) -> Result<RouteMap> {
        let raw = self
            .inner
            .http
            .get_bytes(ROUTES_PATH, &Opts::default())
            .await?;
        parse_route_map(&raw)
    }

    /// Attach existing KV namespaces and lock names to Queen namespace `ns`
    /// (`PUT /api/v1/namespaces/<ns>/aliases`).
    pub async fn set_namespace_aliases(
        &self,
        ns: &str,
        kv: &[&str],
        locks: &[&str],
    ) -> Result<serde_json::Value> {
        let path = format!("{ROUTES_PATH}/{}/aliases", urlencode(ns));
        self.put(&path, &serde_json::json!({ "kv": kv, "locks": locks }))
            .await
    }

    pub async fn tasks(&self) -> Result<serde_json::Value> {
        self.get("/api/v1/resources/tasks").await
    }

    pub async fn list_queues(
        &self,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/resources/queues", params))
            .await
    }

    pub async fn queue(&self, name: &str) -> Result<serde_json::Value> {
        self.get(&format!("/api/v1/resources/queues/{}", urlencode(name)))
            .await
    }

    /// Per-partition backlog for one queue — the cheap sibling of
    /// [`Admin::queue`]: watermark arithmetic only, no segments, no
    /// timestamps. Shape: `{queue, group, pending, partitionsPending,
    /// conflation, effectivePending, partitions: [{partition, pending}]}`.
    /// `group: None` is queue-level pending under the same
    /// worst-cursor precedence the dashboard publishes; `Some(g)` is that
    /// group's own backlog per partition (a group with no cursor on a
    /// partition owes its whole retained range). Requires broker >= 1.0.4 —
    /// an older broker answers 404 `no_such_route`, so a caller that must run
    /// against both falls back to [`Admin::queue`] on that error.
    ///
    /// # Reading the depth of a conflating group (broker >= 1.1.0)
    ///
    /// `pending` is **log depth**: positions left to retire. For a group with
    /// [`crate::QueueBuilder::conflation`] on, that is not the amount of work
    /// left, because one pop of a partition retires its whole backlog and runs
    /// the handler once. The three fields that make the difference readable:
    ///
    /// * `partitionsPending` — partitions that owe anything at all. Useful for
    ///   every group; `queenctl` used to compute it client-side.
    /// * `conflation` — the group's stored policy, `false` for queue-level depth
    ///   and for a group that never registered.
    /// * `effectivePending` — **work depth**: handler invocations remaining.
    ///   Equal to `partitionsPending` when the group conflates and to `pending`
    ///   when it does not.
    ///
    /// So `pending: 4_000_000, effectivePending: 12` is a healthy conflating
    /// queue; the same two numbers on a non-conflating group are an incident.
    /// An older broker simply omits the three keys.
    pub async fn queue_depth(&self, name: &str, group: Option<&str>) -> Result<serde_json::Value> {
        let path = format!("/api/v1/resources/queues/{}/depth", urlencode(name));
        match group {
            Some(g) => {
                self.get(&with_query(&path, &[("group", g.to_string())]))
                    .await
            }
            None => self.get(&path).await,
        }
    }

    /// # This broker does not route it
    ///
    /// `GET /api/v1/resources/partitions`: the partitions holding the most
    /// pending (`queue` narrows to one queue, `limit` caps the rows, default
    /// 610), each with its `queue`, `partition`, `id`, `pending`,
    /// `processing` and `lagSeconds` (the age of the oldest message its
    /// slowest reader has not consumed, `null` when caught up).
    pub async fn partitions(&self, params: &[(&'static str, String)]) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/resources/partitions", params))
            .await
    }

    // NOTE: there is deliberately no `clear_queue` here. The JS SDK exposes one
    // that calls `DELETE /api/v1/queues/{name}/clear`, but this broker has no
    // such route — the call answers 404 `no_such_route`. Use
    // `QueueBuilder::delete` to drop the queue, or seek the consumer group
    // forward to skip its backlog.

    // ----------------------------------------------------------- messages

    pub async fn list_messages(
        &self,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/messages", params)).await
    }

    pub async fn message(
        &self,
        partition_id: &str,
        transaction_id: &str,
    ) -> Result<serde_json::Value> {
        self.get(&format!(
            "/api/v1/messages/{}/{}",
            urlencode(partition_id),
            urlencode(transaction_id)
        ))
        .await
    }

    pub async fn delete_message(
        &self,
        partition_id: &str,
        transaction_id: &str,
    ) -> Result<serde_json::Value> {
        self.delete(&format!(
            "/api/v1/messages/{}/{}",
            urlencode(partition_id),
            urlencode(transaction_id)
        ))
        .await
    }

    /// Replay a **dead-lettered** message: re-push the DLQ snapshot and drop
    /// the DLQ row.
    ///
    /// This is not a generic "retry a failed message" — it only applies to a
    /// message already in the dead-letter queue. Calling it on a live message
    /// errors.
    pub async fn retry_message(
        &self,
        partition_id: &str,
        transaction_id: &str,
    ) -> Result<serde_json::Value> {
        let path = format!(
            "/api/v1/messages/{}/{}/retry",
            urlencode(partition_id),
            urlencode(transaction_id)
        );
        let opts = Opts::route(RouteHint::partition_id(partition_id)).no_failover_retry();
        let out: Option<serde_json::Value> = self.inner.http.post_empty(&path, &opts).await?;
        Ok(out.unwrap_or(serde_json::Value::Null))
    }

    // NOTE: no `move_message_to_dlq` either. The JS SDK posts to
    // `/api/v1/messages/{pid}/{txn}/dlq`, which this broker does not route.
    // Dead-letter a message by acking it with `AckStatus::Dlq`, which does.

    /// Read the dead-letter queue.
    ///
    /// Only these four filters exist — the broker ignores any other query key,
    /// so there is deliberately no `partition`/`from`/`to` here even though the
    /// JS SDK sends them.
    pub async fn dlq(&self, params: DlqParams) -> Result<DlqResponse> {
        let path = format!("/api/v1/dlq?{}", encode_pairs(&params.to_pairs()));
        let opts = Opts::default().with_route(params.queue.as_deref().map(RouteHint::queue));
        let out: Option<DlqResponse> = self.inner.http.get_json(&path, &opts).await?;
        Ok(out.unwrap_or_default())
    }

    // ------------------------------------------------------------- traces

    pub async fn record_trace(&self, trace: &TraceRequest) -> Result<TraceResponse> {
        let out: Option<TraceResponse> = self
            .inner
            .http
            .post_json("/api/v1/traces", trace, &Opts::default())
            .await?;
        Ok(out.unwrap_or_default())
    }

    pub async fn trace_names(
        &self,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/traces/names", params)).await
    }

    pub async fn traces_by_name(
        &self,
        name: &str,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query(
            &format!("/api/v1/traces/by-name/{}", urlencode(name)),
            params,
        ))
        .await
    }

    pub async fn traces_for_message(
        &self,
        partition_id: &str,
        transaction_id: &str,
    ) -> Result<serde_json::Value> {
        self.get(&format!(
            "/api/v1/traces/{}/{}",
            urlencode(partition_id),
            urlencode(transaction_id)
        ))
        .await
    }

    // --------------------------------------------------- consumer groups

    pub async fn list_consumer_groups(&self) -> Result<serde_json::Value> {
        self.get("/api/v1/consumer-groups").await
    }

    pub async fn consumer_group(&self, name: &str) -> Result<serde_json::Value> {
        self.get(&format!("/api/v1/consumer-groups/{}", urlencode(name)))
            .await
    }

    pub async fn lagging_consumers(&self, min_lag_seconds: i64) -> Result<serde_json::Value> {
        self.get(&format!(
            "/api/v1/consumer-groups/lagging?minLagSeconds={min_lag_seconds}"
        ))
        .await
    }

    /// Delete a group's cursors everywhere.
    pub async fn delete_consumer_group(
        &self,
        group: &str,
        delete_metadata: bool,
    ) -> Result<serde_json::Value> {
        self.delete(&format!(
            "/api/v1/consumer-groups/{}?deleteMetadata={delete_metadata}",
            urlencode(group)
        ))
        .await
    }

    /// Delete a group's cursor for one queue only.
    pub async fn delete_consumer_group_for_queue(
        &self,
        group: &str,
        queue: &str,
        delete_metadata: bool,
    ) -> Result<serde_json::Value> {
        self.delete(&format!(
            "/api/v1/consumer-groups/{}/queues/{}?deleteMetadata={delete_metadata}",
            urlencode(group),
            urlencode(queue)
        ))
        .await
    }

    /// Move a group's cursor. This is how a replay is done — `subscription_from`
    /// on a pop only seeds a cursor that does not exist yet.
    pub async fn seek_consumer_group(
        &self,
        group: &str,
        queue: &str,
        seek: &SeekRequest,
    ) -> Result<serde_json::Value> {
        self.seek(group, queue, seek).await
    }

    /// Advance just this group's cursor past the existing backlog and revoke its leases.
    pub async fn seek_consumer_group_to_end(
        &self,
        group: &str,
        queue: &str,
    ) -> Result<serde_json::Value> {
        self.seek(group, queue, &serde_json::json!({"toEnd": true}))
            .await
    }

    async fn seek<B: serde::Serialize>(
        &self,
        group: &str,
        queue: &str,
        seek: &B,
    ) -> Result<serde_json::Value> {
        self.post(
            &format!(
                "/api/v1/consumer-groups/{}/queues/{}/seek",
                urlencode(group),
                urlencode(queue)
            ),
            seek,
        )
        .await
    }

    pub async fn set_subscription_timestamp(
        &self,
        group: &str,
        timestamp: impl Into<String>,
    ) -> Result<serde_json::Value> {
        self.post(
            &format!("/api/v1/consumer-groups/{}/subscription", urlencode(group)),
            &SubscriptionRequest {
                subscription_timestamp: timestamp.into(),
            },
        )
        .await
    }

    /// Change the `where` of a filtered group on `queue`
    /// (`POST /api/v1/consumer-groups/:group/subscription` with `{queue, where}`).
    /// It applies from the next push; the group's workers then send the new
    /// `where` on their pops ([`crate::QueueBuilder::where_`]), since a pop
    /// with the old one is refused as a mismatch. An empty one takes every
    /// message. 404 when the group does not filter `queue`. Broker catalogue
    /// version 8 and later.
    pub async fn set_consumer_group_where(
        &self,
        group: &str,
        queue: &str,
        where_: impl Into<crate::Where>,
    ) -> Result<serde_json::Value> {
        let where_ = where_.into().to_value()?.unwrap_or(serde_json::Value::Null);
        self.post(
            &format!("/api/v1/consumer-groups/{}/subscription", urlencode(group)),
            &serde_json::json!({ "queue": queue, "where": where_ }),
        )
        .await
    }

    pub async fn refresh_consumer_stats(&self) -> Result<serde_json::Value> {
        let out: Option<serde_json::Value> = self
            .inner
            .http
            .post_empty("/api/v1/stats/refresh", &Opts::default())
            .await?;
        Ok(out.unwrap_or(serde_json::Value::Null))
    }

    // -------------------------------------------------------------- lease

    /// Extend a lease. Best-effort: always HTTP 200, so check
    /// [`RenewLeaseResponse::success`].
    pub async fn renew_lease(
        &self,
        lease_id: &str,
        seconds: Option<i32>,
    ) -> Result<RenewLeaseResponse> {
        let path = format!("/api/v1/lease/{}/extend", urlencode(lease_id));
        let opts = Opts::route(RouteHint::lease_id(lease_id));
        let out: Option<RenewLeaseResponse> = self
            .inner
            .http
            .post_json(&path, &RenewLeaseRequest { seconds }, &opts)
            .await?;
        out.ok_or_else(|| crate::Error::Decode("lease extension returned an empty body".into()))
    }

    // ------------------------------------------------------------- status

    pub async fn status(&self, params: &[(&'static str, String)]) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/status", params)).await
    }

    pub async fn queue_stats(
        &self,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/status/queues", params)).await
    }

    pub async fn queue_detail(
        &self,
        name: &str,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query(
            &format!("/api/v1/status/queues/{}", urlencode(name)),
            params,
        ))
        .await
    }

    pub async fn analytics(&self, params: &[(&'static str, String)]) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/status/analytics", params))
            .await
    }

    pub async fn system_metrics(
        &self,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/analytics/system-metrics", params))
            .await
    }

    pub async fn worker_metrics(
        &self,
        params: &[(&'static str, String)],
    ) -> Result<serde_json::Value> {
        self.get(&with_query("/api/v1/analytics/worker-metrics", params))
            .await
    }

    // ------------------------------------------------------------- system

    pub async fn health(&self) -> Result<serde_json::Value> {
        self.get("/health").await
    }

    /// Prometheus exposition text, not JSON.
    pub async fn metrics(&self) -> Result<String> {
        self.inner.http.get_text("/metrics", &Opts::default()).await
    }
}

fn with_query(path: &str, params: &[(&'static str, String)]) -> String {
    if params.is_empty() {
        return path.to_string();
    }
    format!("{path}?{}", encode_pairs(params))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_is_omitted_when_there_is_nothing_to_send() {
        assert_eq!(with_query("/api/v1/status", &[]), "/api/v1/status");
    }

    #[test]
    fn query_is_appended_and_encoded() {
        let params = vec![("search", "my queue".to_string()), ("limit", "10".into())];
        assert_eq!(
            with_query("/api/v1/resources/queues", &params),
            "/api/v1/resources/queues?search=my%20queue&limit=10"
        );
    }
}
