//! `POST /api/v1/push` — enqueue one or more messages.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// One message to enqueue.
///
/// # `traceId` is deliberately absent
///
/// The JS, Go and Python clients all attach a `traceId` to push items, but the
/// broker's push path has nowhere to put it: `PushItem<'a>` in
/// `server/src/handlers/data.rs` declares no such field, and neither `PreFrame`
/// nor `fusion::OwnedFrame` — the two structs a pushed message actually travels
/// through — carry a trace id. Serde drops the unknown key silently, so a
/// message pushed with a `traceId` is stored with none and pops back with
/// `"traceId": null`.
///
/// It is *not* dropped on the transaction path: `txn_add_push` reads
/// `traceId` and `TxnFrame` carries it, so [`crate::TxnPushItem`] does expose
/// the field.
///
/// Rather than ship an option that does nothing, this type omits it. The
/// broker's conformance tests assert the current behaviour, so if the push path
/// ever learns to carry a trace id the test fails and the field gets added
/// here deliberately.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PushItem {
    pub queue: String,

    /// Omit for [`crate::DEFAULT_PARTITION`]. The broker applies the same
    /// default, so omitting and sending `"Default"` are equivalent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,

    pub payload: serde_json::Value,

    /// Idempotency key inside the queue's dedup window. When omitted the broker
    /// mints one (the message id), which makes the push non-idempotent — a
    /// retry after a timeout enqueues a second copy. Clients that care about
    /// exactly-once ingest generate this themselves so the id is knowable
    /// before the request is sent.
    #[serde(
        rename = "transactionId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub transaction_id: Option<String>,

    /// The message's headers: names of 1 to 64 bytes of `a-z 0-9 . _ -`
    /// (`queen-` is the broker's), string values, stored in clear and never
    /// part of dedup. Catalogue version 8 and later; omitted when `None`, and
    /// `{}` is the same as none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<BTreeMap<String, String>>,
}

impl PushItem {
    /// A push of `payload` to `queue`'s default partition, with no explicit
    /// transaction id.
    pub fn new(queue: impl Into<String>, payload: serde_json::Value) -> Self {
        Self {
            queue: queue.into(),
            partition: None,
            payload,
            transaction_id: None,
            headers: None,
        }
    }

    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.partition = Some(partition.into());
        self
    }

    pub fn transaction_id(mut self, transaction_id: impl Into<String>) -> Self {
        self.transaction_id = Some(transaction_id.into());
        self
    }

    /// Add headers (a name given twice keeps its last value).
    pub fn headers<I, K, V>(mut self, headers: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.headers
            .get_or_insert_with(BTreeMap::new)
            .extend(headers.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PushRequest {
    pub items: Vec<PushItem>,
}

impl PushRequest {
    pub fn new(items: Vec<PushItem>) -> Self {
        Self { items }
    }
}

/// Per-item outcome of a push.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PushStatus {
    /// Stored.
    Queued,
    /// A message with this `transactionId` already existed inside the queue's
    /// dedup window. `message_id` is the *pre-existing* message's id, not a new
    /// one — which is what makes a retried push safely idempotent.
    Duplicate,
    /// The broker refused the item and stored nothing for it.
    Error,
    /// The 2.0 broker does not return this status. A 1.x broker returned it
    /// when push maintenance mode diverted the message to its disk spool.
    Buffered,
    /// The 2.0 broker does not return this status. A 1.x broker returned it
    /// when the spool write itself failed and the message was lost.
    Failed,
}

impl PushStatus {
    /// Whether the broker took responsibility for the message. `Buffered`
    /// counts, as it did on a 1.x broker; the 2.0 broker never returns it.
    pub fn accepted(self) -> bool {
        matches!(self, Self::Queued | Self::Duplicate | Self::Buffered)
    }
}

/// One entry of the `200`/`201` push response array, in request order.
///
/// Note the mixed casing — `message_id` and `transaction_id` are snake_case
/// while `queueName` is camelCase. This is what `render_push_results` emits;
/// see the crate docs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PushResult {
    pub index: usize,

    #[serde(rename = "message_id")]
    pub message_id: String,

    #[serde(rename = "transaction_id")]
    pub transaction_id: String,

    #[serde(rename = "queueName")]
    pub queue_name: String,

    pub status: PushStatus,

    /// The message's **absolute offset** in its partition's log, when the
    /// broker allocated one.
    ///
    /// Offsets are per (queue, partition) and monotone in commit order: a
    /// segment covers the inclusive range `[base_offset, end_offset]` and a
    /// message's offset is `base_offset + its frame index`. This is the same
    /// coordinate `POST /api/v1/fetch` reads from, so a producer can hand a
    /// consumer the exact position of what it just wrote.
    ///
    /// `Some` for [`PushStatus::Queued`], and for [`PushStatus::Duplicate`] —
    /// where it is the **pre-existing** message's offset, not a new one, which
    /// is what makes a retried push report the same position as the original.
    ///
    /// `None` in three cases, and in all three there is genuinely no offset to
    /// report rather than one being withheld: [`PushStatus::Error`] (the
    /// broker refused the item and stored nothing), [`PushStatus::Buffered`]
    /// and [`PushStatus::Failed`] (1.x statuses the 2.0 broker never returns),
    /// and any response from a broker older than the one that added the field —
    /// the key is simply absent there.
    ///
    /// Absent on the wire rather than `null` when unknown, and skipped on
    /// serialization for the same reason: the addition is strictly additive and
    /// a client that never reads it sees byte-identical bodies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<i64>,

    /// Why the broker refused the item ([`PushStatus::Error`]); absent on the
    /// wire for every other status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_item_says_why() {
        let answer = r#"[{"index":0,"message_id":"m","transaction_id":"t","queueName":"q","status":"error","error":"held"},
                         {"index":1,"message_id":"m","transaction_id":"t","queueName":"q","status":"queued","offset":7}]"#;
        let results: Vec<PushResult> = serde_json::from_str(answer).unwrap();
        assert!(!results[0].status.accepted());
        assert_eq!(results[0].error.as_deref(), Some("held"));
        assert!(results[1].status.accepted() && results[1].error.is_none());
    }

    #[test]
    fn push_item_omits_absent_optionals() {
        let item = PushItem::new("orders", serde_json::json!({"id": 1}));
        let s = serde_json::to_string(&item).unwrap();
        assert_eq!(s, r#"{"queue":"orders","payload":{"id":1}}"#);
    }

    #[test]
    fn push_item_emits_camel_case_transaction_id() {
        let item = PushItem::new("orders", serde_json::json!(null))
            .partition("eu")
            .transaction_id("txn-1");
        let s = serde_json::to_string(&item).unwrap();
        assert!(s.contains(r#""transactionId":"txn-1""#), "{s}");
        assert!(s.contains(r#""partition":"eu""#), "{s}");
    }

    #[test]
    fn push_item_carries_headers_only_when_given() {
        let item = PushItem::new("orders", serde_json::json!({"id": 1}))
            .transaction_id("t1")
            .headers([("type", "order.paid"), ("source", "web")]);
        assert_eq!(
            serde_json::to_string(&item).unwrap(),
            r#"{"queue":"orders","payload":{"id":1},"transactionId":"t1","headers":{"source":"web","type":"order.paid"}}"#,
            "headers are written in name order, after the other keys"
        );
        let back: PushItem = serde_json::from_str(&serde_json::to_string(&item).unwrap()).unwrap();
        assert_eq!(back, item);
        // Two calls add up; a name given again keeps its last value.
        let item = PushItem::new("q", serde_json::json!(1))
            .headers([("a", "1")])
            .headers([("a", "2"), ("b", "3")]);
        let h = item.headers.unwrap();
        assert_eq!((h["a"].as_str(), h["b"].as_str()), ("2", "3"));
    }

    #[test]
    fn push_item_ignores_a_trace_id_on_the_wire() {
        // Faithful to the broker: an incoming traceId is an unknown field and
        // is dropped rather than rejected.
        let item: PushItem =
            serde_json::from_str(r#"{"queue":"q","payload":1,"traceId":"whatever"}"#).unwrap();
        assert_eq!(item.queue, "q");
    }

    #[test]
    fn push_result_parses_the_mixed_case_wire() {
        let wire = r#"[{"index":0,"message_id":"m1","transaction_id":"t1","queueName":"orders","status":"queued"}]"#;
        let got: Vec<PushResult> = serde_json::from_str(wire).unwrap();
        assert_eq!(got[0].message_id, "m1");
        assert_eq!(got[0].queue_name, "orders");
        assert_eq!(got[0].status, PushStatus::Queued);
        assert_eq!(
            got[0].offset, None,
            "a broker that predates the offset key sends none, and none is not zero"
        );
        // and round-trips byte-identically
        assert_eq!(serde_json::to_string(&got).unwrap(), wire);
    }

    /// The C1 body, byte for byte as `render_push_results` builds it
    /// (`server/src/handlers/data.rs`): `offset` is appended AFTER `status`,
    /// and only on the items that have one.
    ///
    /// Three items covering the three cases in one response, which is what a
    /// real batch looks like: a fresh message, the same `transactionId` sent
    /// twice (the second reports the FIRST one's offset, not a new one), and an
    /// item whose bundle never committed and therefore carries no key at all.
    const PUSH_BODY_FROM_THE_RENDERER: &str = concat!(
        r#"[{"index":0,"message_id":"0190aaaa-0000-7000-8000-000000000001","#,
        r#""transaction_id":"order-1","queueName":"orders","status":"queued","offset":41},"#,
        r#"{"index":1,"message_id":"0190aaaa-0000-7000-8000-000000000001","#,
        r#""transaction_id":"order-1","queueName":"orders","status":"duplicate","offset":41},"#,
        r#"{"index":2,"message_id":"0190aaaa-0000-7000-8000-000000000003","#,
        r#""transaction_id":"order-3","queueName":"orders","status":"error"}]"#,
    );

    #[test]
    fn a_rendered_push_body_carries_the_assigned_offsets() {
        let got: Vec<PushResult> = serde_json::from_str(PUSH_BODY_FROM_THE_RENDERER)
            .expect("the body the broker renders for every push must deserialize");
        assert_eq!(got[0].offset, Some(41));
        assert_eq!(
            got[1].offset,
            Some(41),
            "a duplicate reports the PRE-EXISTING message's offset, so a retried \
             push resolves to the same position"
        );
        assert_eq!(
            got[2].offset, None,
            "nothing was allocated for an errored item, so there is no key to read"
        );
        // Round-trips byte-identically: the absent key stays absent, which is
        // what makes the addition invisible to a client that never reads it.
        assert_eq!(
            serde_json::to_string(&got).unwrap(),
            PUSH_BODY_FROM_THE_RENDERER
        );
    }

    #[test]
    fn an_offset_is_read_as_a_number_not_a_string() {
        // The renderer writes it unquoted (`out.push_str(&off.to_string())`
        // after a bare `:`), and an offset large enough to matter must survive
        // as an i64 rather than losing precision through a float.
        let wire = r#"[{"index":0,"message_id":"m","transaction_id":"t","queueName":"q","status":"queued","offset":9007199254740993}]"#;
        let got: Vec<PushResult> = serde_json::from_str(wire).unwrap();
        assert_eq!(got[0].offset, Some(9_007_199_254_740_993));
    }

    #[test]
    fn a_push_result_from_a_newer_broker_still_parses() {
        // A push that cannot be decoded is the worst case of all: the messages
        // are already durable, and the caller has no id to deduplicate a retry
        // with. An unknown key must never cost that.
        let wire = r#"[{"index":0,"message_id":"m1","transaction_id":"t1","queueName":"orders","status":"queued","partition":"eu"}]"#;
        let got: Vec<PushResult> =
            serde_json::from_str(wire).expect("an unmodelled key must not fail the decode");
        assert_eq!(got[0].status, PushStatus::Queued);
    }

    #[test]
    fn every_push_status_parses() {
        for (s, want) in [
            ("queued", PushStatus::Queued),
            ("duplicate", PushStatus::Duplicate),
            ("error", PushStatus::Error),
            ("buffered", PushStatus::Buffered),
            ("failed", PushStatus::Failed),
        ] {
            let got: PushStatus = serde_json::from_str(&format!("\"{s}\"")).unwrap();
            assert_eq!(got, want);
        }
    }

    #[test]
    fn accepted_excludes_only_error_and_failed() {
        assert!(PushStatus::Queued.accepted());
        assert!(PushStatus::Duplicate.accepted());
        assert!(PushStatus::Buffered.accepted());
        assert!(!PushStatus::Error.accepted());
        assert!(!PushStatus::Failed.accepted());
    }
}
