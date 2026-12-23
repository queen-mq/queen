//! Streams cycle: source acknowledgement, sink appends, and state cells share
//! one `Transaction` command and therefore one committed entry.

use std::borrow::Cow;

use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use serde_json::{json, Value};

use super::super::txn;
use super::{ApiOut, Effect, RaftFacade, Reply, ReqCtx, RsmError};
use crate::frames::{pack_frames, uuid_bytes_to_string, uuid_string_to_bytes, FrameIn};
use crate::namespaces::{WrongGroup, CROSS_NAMESPACE, WRONG_GROUP};
use crate::rsm::batcher::Command;
use crate::rsm::entry::PushVerdict;
use crate::rsm::moving::Asleep;
use crate::rsm::owner::namespace_of_config;
use crate::rsm::planner::txn::TxnCommand;
use crate::rsm::planner::{AckPositionalCommand, PushCommand, PushItem, Refusal};
use crate::rsm::store::{Reads, Store, TypedReads};
use crate::util::{txn_hash128, uuidv7_bytes};

/// A cycle body, read once: its small fields as values (`None` when absent or
/// `null`), and each push payload and state value as the JSON text it is
/// stored as.
struct CycleIn<'a> {
    query_id: Option<Value>,
    partition_id: Option<Value>,
    consumer_group: Option<Value>,
    release_lease: Option<Value>,
    ack: Option<Value>,
    pushes: Vec<PushIn<'a>>,
    ops: Vec<OpIn<'a>>,
}

/// One object of `push_items`.
struct PushIn<'a> {
    /// Its place in `push_items`: its request id is derived from it.
    index: usize,
    queue: Option<Value>,
    partition: Option<Value>,
    message_id: Option<Value>,
    transaction_id: Option<Value>,
    /// `payload`, else `data`, else `{}`.
    payload: Cow<'a, [u8]>,
    /// The message's headers (catalogue version 8).
    headers: Option<Value>,
    /// A link to a message instead of a payload: `{offset, transactionId}`
    /// of a message of the cycle's partition, or one named as a transaction's
    /// `link` names it.
    link: Option<Value>,
}

/// One object of `state_ops`.
struct OpIn<'a> {
    /// Its place in `state_ops`, named when it is refused.
    index: usize,
    key: Option<Value>,
    ty: Option<Value>,
    /// `value`, else `null`.
    value: Cow<'a, [u8]>,
}

/// A field that is present, `null` included, as its text; an absent one is
/// `None` (with `#[serde(default)]`). serde reads a `null` `Option` as absent,
/// and the tree read did not: `"payload": null` stores `null`.
fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(d).map(Some)
}

/// The elements of an array field, as text: none for a field that is absent,
/// `null` or not an array, as the tree read's `as_array`.
fn elements(field: Option<&RawValue>) -> Option<Vec<&RawValue>> {
    match field {
        Some(raw) if raw.get().starts_with('[') => serde_json::from_str(raw.get()).ok(),
        _ => Some(Vec::new()),
    }
}

/// The body read without a tree. It is checked first with the rules
/// `serde_json::Value` parses by (`json_out::Check`), so what is stored is a
/// document the tree read takes too; then each payload and state value is kept
/// as its own text, borrowed from the body, where the tree read held about ten
/// times its size. `None` for a body the tree read may answer otherwise: not a
/// JSON object, a repeated key, a field of an unexpected kind. The caller then
/// reads it as before.
fn lean_cycle(body: &[u8]) -> Option<CycleIn<'_>> {
    #[derive(Deserialize)]
    struct Body<'a> {
        #[serde(default)]
        query_id: Option<Value>,
        #[serde(default)]
        partition_id: Option<Value>,
        #[serde(default)]
        consumer_group: Option<Value>,
        #[serde(default)]
        release_lease: Option<Value>,
        #[serde(default)]
        ack: Option<Value>,
        #[serde(borrow, default)]
        push_items: Option<&'a RawValue>,
        #[serde(borrow, default)]
        state_ops: Option<&'a RawValue>,
    }
    #[derive(Deserialize)]
    struct Item<'a> {
        #[serde(default)]
        queue: Option<Value>,
        #[serde(default)]
        partition: Option<Value>,
        #[serde(default, rename = "messageId")]
        message_id: Option<Value>,
        #[serde(default, rename = "transactionId")]
        transaction_id: Option<Value>,
        #[serde(borrow, default, deserialize_with = "present")]
        payload: Option<&'a RawValue>,
        #[serde(borrow, default, deserialize_with = "present")]
        data: Option<&'a RawValue>,
        #[serde(default)]
        headers: Option<Value>,
        #[serde(default)]
        link: Option<Value>,
    }
    #[derive(Deserialize)]
    struct Op<'a> {
        #[serde(default)]
        key: Option<Value>,
        #[serde(default, rename = "type")]
        ty: Option<Value>,
        #[serde(borrow, default, deserialize_with = "present")]
        value: Option<&'a RawValue>,
    }
    let text = super::json_out::checked(body)?;
    // A struct also reads from an array, by position; only an object is read
    // here.
    if !text.starts_with('{') {
        return None;
    }
    let b: Body = serde_json::from_str(text).ok()?;
    let mut pushes = Vec::new();
    for (index, item) in elements(b.push_items)?.into_iter().enumerate() {
        // The tree read finds no queue in anything but an object.
        if !item.get().starts_with('{') {
            continue;
        }
        let it: Item = serde_json::from_str(item.get()).ok()?;
        let payload = it
            .payload
            .or(it.data)
            .map_or(&b"{}"[..], |p| p.get().as_bytes());
        pushes.push(PushIn {
            index,
            queue: it.queue,
            partition: it.partition,
            message_id: it.message_id,
            transaction_id: it.transaction_id,
            payload: Cow::Borrowed(payload),
            headers: it.headers,
            link: it.link,
        });
    }
    let mut ops = Vec::new();
    for (index, op) in elements(b.state_ops)?.into_iter().enumerate() {
        // The tree read finds no key in anything but an object.
        if !op.get().starts_with('{') {
            continue;
        }
        let o: Op = serde_json::from_str(op.get()).ok()?;
        ops.push(OpIn {
            index,
            key: o.key,
            ty: o.ty,
            value: Cow::Borrowed(o.value.map_or(&b"null"[..], |v| v.get().as_bytes())),
        });
    }
    Some(CycleIn {
        query_id: b.query_id,
        partition_id: b.partition_id,
        consumer_group: b.consumer_group,
        release_lease: b.release_lease,
        ack: b.ack,
        pushes,
        ops,
    })
}

/// A small field of the tree read: `None` for a field that is absent or
/// `null`, as the lean read's `Option<Value>` has it. Every use reads it with
/// `as_str`, `as_bool` or `get`, which find nothing in either.
fn field(v: &Value, key: &str) -> Option<Value> {
    v.get(key).filter(|x| !x.is_null()).cloned()
}

/// The body as the route always read it, through one tree: for the bodies
/// [`lean_cycle`] leaves to it. Payloads and state values are stored as the
/// tree prints them.
fn tree_cycle(root: &Value) -> CycleIn<'static> {
    let pushes = root
        .get("push_items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, item)| item.is_object())
        .map(|(index, item)| PushIn {
            index,
            queue: field(item, "queue"),
            partition: field(item, "partition"),
            message_id: field(item, "messageId"),
            transaction_id: field(item, "transactionId"),
            payload: Cow::Owned(match item.get("payload").or_else(|| item.get("data")) {
                Some(p) => serde_json::to_vec(p).unwrap_or_default(),
                None => b"{}".to_vec(),
            }),
            headers: field(item, "headers"),
            link: field(item, "link"),
        })
        .collect();
    let ops = root
        .get("state_ops")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, op)| op.is_object())
        .map(|(index, op)| OpIn {
            index,
            key: field(op, "key"),
            ty: field(op, "type"),
            value: Cow::Owned(
                serde_json::to_vec(op.get("value").unwrap_or(&Value::Null))
                    .unwrap_or_else(|_| b"null".to_vec()),
            ),
        })
        .collect();
    CycleIn {
        query_id: field(root, "query_id"),
        partition_id: field(root, "partition_id"),
        consumer_group: field(root, "consumer_group"),
        release_lease: field(root, "release_lease"),
        ack: field(root, "ack"),
        pushes,
        ops,
    }
}

impl RaftFacade {
    pub(super) async fn api_streams_cycle(
        &self,
        ctx: ReqCtx,
        body: &[u8],
    ) -> Result<ApiOut, RsmError> {
        let cycle = match lean_cycle(body) {
            Some(cycle) => cycle,
            None => tree_cycle(
                &serde_json::from_slice::<Value>(body)
                    .map_err(|e| super::rejected("bad_body", e))?,
            ),
        };
        let qid = cycle
            .query_id
            .as_ref()
            .and_then(Value::as_str)
            .and_then(uuid_string_to_bytes)
            .ok_or_else(|| super::reject("bad_request", "query_id is required"))?;
        let partition_id = cycle
            .partition_id
            .as_ref()
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| super::reject("bad_request", "partition_id is required"))?;
        let group = cycle
            .consumer_group
            .as_ref()
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("__QUEUE_MODE__")
            .to_string();
        let nowhere = || {
            Ok(ApiOut::json(
                404,
                json!({"success":false,"error":"query or partition not found"}).to_string(),
            ))
        };
        if self.stream_served(&ctx, qid).await?.is_none() {
            return nowhere();
        }
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let partition_lookup = partition_id.clone();
        let resolved = tokio::task::spawn_blocking(move || {
            store.read(|r| {
                if let Ok(pid) = partition_lookup.parse::<u64>() {
                    return Ok(r
                        .partition(pid)?
                        .filter(|p| p.tenant == tenant)
                        .map(|p| (pid, p)));
                }
                let Some(puid) = uuid_string_to_bytes(&partition_lookup) else {
                    return Ok(None);
                };
                let mut found = None;
                r.scan_raw(
                    crate::rsm::store::Keyspace::Partitions,
                    &[],
                    &[],
                    usize::MAX,
                    &mut |k, v| {
                        if let (Some(pid), Ok(p)) = (
                            crate::rsm::store::keys::pid_of(k),
                            crate::rsm::store::rows::partition_decode(v),
                        ) {
                            if p.tenant == tenant && p.uuid == puid {
                                found = Some((pid, p));
                                return false;
                            }
                        }
                        true
                    },
                )?;
                Ok(found)
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("streams cycle lookup: {e}")))?
        .map_err(super::read_error)?;
        let Some((pid, source)) = resolved else {
            return nowhere();
        };

        let mut pushes = Vec::new();
        let mut push_meta = Vec::new();
        for item in &cycle.pushes {
            let queue = item.queue.as_ref().and_then(Value::as_str).unwrap_or("");
            if queue.is_empty() {
                continue;
            }
            let partition = item
                .partition
                .as_ref()
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("Default");
            super::super::super::check_message_key_names(
                &ctx.tenant,
                queue,
                None,
                Some(partition),
            )?;
            let block = super::super::txn_headers(item.headers.as_ref(), self)
                .map_err(|e| super::reject("bad_request", e))?;
            let (mid, txn, link) = match item.link.as_ref() {
                Some(l) => match self.cycle_link(&ctx, pid, queue, l).await? {
                    Ok(src) => (src.message_id, src.txn, Some(src.link)),
                    Err((reason, error)) => {
                        return Ok(ApiOut::json(
                            200,
                            json!({
                                "success": false,
                                "error": format!("push item at index {}: {error}", item.index),
                                "reason": reason,
                            })
                            .to_string(),
                        ))
                    }
                },
                None => {
                    let mid = item
                        .message_id
                        .as_ref()
                        .and_then(Value::as_str)
                        .and_then(uuid_string_to_bytes)
                        .unwrap_or_else(uuidv7_bytes);
                    let txn = item
                        .transaction_id
                        .as_ref()
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| uuid_bytes_to_string(&mid));
                    (mid, txn, None)
                }
            };
            let mid_s = uuid_bytes_to_string(&mid);
            let frame = pack_frames(&[FrameIn {
                message_id: mid,
                txn: &txn,
                trace_id: None,
                producer_sub: None,
                payload: if link.is_some() { &[] } else { &item.payload },
                encrypted: false,
                headers: block.as_deref(),
                link,
            }]);
            pushes.push(PushCommand {
                request_id: super::super::derived_request_id(ctx.request_id, item.index as u32),
                tenant: ctx.tenant.clone(),
                queue: queue.to_string(),
                partition: partition.to_string(),
                items: vec![PushItem {
                    hash: txn_hash128(&txn),
                    frame: frame.into(),
                }],
                create_cfg: super::super::default_queue_config(queue),
                links: Default::default(),
            });
            push_meta.push((queue.to_string(), mid_s, txn));
        }

        let mut positional_acks = Vec::new();
        let mut ack_ok = true;
        if let Some(a) = cycle.ack.as_ref() {
            let ok = matches!(
                a.get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("completed")
                    .to_ascii_lowercase()
                    .as_str(),
                "completed" | "success" | "acked" | "ok" | ""
            );
            ack_ok = ok;
            positional_acks.push(AckPositionalCommand {
                request_id: super::super::derived_request_id(ctx.request_id, 0x7fff_fffe),
                pid,
                tenant: ctx.tenant.clone(),
                queue: source.queue.clone(),
                group: group.clone(),
                worker: a
                    .get("leaseId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                upto: None,
                ok,
                release_lease: cycle
                    .release_lease
                    .as_ref()
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                acked_count: a
                    .get("count")
                    .and_then(Value::as_i64)
                    .unwrap_or(0)
                    .clamp(0, i32::MAX as i64) as i32,
            });
        }

        let now = super::super::wall_micros();
        let max_state = crate::rsm::facade::streams_max_state_bytes();
        // Every state op is one effect applied on every node in one step.
        let max_ops = crate::rsm::facade::streams_max_state_ops();
        if cycle.ops.len() > max_ops {
            return Ok(ApiOut::json(
                413,
                json!({
                    "success": false,
                    "error": format!(
                        "{} state ops in one cycle, the ceiling is {max_ops} \
                         (QUEEN_STREAMS_MAX_STATE_OPS)",
                        cycle.ops.len()
                    ),
                    "reason": "too_many_state_ops",
                })
                .to_string(),
            ));
        }
        let mut extra = Vec::new();
        let mut state_count = 0usize;
        for op in cycle.ops {
            let Some(key) = op.key.as_ref().and_then(Value::as_str) else {
                continue;
            };
            // The key goes into a store key with the query and partition ids: a
            // longer one is refused by apply on every node, which stops them
            // all (upserts and deletes alike), so it is refused here.
            if !crate::rsm::facade::streams_state_key_fits(key) {
                return Ok(ApiOut::json(
                    400,
                    json!({
                        "success": false,
                        "error": format!(
                            "state op at index {}: the key is {} bytes, too long for a state key \
                             (at most {} bytes)",
                            op.index,
                            key.len(),
                            crate::rsm::facade::MAX_STORE_KEY_BYTES - 26
                        ),
                        "reason": "state_key_too_long",
                    })
                    .to_string(),
                ));
            }
            match op.ty.as_ref().and_then(Value::as_str).unwrap_or("upsert") {
                "delete" => extra.push(Effect::StreamsStateDelete {
                    query_id: qid,
                    pid,
                    key: key.to_string(),
                }),
                _ => {
                    if op.value.len() > max_state {
                        return Ok(ApiOut::json(
                            413,
                            json!({
                                "success": false,
                                "error": format!(
                                    "state op at index {}: value is {} bytes, the ceiling is \
                                     {max_state} (QUEEN_STREAMS_MAX_STATE_BYTES)",
                                    op.index,
                                    op.value.len()
                                ),
                                "reason": "state_too_large",
                            })
                            .to_string(),
                        ));
                    }
                    extra.push(Effect::StreamsStatePut {
                        query_id: qid,
                        pid,
                        key: key.to_string(),
                        value: op.value.into_owned(),
                        updated_at_us: now,
                    });
                }
            }
            state_count += 1;
        }
        let cmd = Command::Transaction(TxnCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            pushes,
            acks: Vec::new(),
            positional_acks,
            kv: Vec::new(),
            timers: Vec::new(),
            extra_effects: extra,
            allow_duplicate: false,
            positions: Vec::new(),
            engine_acks: Default::default(),
        });
        let out = match self.submit(&ctx, cmd).await? {
            Reply::Done { outcome, .. } => crate::rsm::batcher::TxnOutcome::from_outcome(&outcome)
                .ok_or_else(|| {
                    RsmError::Internal("streams cycle got non-transaction outcome".into())
                })?,
            // Nothing was written: the namespace pauses to move, and the same
            // cycle runs where it goes.
            Reply::Refused(r) if Self::retries_refusal(&r) => {
                return Err(RsmError::Retry { leader_hint: None })
            }
            Reply::Refused(r) if r.code == WRONG_GROUP => {
                return self.cycle_elsewhere(&ctx, &source.queue, r)
            }
            Reply::Refused(r) => {
                return Ok(ApiOut::json(
                    200,
                    json!({"success":false,"error":r.message,"reason":r.code}).to_string(),
                ))
            }
            Reply::Retry { hint } => {
                return Err(RsmError::Retry {
                    leader_hint: hint.map(|h| h.to_string()),
                })
            }
        };
        let push_results: Vec<Value> = push_meta
            .into_iter()
            .zip(out.pushes.iter())
            .map(|((queue, mid, txn), o)| {
                let status = o
                    .items
                    .first()
                    .map(|v| match v {
                        PushVerdict::Created { .. } => "created",
                        // A link the partition already held: a no-op.
                        PushVerdict::Duplicate { .. } => "duplicate",
                        PushVerdict::Refused { .. } => "refused",
                    })
                    .unwrap_or("created");
                json!({"queueName":queue,"messageId":mid,"transactionId":txn,"status":status})
            })
            .collect();
        // Dashboard counters: the sink messages the cycle stored and the source
        // messages it settled, as a push and an ack call would count them.
        if let Some(m) = crate::metrics::global() {
            for r in &push_results {
                if r["status"] == "created" {
                    if let Some(q) = r["queueName"].as_str() {
                        m.per_queue.add_pushed(&ctx.tenant, q, 1);
                    }
                }
            }
            if let Some(a) = out.acks.results.first() {
                let (ok, failed) = if ack_ok { (a.acked, 0) } else { (0, a.acked) };
                m.per_queue.add_settled(
                    &ctx.tenant,
                    &source.queue,
                    u64::from(ok),
                    u64::from(failed),
                );
            }
        }
        let ack_result=out.acks.results.first().map(|a|json!({"success":a.stale_hashes.is_empty(),"count":a.acked,"lease_released":a.lease_released,"dlq":a.dlq>0}));
        Ok(ApiOut::json(200,json!({"success":true,"query_id":uuid_bytes_to_string(&qid),"partition_id":partition_id,"queueName":source.queue,"state_ops_applied":state_count,"push_results":push_results,"ack_result":ack_result}).to_string()))
    }
}

impl RaftFacade {
    /// A cycle push item's `link`, resolved as a transaction's `link` is: a
    /// message the cycle's own partition holds when it names only `offset`
    /// and `transactionId`. `Err((reason, error))` fails the cycle as a
    /// refusal does; a scoped credential never reaches a stream route.
    async fn cycle_link(
        &self,
        ctx: &ReqCtx,
        pid: u64,
        target: &str,
        link: &Value,
    ) -> Result<Result<txn::LinkSource, (&'static str, String)>, RsmError> {
        if !self.cluster_allows(crate::rsm::effect::VERSION_8) {
            return Err(super::super::headers_need_version_8());
        }
        let ql = self.reader.clone();
        let mut from: txn::LinkFromIn = serde_json::from_value(link.clone()).map_err(|e| {
            super::reject(
                "bad_request",
                format!("a link names {{offset, transactionId}} of a message: {e}"),
            )
        })?;
        if from.partition_id.is_none() && from.queue.is_none() {
            from.partition_id = Some(pid.to_string());
        }
        if self
            .queue_config_of(&ctx.tenant, target)
            .await?
            .is_some_and(|c| c.is_reader())
        {
            return Ok(Err((
                "reading_queue",
                format!("{target} reads other queues: link into an ordinary queue"),
            )));
        }
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let resolved = tokio::task::spawn_blocking(move || {
            txn::resolve_link_source(&store, &ql, &tenant, &from)
        })
        .await
        .map_err(|e| RsmError::Internal(format!("link source task: {e}")))?;
        Ok(resolved.map_err(|e| (txn::link_reason(&e), e)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(body: &[u8]) -> CycleIn<'static> {
        tree_cycle(&serde_json::from_slice::<Value>(body).expect("JSON"))
    }

    fn doc(b: &[u8]) -> Value {
        serde_json::from_slice(b).expect("a stored document")
    }

    /// Both reads of `body` agree: every small field, each push item and
    /// state op with its place, each payload and value the same JSON.
    fn assert_same(body: &[u8]) {
        let lean = lean_cycle(body)
            .unwrap_or_else(|| panic!("left to the tree: {}", String::from_utf8_lossy(body)));
        let tree = tree(body);
        assert_eq!(lean.query_id, tree.query_id);
        assert_eq!(lean.partition_id, tree.partition_id);
        assert_eq!(lean.consumer_group, tree.consumer_group);
        assert_eq!(lean.release_lease, tree.release_lease);
        assert_eq!(lean.ack, tree.ack);
        assert_eq!(lean.pushes.len(), tree.pushes.len());
        for (l, t) in lean.pushes.iter().zip(&tree.pushes) {
            assert_eq!(
                (
                    l.index,
                    &l.queue,
                    &l.partition,
                    &l.message_id,
                    &l.transaction_id
                ),
                (
                    t.index,
                    &t.queue,
                    &t.partition,
                    &t.message_id,
                    &t.transaction_id
                )
            );
            assert_eq!(doc(&l.payload), doc(&t.payload));
        }
        assert_eq!(lean.ops.len(), tree.ops.len());
        for (l, t) in lean.ops.iter().zip(&tree.ops) {
            assert_eq!((l.index, &l.key, &l.ty), (t.index, &t.key, &t.ty));
            assert_eq!(doc(&l.value), doc(&t.value));
        }
    }

    #[test]
    fn the_lean_read_is_the_tree_read_for_sdk_bodies() {
        // As the Rust SDK's runner commits a window (runner.rs `commit`).
        assert_same(
            br#"{"query_id":"0194e3a6-1111-7000-8000-000000000001","partition_id":"42",
                "consumer_group":"streams.traces",
                "state_ops":[{"type":"upsert","key":"sess:60\u001fopen\u001f42",
                              "value":{"acc":{"z":1,"a":[1,2]},"windowEnd":5}},
                             {"type":"delete","key":"old"}],
                "push_items":[{"queue":"traces","partition":"t1","payload":{"b":1,"a":2},
                               "transactionId":"x","messageId":"0194e3a6-2222-7000-8000-000000000002"}],
                "ack":{"transactionId":"m","leaseId":"l","status":"completed","count":3},
                "release_lease":true}"#,
        );
        // A flush: no ack, nothing to push.
        assert_same(br#"{"query_id":"q","partition_id":"1","state_ops":[],"push_items":[],"ack":null,"release_lease":null}"#);
        // Spaces after the separators, as Python's json.dumps writes them.
        assert_same(
            br#"{"query_id": "q", "partition_id": "1", "state_ops": [{"type": "upsert", "key": "k", "value": {"n": 1, "m": [1, 2]}}], "push_items": [{"queue": "s", "data": {"x": 1}}]}"#,
        );
    }

    #[test]
    fn missing_and_null_fields_read_as_the_tree_read_them() {
        let body = br#"{"query_id":"q","partition_id":"1",
            "push_items":[{"queue":"s","payload":null,"data":{"x":1}},{"queue":"s","data":{"x":1}},
                          {"queue":"s"},7,"str",{"queue":"s","payload":{"y":2}}],
            "state_ops":[{"key":"a","value":null},{"key":"b"},{"type":"delete"},[1],
                         {"key":"c","type":"upsert","value":[1]}]}"#;
        assert_same(body);
        let lean = lean_cycle(body).expect("lean");
        let payloads: Vec<(usize, &[u8])> =
            lean.pushes.iter().map(|p| (p.index, &*p.payload)).collect();
        assert_eq!(
            payloads,
            [
                (0, &b"null"[..]),
                (1, &br#"{"x":1}"#[..]),
                (2, &b"{}"[..]),
                (5, &br#"{"y":2}"#[..])
            ]
        );
        let values: Vec<(usize, &[u8])> = lean.ops.iter().map(|o| (o.index, &*o.value)).collect();
        assert_eq!(
            values,
            [
                (0, &b"null"[..]),
                (1, &b"null"[..]),
                (2, &b"null"[..]),
                (4, &b"[1]"[..])
            ]
        );
    }

    #[test]
    fn bodies_the_tree_reads_otherwise_are_left_to_it() {
        for body in [
            // A repeated key: the tree keeps the last one.
            &br#"{"query_id":"a","query_id":"b","partition_id":"1"}"#[..],
            &br#"{"query_id":"q","partition_id":"1","push_items":[{"queue":"s","queue":"t"}]}"#[..],
            // Not an object.
            &br#"[{"query_id":"q"}]"#[..],
            // Documents `Value` refuses, which `RawValue` alone would store.
            &br#"{"query_id":"q","partition_id":"1","state_ops":[{"key":"k","value":1e400}]}"#[..],
            &br#"{"query_id":"q","partition_id":"1","state_ops":[{"key":"k","value":"\ud800"}]}"#[..],
            &b"not json"[..],
        ] {
            assert!(
                lean_cycle(body).is_none(),
                "{}",
                String::from_utf8_lossy(body)
            );
        }
        let last = tree(br#"{"query_id":"a","query_id":"b","partition_id":"1"}"#);
        assert_eq!(last.query_id, Some(Value::from("b")));
        // Fields that are not arrays hold no items, in both reads.
        assert_same(
            br#"{"query_id":"q","partition_id":"1","push_items":{"queue":"s"},"state_ops":"x"}"#,
        );
    }

    #[test]
    fn a_large_cycle_body_is_read_without_a_tree() {
        let state = serde_json::to_string(&super::super::json_out::trace_state(20_000)).unwrap();
        let body = format!(
            r#"{{"query_id":"q","partition_id":"1","state_ops":[{{"type":"upsert","key":"k","value":{state}}}],"push_items":[{{"queue":"s","payload":{state}}}]}}"#
        );
        let (read, peak) = crate::test_alloc::peak_during(|| {
            lean_cycle(body.as_bytes()).map(|c| (c.ops[0].value.len(), c.pushes[0].payload.len()))
        });
        assert_eq!(read, Some((state.len(), state.len())));
        // The tree read took about ten times the body.
        if let Some(peak) = peak {
            eprintln!(
                "cycle: {peak} bytes at the peak for a {} byte body",
                body.len()
            );
            assert!(
                peak < 1 << 20,
                "{peak} bytes at the peak for a {} byte body",
                body.len()
            );
        }
    }
}

/// A window that ended this long ago and still holds state was never closed:
/// `GET /streams/v1/queries` counts it as overdue. Five minutes is past the
/// grace a runner gives late events by default, and short enough that a
/// stream stuck on a partition shows within one look.
const OVERDUE_AFTER_MS: i64 = 5 * 60 * 1000;

/// The state rows one `GET /streams/v1/queries` reads across every query;
/// past it a query's counts are a floor and say so (`"exact": false`). Tiny
/// under test, so the facade tests walk that path.
#[cfg(not(test))]
const LIST_STATE_SCAN_ROWS: usize = 200_000;
#[cfg(test)]
const LIST_STATE_SCAN_ROWS: usize = 5;

/// What one query's state holds now, as `GET /streams/v1/queries` reports it.
#[derive(Default)]
struct StateSummary {
    partitions: u64,
    rows: u64,
    windows: u64,
    overdue: u64,
    oldest_overdue_end_ms: Option<i64>,
    newest_write_us: Option<i64>,
    exact: bool,
}

impl RaftFacade {
    /// A cycle that names something of another group. The stream's whole
    /// namespace went there: the router sends the cycle after it. The sink
    /// alone lives there: no group can commit the cycle, and the runner is
    /// told why.
    fn cycle_elsewhere(&self, ctx: &ReqCtx, source: &str, r: Refusal) -> Result<ApiOut, RsmError> {
        let cfg = self
            .store
            .read(|s| s.queue(&ctx.tenant, source))
            .map_err(super::read_error)?;
        let mine = cfg.as_ref().map(namespace_of_config);
        let to = WrongGroup::parse(&r.message);
        let sink = to
            .as_ref()
            .filter(|w| w.queue.as_deref() != Some(source) && w.namespace.as_deref() != mine);
        let Some(sink) = sink else {
            return Err(super::reject(r.code, r.message));
        };
        let error = format!(
            "a stream reads and writes in one sub-cluster: queue {:?} is not where the stream's \
             source queue {source:?} lives. Give both queues one namespace, or two that live in \
             the same sub-cluster",
            sink.queue.as_deref().unwrap_or_default()
        );
        Ok(ApiOut::json(
            200,
            json!({"success": false, "error": error, "reason": CROSS_NAMESPACE}).to_string(),
        ))
    }

    /// `GET /streams/v1/queries`: the tenant's registered streams, each with
    /// its source and sink and what its state holds now: the partitions with
    /// state, the open windows (rows whose document has a `windowEnd`), and
    /// the windows past their end by [`OVERDUE_AFTER_MS`] that never closed.
    /// Read-only, for the console. One scan of the registry, then one range
    /// scan per query over its state, at most [`LIST_STATE_SCAN_ROWS`] rows
    /// in all; a query the budget cuts short answers `"exact": false`.
    pub(super) async fn api_streams_list(&self, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        use crate::rsm::planner::timers::iso_us;
        use crate::rsm::store::keys;
        use crate::rsm::store::rows;
        use crate::rsm::store::Keyspace;

        self.linearizable(&ctx).await?;
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let now_ms = super::super::wall_micros() / 1000;
        let body = tokio::task::spawn_blocking(move || {
            store.read(|r| {
                let mut found = Vec::new();
                r.scan_streams_queries(&tenant, usize::MAX, &mut |id, row| {
                    found.push((id, row));
                    true
                })?;
                // Not the copy of a stream that moved away: the group that has
                // it now lists it. While a copy is deleted its queue goes
                // first, so a stream whose queue is not here is left out then.
                let asleep = Asleep::of(r, &tenant)?;
                if !asleep.nothing() {
                    let mut here = Vec::with_capacity(found.len());
                    for (id, row) in found {
                        let cfg = r.queue(&tenant, &row.source_queue)?;
                        if cfg.is_some_and(|c| !asleep.has(namespace_of_config(&c))) {
                            here.push((id, row));
                        }
                    }
                    found = here;
                }
                found.sort_by(|a, b| a.1.name.cmp(&b.1.name));
                let mut budget = LIST_STATE_SCAN_ROWS;
                let mut out = Vec::with_capacity(found.len());
                for (id, row) in found {
                    let mut s = StateSummary { exact: true, ..StateSummary::default() };
                    if budget == 0 {
                        s.exact = false;
                    } else {
                        let prefix = keys::streams_query_state_prefix(&id);
                        let mut last_pid = None;
                        r.scan_raw(Keyspace::StreamsState, &prefix, &prefix, usize::MAX, &mut |k, v| {
                            if budget == 0 {
                                s.exact = false;
                                return false;
                            }
                            budget -= 1;
                            s.rows += 1;
                            if let Some((_, pid, _)) = keys::streams_state_parts(k) {
                                if last_pid != Some(pid) {
                                    s.partitions += 1;
                                    last_pid = Some(pid);
                                }
                            }
                            if let Ok((value, updated_us)) = rows::streams_state_view(v) {
                                s.newest_write_us = Some(s.newest_write_us.map_or(updated_us, |n| n.max(updated_us)));
                                if let Some(end) = super::json_out::checked(value).and_then(super::json_out::window_end) {
                                    s.windows += 1;
                                    if end <= now_ms - OVERDUE_AFTER_MS {
                                        s.overdue += 1;
                                        s.oldest_overdue_end_ms = Some(s.oldest_overdue_end_ms.map_or(end, |o| o.min(end)));
                                    }
                                }
                            }
                            true
                        })?;
                    }
                    out.push(json!({
                        "query_id": uuid_bytes_to_string(&id),
                        "name": row.name,
                        "source_queue": row.source_queue,
                        "sink_queue": row.sink_queue,
                        "config_hash": row.config_hash,
                        "created_at": iso_us(row.created_at_us),
                        "updated_at": iso_us(row.updated_at_us),
                        "state": {
                            "partitions": s.partitions,
                            "rows": s.rows,
                            "windows": s.windows,
                            "overdue": s.overdue,
                            "oldest_overdue_end": s.oldest_overdue_end_ms.map(|ms| iso_us(ms.saturating_mul(1000))),
                            "newest_write": s.newest_write_us.map(iso_us),
                            "exact": s.exact,
                        },
                    }));
                }
                Ok(json!({ "success": true, "queries": out, "overdue_after_ms": OVERDUE_AFTER_MS }).to_string())
            })
        })
        .await
        .map_err(|e| RsmError::Internal(format!("streams list read: {e}")))?
        .map_err(super::read_error)?;
        Ok(ApiOut::json(200, body))
    }
}
