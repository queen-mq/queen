//! `POST /api/v1/transaction`: every push, link, ack and rider of a bundle in
//! ONE [`TxnCommand`] → ONE entry, all-or-nothing (planner/txn.rs), crash-
//! atomic across queue logs by the replay's present-in-all rule.
//!
//! [`RaftFacade::txn_impl`] takes it through, one step per function:
//!
//! 1. the body ([`TxnBody`]) is opened and its riders checked;
//! 2. its operations are laid out flat ([`Layout`]): one ordinal per message
//!    and per ack, in the order they are written, then the binary body's
//!    messages, then the riders ([`Riders`]);
//! 3. the command is built and submitted, inside the step's own command when
//!    it is one group's part of a step across namespaces
//!    ([`RaftFacade::txn_part`]);
//! 4. the answer has one result per flat ordinal ([`txn_answer`]).
//!
//! The wire contract is the SQL wire transaction's: HTTP 200, `success` + a
//! flat `results` array on commit; `success:false` + `reason` on a rollback.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use queen_protocol::scope::Ask;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};

use crate::frames::{
    pack_frames, unpack_frames_ref, uuid_bytes_to_string, uuid_string_to_bytes, FrameIn,
};
use crate::namespaces::UNKNOWN_PARTITION;
use crate::rsm::batcher::{Command, Reply, TxnCommand, TxnOutcome};
use crate::rsm::effect::{Pid, VERSION_8};
use crate::rsm::entry::{KvOpOutcome, KvPrecondition, Outcome, PushVerdict};
use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
use crate::rsm::planner::kv::{self as kvp, KvOp};
use crate::rsm::planner::positions::{parse_position_ops, PositionOp};
use crate::rsm::planner::timers::{
    any_headers, check_payloads, parse_timer_ops, TimerOp, PAYLOAD_NOT_JSON,
};
use crate::rsm::planner::{AckStatus, AckTarget, Links, NoCause, PushCommand, PushItem};
use crate::rsm::qlog::codec;
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::store::{HeedStore, Store, TypedReads};
use crate::util::{txn_hash128, uuidv7_bytes};

use super::super::txn_body::{FrameGroup, TxnBody};
use super::super::{
    check_message_key_names, check_scope, CrossRole, KvFailure, ReqCtx, RsmError, StoredForm,
    TxnOut, TxnReq,
};
use super::{
    ack_status_of, check_kv_scope, check_timer_scope, client_frames, default_queue_config,
    derived_request_id, indexed_groups, inflate_groups, no_partition, reply_error, scope_denial,
    txn_headers, txn_too_long, wall_micros, AckFlat, ClientFrame, PushItemIn, RaftFacade,
    FORWARD_STORED_FORMS, MAX_TXN_BYTES, QUEUE_MODE_GROUP,
};

// ---------------------------------------------------------------------------
// The body
// ---------------------------------------------------------------------------

/// The JSON of a transaction: its whole body, or a binary body's head.
#[derive(Deserialize)]
struct TxnBodyIn<'a> {
    #[serde(borrow, default)]
    operations: Option<Vec<TxnOpIn<'a>>>,
    #[serde(default, rename = "requiredLeases")]
    required_leases: Option<Vec<String>>,
    #[serde(borrow, default)]
    kv: Option<Vec<&'a RawValue>>,
    #[serde(borrow, default)]
    timers: Option<Vec<&'a RawValue>>,
    /// The positions rider (`planner::positions`): consumer-group positions set
    /// or forgotten with the bundle.
    #[serde(default)]
    positions: Option<Vec<Value>>,
}

/// One `operations` element: a push (with `items`, or one item inline), a link
/// or an ack.
#[derive(Deserialize)]
struct TxnOpIn<'a> {
    #[serde(default, rename = "type")]
    ty: String,
    #[serde(borrow, default)]
    items: Option<Vec<PushItemIn<'a>>>,
    #[serde(borrow, default)]
    queue: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow, default)]
    partition: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow, default)]
    payload: Option<&'a RawValue>,
    #[serde(default, rename = "transactionId")]
    transaction_id: Option<String>,
    #[serde(borrow, default, rename = "traceId")]
    trace_id: Option<std::borrow::Cow<'a, str>>,
    #[serde(default, rename = "partitionId")]
    partition_id: Option<String>,
    #[serde(default, rename = "consumerGroup")]
    consumer_group: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default, rename = "leaseId")]
    lease_id: Option<String>,
    /// A push's (or a link's) headers (catalogue version 8).
    #[serde(default)]
    headers: Option<Value>,
    /// A `link`'s source: the message as a pop returned it.
    #[serde(default)]
    from: Option<LinkFromIn>,
}

/// Where a `link` operation's message is: its partition id, offset and
/// transaction id, as a pop returned them. The offset finds it; the
/// transaction id proves it is the one meant.
#[derive(Clone, Deserialize)]
pub(super) struct LinkFromIn {
    /// The partition's id as a pop returns it; or name it with `queue` and
    /// `partition` (a feed entry's).
    #[serde(rename = "partitionId", default)]
    pub(super) partition_id: Option<String>,
    #[serde(default)]
    pub(super) queue: Option<String>,
    #[serde(default)]
    pub(super) partition: Option<String>,
    pub(super) offset: u64,
    #[serde(rename = "transactionId")]
    pub(super) transaction_id: String,
    /// The group the caller popped it with: a scoped credential must be
    /// allowed to consume the source with it (queue mode when absent).
    #[serde(rename = "consumerGroup", default)]
    pub(super) consumer_group: Option<String>,
}

fn txn_json(head: &[u8]) -> Result<TxnBodyIn<'_>, Stop> {
    serde_json::from_slice(head).map_err(|e| {
        // A rider that is not an array is the common wrong shape: name it.
        let rider = serde_json::from_slice::<Value>(head).ok().and_then(|v| {
            ["operations", "kv", "timers", "positions", "requiredLeases"]
                .into_iter()
                .find(|k| v.get(*k).is_some_and(|x| !x.is_array() && !x.is_null()))
        });
        let why = match rider {
            Some(k) => format!("`{k}` must be an array at the TOP LEVEL of the transaction body"),
            None => format!("bad body: {e}"),
        };
        refuse("bad_request", why)
    })
}

/// A rider's elements; one that is not JSON is `null`, which the rider's own
/// checks refuse.
fn rider_values(rider: Option<Vec<&RawValue>>) -> Vec<Value> {
    rider
        .into_iter()
        .flatten()
        .map(|r| serde_json::from_str(r.get()).unwrap_or(Value::Null))
        .collect()
}

/// One group of the binary body: its messages as the client's own frames.
struct Framed<'a> {
    group: FrameGroup<'a>,
    /// Its frames, inflated.
    blob: &'a bytes::Bytes,
    frames: Vec<ClientFrame<'a>>,
}

// ---------------------------------------------------------------------------
// Ending early
// ---------------------------------------------------------------------------

/// Why a transaction ends before its results are rendered.
enum Stop {
    /// `success:false`, nothing written. Under 200 it is a rollback VERDICT; a
    /// body the wire refuses (wrong shape, server-owned field) is a named 4xx.
    Verdict {
        status: u16,
        reason: String,
        error: String,
        /// [`UNKNOWN_PARTITION`]: an ack names a partition this group does not
        /// have, and another group may.
        code: Option<&'static str>,
    },
    /// An answer of another shape, rendered already.
    Answer(TxnOut),
    Error(RsmError),
}

impl From<RsmError> for Stop {
    fn from(e: RsmError) -> Stop {
        Stop::Error(e)
    }
}

/// The bundle rolled back.
fn fail(reason: &str, error: impl Into<String>) -> Stop {
    Stop::Verdict {
        status: 200,
        reason: reason.into(),
        error: error.into(),
        code: None,
    }
}

/// The bundle rolled back for an ack that reached no lease. `unknown`: its
/// partition is not in this group.
fn refused_ack(why: &str, unknown: bool) -> Stop {
    Stop::Verdict {
        status: 200,
        reason: REJECTED_ACK.into(),
        error: format!("QTXN {why}; the transaction rolled back"),
        code: unknown.then_some(UNKNOWN_PARTITION),
    }
}

/// The reason of a bundle that rolled back for one of its acks, here and in
/// the engine (`consume/txn.rs`).
const REJECTED_ACK: &str = "rejected_ack";

/// The wire refuses the body.
fn refuse(reason: &str, error: impl Into<String>) -> Stop {
    Stop::Verdict {
        status: 400,
        reason: reason.into(),
        error: error.into(),
        code: None,
    }
}

impl RaftFacade {
    pub(super) async fn txn_impl(&self, ctx: ReqCtx, req: TxnReq) -> Result<TxnOut, RsmError> {
        let txn_id = uuid_bytes_to_string(&uuidv7_bytes());
        match self.txn_run(ctx, &req.raw, &txn_id).await {
            Ok(out) | Err(Stop::Answer(out)) => Ok(out),
            Err(Stop::Verdict {
                status,
                reason,
                error,
                code,
            }) => Ok(TxnOut {
                status,
                committed: false,
                body: verdict(&txn_id, &reason, &error, code).to_string(),
            }),
            Err(Stop::Error(e)) => Err(e),
        }
    }

    /// Whether the engine refused an ack because its partition left this group
    /// after the bundle was laid out: then the bundle is refused for that, and
    /// not for the lease.
    async fn unless_gone(&self, ctx: &ReqCtx, reason: &str, acked: Vec<Pid>) -> Result<(), Stop> {
        if reason != REJECTED_ACK || acked.is_empty() {
            return Ok(());
        }
        match self.partitions_gone(ctx, acked).await?.first() {
            Some(pid) => Err(refused_ack(&no_partition(*pid), true)),
            None => Ok(()),
        }
    }

    async fn txn_run(&self, mut ctx: ReqCtx, raw: &[u8], txn_id: &str) -> Result<TxnOut, Stop> {
        // 1. The body and its riders.
        let bad = |m: String| refuse("bad_request", format!("bad transaction body: {m}"));
        let body = TxnBody::open(raw).map_err(bad)?;
        let groups = match body.binary {
            Some(b) => b.groups().map_err(bad)?,
            None => Vec::new(),
        };
        let blobs = inflate_groups(&groups).map_err(bad)?;
        let mut framed: Vec<Framed<'_>> = Vec::with_capacity(groups.len());
        for (group, blob) in groups.into_iter().zip(&blobs) {
            let frames = client_frames(blob, group.count).map_err(bad)?;
            framed.push(Framed {
                group,
                blob,
                frames,
            });
        }
        let json = txn_json(body.head)?;
        let mut timers = self.txn_timers(&ctx, json.timers)?;
        let kv = self.txn_kv(&ctx, json.kv)?;
        let positions = txn_positions(&ctx, json.positions)?;
        let ops = json.operations.unwrap_or_default();
        if ops.is_empty()
            && framed.iter().all(|f| f.frames.is_empty())
            && kv.is_empty()
            && timers.is_empty()
            && positions.is_empty()
        {
            return Err(fail(
                "bad_request",
                "transaction requires an operations array (or a top-level kv/timers/positions \
                 array)",
            ));
        }
        let encrypted = self
            .encrypted_queues(&ctx.tenant, txn_queues(&ops, &timers, &framed))
            .await?;
        self.encrypt_timer_ops(&mut timers, &encrypted)
            .map_err(|e| fail("bad_request", e))?;

        // 2. Everything under its flat ordinal.
        let mut layout = Layout {
            facade: self,
            ctx: &ctx,
            encrypted: &encrypted,
            flat: Flat::new(json.required_leases),
        };
        layout.operations(&ops).await?;
        for f in &framed {
            layout.frames(f)?;
        }
        let mut flat = layout.flat;
        let at = Riders::after(flat.next, kv.len(), timers.len(), positions.len());

        // 3. The command: one push per (queue, partition), one ack target per
        //    (pid, group, worker).
        let pushes = flat.push_commands(&ctx);
        self.txn_stored_forms(&mut ctx, &framed, &flat, &encrypted);
        let acks = self.txn_ack_targets(&ctx, &mut flat).await?;
        // Dashboard tallies per ack target, taken before the targets move into
        // the command: (queue, ok items, failed items), as the ack path counts.
        let settled: Vec<(String, u64, u64)> = acks
            .iter()
            .map(|t| {
                let ok = t.items.iter().filter(|i| i.status == AckStatus::Ok).count() as u64;
                (t.queue.clone(), ok, t.items.len() as u64 - ok)
            })
            .collect();
        let acked: Vec<Pid> = acks.iter().map(|t| t.pid).collect();
        // A transaction whose KV rider reads is answered at its own position
        // in the log, as a KV call is ([`crate::rsm::kv_reads`]): registered
        // before it is submitted, rendered by apply right after its last
        // effect, the no-op every such transaction logs (`TxnCommand::reads`).
        let reads_kv = kv.iter().any(KvOp::is_read);
        let registered = reads_kv
            .then(|| {
                crate::rsm::kv_reads::global().register(ctx.request_id, &ctx.tenant, &kv, false)
            })
            .flatten();
        let cmd = TxnCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            pushes,
            acks,
            positional_acks: Vec::new(),
            kv: kv.clone(),
            timers,
            extra_effects: Vec::new(),
            allow_duplicate: false,
            positions,
            engine_acks: Default::default(),
        };
        let reply = match ctx.cross.clone() {
            None => self.submit(&ctx, Command::Transaction(cmd)).await?,
            Some(role) => {
                self.txn_part(&ctx, role, &cmd, at.kv, raw, &body, txn_id)
                    .await?
            }
        };
        let out = match reply {
            Reply::Done { outcome, .. } => TxnOutcome::from_outcome(&outcome).ok_or_else(|| {
                RsmError::Internal("transaction got a non-transaction outcome".into())
            })?,
            // A standby takes no transaction: the client retries it, whole,
            // rather than reading a failed one.
            Reply::Refused(r) if r.code == crate::rsm::link::STANDBY_CODE => {
                return Err(RsmError::Standby.into())
            }
            Reply::Refused(r) => {
                self.unless_gone(&ctx, &r.code, acked).await?;
                return Err(fail(&r.code, r.message));
            }
            other => return Err(reply_error(other).into()),
        };
        if let Some(f) = &out.kv.failed {
            return Err(Stop::Answer(TxnOut {
                status: 200,
                committed: false,
                body: kv_precondition(txn_id, &kv, f, at.kv).to_string(),
            }));
        }

        // 4. The answer.
        let kv_values = if kv.is_empty() {
            Vec::new()
        } else if reads_kv {
            txn_kv_reads(&ctx, registered.as_ref()).await?
        } else {
            self.txn_kv_verdicts(&ctx, kv, &out.kv.results).await?
        };
        count_txn(&ctx, &flat, &out, &settled);
        Ok(txn_answer(txn_id, body.short(), &flat, at, &out, kv_values))
    }
}

// ---------------------------------------------------------------------------
// The riders
// ---------------------------------------------------------------------------

/// `QUEEN_TIMERS_MAX_HORIZON_S` (default 90 days), in µs.
static TIMER_HORIZON_US: LazyLock<i64> = LazyLock::new(|| {
    crate::config::env_positive("QUEEN_TIMERS_MAX_HORIZON_S", 7_776_000_i64)
        .saturating_mul(1_000_000)
});
/// `QUEEN_TIMERS_MAX_PAYLOAD_BYTES` (default 1 MiB), plus room for the frame's
/// own fields.
static TIMER_MAX_FRAME: LazyLock<usize> = LazyLock::new(|| {
    crate::config::env_positive("QUEEN_TIMERS_MAX_PAYLOAD_BYTES", 1024_usize * 1024)
        .saturating_add(64 * 1024)
});
/// The timer ops one transaction may carry, as one POST /timers call.
const TIMER_OPS_MAX: usize = 256;

impl RaftFacade {
    /// The timers rider: schedules and cancels in one array, as on the
    /// POST /timers route, validated by the timers port.
    ///
    /// It gets the checks POST /timers makes (handlers/timers.rs and
    /// `Self::timers`): at most [`TIMER_OPS_MAX`] ops, names that fit the store
    /// with the route's slack (a schedule's partition becomes a key at the
    /// fire), the horizon, the payload ceiling, and that a payload is JSON.
    /// Without them a transaction could schedule what the route refuses, and a
    /// key that does not fit stops every node in apply.
    fn txn_timers(
        &self,
        ctx: &ReqCtx,
        rider: Option<Vec<&RawValue>>,
    ) -> Result<Vec<TimerOp>, Stop> {
        let values = rider_values(rider);
        // Provenance is the broker's: `producerSub` and every underscore field
        // (`_messageId`, `_tenant`, ...) are set by the broker, never by a client.
        for (i, v) in values.iter().enumerate() {
            if let Some(k) = v.as_object().and_then(|o| {
                o.keys()
                    .find(|k| k.starts_with('_') || k.as_str() == "producerSub")
            }) {
                return Err(refuse(
                    "timers_server_owned_field",
                    format!("timers[{i}]: `{k}` is set by the broker and cannot be supplied"),
                ));
            }
        }
        let ops = parse_timer_ops(&values, ctx.producer_sub.as_deref())
            .map_err(|e| refuse("bad_request", e.message))?;
        if any_headers(&ops) && !self.cluster_allows(VERSION_8) {
            return Err(refuse(
                "cluster_version",
                "headers need every node on a broker that reads catalogue version 8",
            ));
        }
        // Not asked of a step's finish. Its prepare said yes, maybe on a node
        // of an older release, and what it holds waits for this call.
        if !matches!(ctx.cross, Some(CrossRole::Finish { .. })) {
            check_payloads(&ops).map_err(|e| refuse(PAYLOAD_NOT_JSON, e.message))?;
        }
        if ops.len() > TIMER_OPS_MAX {
            return Err(refuse(
                "timers_too_many_ops",
                format!(
                    "{} timer ops in one transaction, at most {TIMER_OPS_MAX}",
                    ops.len()
                ),
            ));
        }
        for (i, op) in ops.iter().enumerate() {
            check_message_key_names(&ctx.tenant, op.queue(), None, Some(op.key()))?;
            let TimerOp::Schedule(s) = op else {
                continue;
            };
            check_message_key_names(&ctx.tenant, &s.queue, None, Some(&s.partition))?;
            if s.delay_us > *TIMER_HORIZON_US {
                return Err(refuse(
                    "timer_horizon_exceeded",
                    format!(
                        "timers[{i}]: the delay is beyond the {} s horizon in force here",
                        *TIMER_HORIZON_US / 1_000_000
                    ),
                ));
            }
            if s.frame.len() > *TIMER_MAX_FRAME {
                return Err(refuse(
                    "timers_payload_too_large",
                    format!(
                        "timers[{i}]: the payload is {} bytes, above the timer payload ceiling",
                        s.frame.len()
                    ),
                ));
            }
        }
        check_timer_scope(ctx, &ops)?;
        Ok(ops)
    }

    /// The KV rider, validated with the WIRE's limits (024: fewer ops, no
    /// getPrefix inside a transaction).
    fn txn_kv(&self, ctx: &ReqCtx, rider: Option<Vec<&RawValue>>) -> Result<Vec<KvOp>, Stop> {
        let ops = kvp::parse_ops(
            &rider_values(rider),
            &ctx.tenant,
            true,
            self.store.max_key_len(),
            kvp::max_value_bytes(),
        )
        .map_err(|e| Stop::Verdict {
            status: e.status,
            reason: e.reason.into(),
            error: e.detail,
            code: None,
        })?;
        check_kv_scope(ctx, &ops)?;
        // D20: a `check` goes to the leader only once every member decodes it
        // (the KV route's own gate, `kv_ops_admitted`). Nothing ran; retryable.
        if let Err(KvFailure::NotYet { reason, detail }) = self.kv_ops_admitted(&ops) {
            return Err(Stop::Verdict {
                status: 503,
                reason,
                error: detail,
                code: None,
            });
        }
        Ok(ops)
    }
}

/// The positions rider, validated here (names, offsets, metadata) and planned
/// inside the same command.
fn txn_positions(ctx: &ReqCtx, rider: Option<Vec<Value>>) -> Result<Vec<PositionOp>, Stop> {
    let ops = parse_position_ops(&rider.unwrap_or_default(), &ctx.tenant)
        .map_err(|e| fail(e.reason, e.detail))?;
    // A position is a consumer group's cursor, set by name: no grant covers
    // it, so a scoped caller cannot set one.
    if ctx.scope.is_some() && !ops.is_empty() {
        return Err(Stop::Error(RsmError::Forbidden {
            code: "scope_denied",
            message: "this credential may not set consumer-group positions".into(),
        }));
    }
    Ok(ops)
}

/// Every queue the bundle names.
fn txn_queues(ops: &[TxnOpIn<'_>], timers: &[TimerOp], framed: &[Framed<'_>]) -> BTreeSet<String> {
    let mut queues = BTreeSet::new();
    for op in ops {
        queues.extend(op.queue.as_deref().map(str::to_string));
        queues.extend(op.items.iter().flatten().map(|it| it.queue.to_string()));
    }
    queues.extend(timers.iter().map(|op| op.queue().to_string()));
    queues.extend(framed.iter().map(|f| f.group.queue.to_string()));
    queues
}

// ---------------------------------------------------------------------------
// The operations, laid out flat
// ---------------------------------------------------------------------------

/// One message of the bundle.
struct TxnPush {
    /// Its ordinal.
    flat: usize,
    message_id: String,
    txn: String,
    queue: String,
    /// The bundle's earlier message with the same transaction id in the same
    /// partition, by its index in [`Flat::pushes`]: this one is not stored.
    follower_of: Option<usize>,
    hash: [u8; 16],
    frame: bytes::Bytes,
}

/// The bundle's messages and acks, each under its flat ordinal.
struct Flat {
    /// The next ordinal.
    next: usize,
    pushes: Vec<TxnPush>,
    /// (queue, partition, transaction id) → its first message.
    seen: HashMap<(String, String, String), usize>,
    /// The messages to store, by (queue, partition).
    groups: indexed_groups::Groups,
    /// Where each binary group's messages lie in `pushes`.
    spans: Vec<Range<usize>>,
    /// Consumer group → its acks.
    acks: BTreeMap<String, Vec<AckFlat>>,
    /// Every ack, for its result: its ordinal, transaction id and status.
    acked: Vec<(usize, String, AckStatus)>,
    /// The leases the body names.
    leases: Vec<String>,
}

impl Flat {
    fn new(required_leases: Option<Vec<String>>) -> Flat {
        Flat {
            next: 0,
            pushes: Vec::new(),
            seen: HashMap::new(),
            groups: indexed_groups::Groups::new(),
            spans: Vec::new(),
            acks: BTreeMap::new(),
            acked: Vec::new(),
            leases: required_leases
                .into_iter()
                .flatten()
                .filter(|l| !l.is_empty())
                .collect(),
        }
    }

    /// The single unambiguous lease the body names: the worker of every ack
    /// without a lease of its own (the JS/Go builders put the pop's leaseId in
    /// `requiredLeases`).
    fn one_lease(&self) -> Option<String> {
        let (first, rest) = self.leases.split_first()?;
        rest.iter().all(|l| l == first).then(|| first.clone())
    }

    /// One [`PushCommand`] per (queue, partition), in the order of `groups`.
    fn push_commands(&self, ctx: &ReqCtx) -> Vec<PushCommand> {
        let command = |(ordinal, g): (usize, &indexed_groups::Group)| {
            let items: Vec<PushItem> = g
                .members
                .iter()
                .map(|&i| PushItem {
                    hash: self.pushes[i].hash,
                    frame: self.pushes[i].frame.clone(),
                })
                .collect();
            // Read here, where the frames were just built, not on the cycle
            // thread.
            let links = Links::of(&items);
            PushCommand {
                request_id: derived_request_id(ctx.request_id, ordinal as u32),
                tenant: ctx.tenant.clone(),
                queue: g.queue.clone(),
                partition: g.partition.clone(),
                items,
                create_cfg: default_queue_config(&g.queue),
                links,
            }
        };
        self.groups.iter().enumerate().map(command).collect()
    }
}

/// A message as its operation, or the binary body, gives it.
struct Message<'a> {
    queue: &'a str,
    partition: Option<&'a str>,
    txn: Option<&'a str>,
    content: Content<'a>,
}

enum Content<'a> {
    /// A JSON operation's: its id is minted here and its frame built here.
    Json {
        payload: &'a [u8],
        trace_id: Option<&'a str>,
        /// The checked block.
        headers: Option<&'a [u8]>,
    },
    /// The client's own frame: used as it is when nothing has to be added to
    /// it, and built here around the client's id otherwise.
    Framed {
        id: [u8; 16],
        frame: bytes::Bytes,
        payload: &'a [u8],
        headers: Option<&'a [u8]>,
    },
    /// A link frame, which goes into the log as it is (a link is never
    /// encrypted and names no producer: it stands for a message that already
    /// has both).
    Link { id: [u8; 16], frame: bytes::Bytes },
}

/// Lays a bundle out. Pushes resolve exactly like `push_impl` (minted id, txn,
/// default partition, intra-bundle same-txn collapse); acks are kept per
/// consumer group for target resolution.
struct Layout<'a> {
    facade: &'a RaftFacade,
    ctx: &'a ReqCtx,
    encrypted: &'a BTreeSet<String>,
    flat: Flat,
}

impl Layout<'_> {
    async fn operations(&mut self, ops: &[TxnOpIn<'_>]) -> Result<(), Stop> {
        for op in ops {
            match op.ty.as_str() {
                "push" => self.push(op)?,
                "link" => self.link(op).await?,
                "ack" => self.ack(op)?,
                "kv" | "timer" | "timers" => {
                    return Err(refuse(
                        "bad_request",
                        "kv and timer operations are TOP-LEVEL arrays of the request \
                         (\"kv\":[...], \"timers\":[...]), never elements of `operations`",
                    ))
                }
                "" => {
                    return Err(refuse(
                        "bad_request",
                        "every transaction operation needs a `type` of push, link or ack",
                    ))
                }
                other => {
                    return Err(refuse(
                        "bad_request",
                        format!(
                            "transaction supports only push, link and ack operations, got \
                             `{other}`; kv and timer operations go in the TOP LEVEL `kv` / \
                             `timers` arrays"
                        ),
                    ))
                }
            }
        }
        Ok(())
    }

    fn push(&mut self, op: &TxnOpIn<'_>) -> Result<(), Stop> {
        let Some(items) = &op.items else {
            let (Some(queue), Some(payload)) = (op.queue.as_deref(), op.payload) else {
                return Err(fail(
                    "bad_request",
                    "a push operation needs queue and payload",
                ));
            };
            let headers = self.headers(op.headers.as_ref())?;
            return self.message(Message {
                queue,
                partition: op.partition.as_deref(),
                txn: op.transaction_id.as_deref(),
                content: Content::Json {
                    payload: payload.get().as_bytes(),
                    trace_id: op.trace_id.as_deref(),
                    headers: headers.as_deref(),
                },
            });
        };
        for it in items {
            let headers = self.headers(it.headers.as_ref())?;
            self.message(Message {
                queue: it.queue.as_ref(),
                partition: it.partition.as_deref(),
                txn: it.transaction_id.as_deref(),
                content: Content::Json {
                    payload: it.payload.get().as_bytes(),
                    trace_id: it.trace_id.as_deref(),
                    headers: headers.as_deref(),
                },
            })?;
        }
        Ok(())
    }

    /// Another message under this queue, by where it is stored.
    async fn link(&mut self, op: &TxnOpIn<'_>) -> Result<(), Stop> {
        let facade = self.facade;
        if !facade.cluster_allows(VERSION_8) {
            return Err(fail(
                "cluster_version",
                "link needs every node on a broker that reads catalogue version 8",
            ));
        }
        let (Some(queue), Some(from)) = (op.queue.as_deref(), op.from.as_ref()) else {
            return Err(fail(
                "bad_request",
                "a link operation needs queue and from {partitionId, offset, transactionId}",
            ));
        };
        let headers = self.headers(op.headers.as_ref())?;
        let src = facade
            .link_source(self.ctx, from)
            .await?
            .map_err(|e| fail(link_reason(&e), e))?;
        // A credential that may write the target forwards only what it may
        // read at the source.
        let ask = Ask::Consume {
            queue: crate::rsm::route::shown_name(&src.queue),
            partition: Some(&src.partition),
            group: from
                .consumer_group
                .as_deref()
                .filter(|g| !g.is_empty())
                .unwrap_or(QUEUE_MODE_GROUP),
        };
        if check_scope(self.ctx, ask).is_err() {
            return Err(fail(
                "scope_denied",
                format!("this credential may not read {}", src.queue),
            ));
        }
        let target = facade.queue_config_of(&self.ctx.tenant, queue).await?;
        if target.is_some_and(|c| c.is_reader()) {
            return Err(fail(
                "reading_queue",
                format!("{queue} reads other queues: link into an ordinary queue"),
            ));
        }
        let frame = pack_frames(&[FrameIn {
            message_id: src.message_id,
            txn: &src.txn,
            trace_id: None,
            producer_sub: None,
            payload: &[],
            encrypted: false,
            headers: headers.as_deref(),
            link: Some(src.link),
        }]);
        self.message(Message {
            queue,
            partition: op.partition.as_deref(),
            txn: Some(&src.txn),
            content: Content::Link {
                id: src.message_id,
                frame: frame.into(),
            },
        })
    }

    fn ack(&mut self, op: &TxnOpIn<'_>) -> Result<(), Stop> {
        let txn = op.transaction_id.clone().unwrap_or_default();
        let group = op
            .consumer_group
            .clone()
            .filter(|g| !g.is_empty())
            .unwrap_or_else(|| QUEUE_MODE_GROUP.to_string());
        let status = ack_status_of(op.status.as_deref());
        let lease = op.lease_id.clone().filter(|l| !l.is_empty());
        let pid = op
            .partition_id
            .as_deref()
            .unwrap_or("")
            .parse::<u64>()
            .map_err(|_| fail("bad_request", "partitionId is not a partition id"))?;
        let flat = &mut self.flat;
        flat.leases.extend(lease.clone());
        flat.acks.entry(group).or_default().push(AckFlat {
            index: flat.next,
            txn: txn.clone(),
            pid,
            worker: lease.unwrap_or_default(),
            status,
            error: op.error.clone(),
        });
        flat.acked.push((flat.next, txn, status));
        flat.next += 1;
        Ok(())
    }

    /// A binary group's messages.
    fn frames(&mut self, f: &Framed<'_>) -> Result<(), Stop> {
        let start = self.flat.pushes.len();
        for m in &f.frames {
            self.message(Message {
                queue: f.group.queue,
                partition: Some(f.group.partition),
                txn: Some(m.txn),
                content: Content::Framed {
                    id: m.id,
                    frame: f.blob.slice(m.at.clone()),
                    payload: m.payload,
                    headers: m.headers,
                },
            })?;
        }
        self.flat.spans.push(start..self.flat.pushes.len());
        Ok(())
    }

    fn headers(&self, headers: Option<&Value>) -> Result<Option<Vec<u8>>, Stop> {
        txn_headers(headers, self.facade).map_err(|e| fail("bad_request", e))
    }

    /// One message, under the next ordinal.
    fn message(&mut self, m: Message<'_>) -> Result<(), Stop> {
        let ctx = self.ctx;
        if txn_too_long(m.txn) {
            return Err(Stop::Error(RsmError::Rejected {
                code: "bad_request".into(),
                message: format!("transactionId exceeds the {MAX_TXN_BYTES}-byte limit"),
            }));
        }
        let id = match &m.content {
            Content::Json { .. } => uuidv7_bytes(),
            Content::Framed { id, .. } | Content::Link { id, .. } => *id,
        };
        let message_id = uuid_bytes_to_string(&id);
        let txn = m.txn.map_or_else(|| message_id.clone(), str::to_string);
        let queue = m.queue;
        let partition = m
            .partition
            .filter(|p| !p.is_empty())
            .unwrap_or("Default")
            .to_string();
        check_message_key_names(&ctx.tenant, queue, None, Some(&partition))?;
        check_scope(
            ctx,
            Ask::Produce {
                queue,
                partition: &partition,
            },
        )?;
        let index = self.flat.pushes.len();
        let key = (queue.to_string(), partition.clone(), txn.clone());
        let follower_of = self.flat.seen.get(&key).copied();
        let frame = match m.content {
            _ if follower_of.is_some() => bytes::Bytes::new(),
            Content::Link { frame, .. } => frame,
            Content::Framed { frame, .. } if self.adds_nothing(queue) => frame,
            Content::Framed {
                payload, headers, ..
            } => self.frame(id, &txn, queue, payload, None, headers),
            Content::Json {
                payload,
                trace_id,
                headers,
            } => self.frame(id, &txn, queue, payload, trace_id, headers),
        };
        let flat = &mut self.flat;
        if follower_of.is_none() {
            flat.seen.insert(key, index);
            flat.groups.push(queue, &partition, index);
        }
        flat.pushes.push(TxnPush {
            flat: flat.next,
            message_id,
            hash: txn_hash128(&txn),
            txn,
            queue: queue.to_string(),
            follower_of,
            frame,
        });
        flat.next += 1;
        Ok(())
    }

    /// Whether a client's frame for `queue` can be stored as it came: no
    /// producer identity to add, not a queue that encrypts.
    fn adds_nothing(&self, queue: &str) -> bool {
        self.ctx.producer_sub.is_none() && !self.encrypted.contains(queue)
    }

    /// The frame of a message for `queue`, its payload encrypted when that
    /// queue encrypts.
    fn frame(
        &self,
        id: [u8; 16],
        txn: &str,
        queue: &str,
        payload: &[u8],
        trace_id: Option<&str>,
        headers: Option<&[u8]>,
    ) -> bytes::Bytes {
        let encrypt = self.encrypted.contains(queue);
        let (payload, encrypted) = self.facade.encode_payload(encrypt, payload, queue);
        pack_frames(&[FrameIn {
            message_id: id,
            txn,
            // Invalid trace ids are deliberately ignored, matching the
            // permissive transaction wire contract.
            trace_id: trace_id.and_then(uuid_string_to_bytes),
            producer_sub: self.ctx.producer_sub.as_deref(),
            payload: &payload,
            encrypted,
            headers,
            link: None,
        }])
        .into()
    }
}

// ---------------------------------------------------------------------------
// A link's source
// ---------------------------------------------------------------------------

/// A `link`'s source, resolved: the address the link frame holds, and the
/// message's id and transaction id, which the link takes.
pub(super) struct LinkSource {
    pub(super) link: crate::frames::LinkRef,
    pub(super) message_id: [u8; 16],
    pub(super) txn: String,
    /// The source's queue and partition names, for the caller's scope.
    pub(super) queue: String,
    pub(super) partition: String,
}

impl RaftFacade {
    /// [`resolve_link_source`] on the blocking pool. A message this node does
    /// not have may be one it has not applied yet (pushed or popped through
    /// another node): it applies what the cluster committed until now, and
    /// looks once more. Until 2026-12-23 it did not, and rolled the bundle
    /// back as `source_gone`, which is what a deleted message answers.
    pub(super) async fn link_source(
        &self,
        ctx: &ReqCtx,
        from: &LinkFromIn,
    ) -> Result<Result<LinkSource, String>, RsmError> {
        let found = self.link_source_here(ctx, from).await?;
        if !matches!(&found, Err(e) if link_reason(e) == "source_gone") {
            return Ok(found);
        }
        self.linearizable(ctx).await?;
        self.link_source_here(ctx, from).await
    }

    async fn link_source_here(
        &self,
        ctx: &ReqCtx,
        from: &LinkFromIn,
    ) -> Result<Result<LinkSource, String>, RsmError> {
        let (store, reader) = (self.store.clone(), self.reader.clone());
        let (tenant, from) = (ctx.tenant.clone(), from.clone());
        tokio::task::spawn_blocking(move || resolve_link_source(&store, &reader, &tenant, &from))
            .await
            .map_err(|e| RsmError::Internal(format!("link source task: {e}")))
    }
}

/// Resolve a `link` source on the store and the queue log: a partition of
/// this tenant, an offset still retained, a frame whose transaction id is the
/// one named. A link to a link points at what that link points at.
fn resolve_link_source(
    store: &HeedStore,
    qlog: &QLogReader,
    tenant: &str,
    from: &LinkFromIn,
) -> Result<LinkSource, String> {
    let pid: u64 = match (&from.partition_id, &from.queue, &from.partition) {
        (Some(id), _, _) => id
            .parse()
            .map_err(|_| "from.partitionId is not a partition id (a pop's partitionId; or give queue and partition)".to_string())?,
        (None, Some(q), Some(p)) => store
            .read(|r| r.pid_of(tenant, q, p))
            .map_err(|e| format!("link source read: {e}"))?
            .ok_or_else(|| format!("source_gone: no partition {p} in {q}"))?,
        _ => return Err("from needs partitionId, or queue and partition".into()),
    };
    let part = store
        .read(|r| r.partition(pid))
        .map_err(|e| format!("link source read: {e}"))?
        .filter(|p| p.tenant == tenant)
        .ok_or_else(|| format!("source_gone: no partition {pid}"))?;
    if from.offset < part.log_start || (from.offset as i64) > part.last_offset {
        return Err(format!(
            "source_gone: offset {} of {} is not retained",
            from.offset, part.queue
        ));
    }
    let qid = QLogReader::queue_id_of(tenant, &part.queue);
    let rec = qlog
        .read_owned(qid, pid, from.offset)
        .map_err(|e| format!("link source read: {e}"))?
        .ok_or_else(|| {
            format!(
                "source_gone: offset {} of {} is not readable",
                from.offset, part.queue
            )
        })?;
    let frames = unpack_frames_ref(&rec.payload).ok_or("link source: a record does not decode")?;
    let f = frames
        .get((from.offset - rec.base_offset) as usize)
        .ok_or("link source: the offset is not in its record")?;
    if f.txn != from.transaction_id {
        return Err(format!(
            "source_mismatch: offset {} holds transaction {:?}, not {:?}",
            from.offset, f.txn, from.transaction_id
        ));
    }
    let link = match f.link {
        Some(l) => l,
        None => crate::frames::LinkRef {
            qid,
            pid,
            offset: from.offset,
        },
    };
    Ok(LinkSource {
        link,
        message_id: f.message_id,
        txn: f.txn.to_string(),
        queue: part.queue.clone(),
        partition: part.partition.clone(),
    })
}

/// The reason of a refused link source: the word its error starts with.
pub(super) fn link_reason(error: &str) -> &'static str {
    ["source_gone", "source_mismatch"]
        .into_iter()
        .find(|r| error.starts_with(r))
        .unwrap_or("bad_request")
}

// ---------------------------------------------------------------------------
// The command
// ---------------------------------------------------------------------------

impl RaftFacade {
    /// The client's compressed bytes as a partition's stored form, as a
    /// framed push does it: when the group is the whole of what this bundle
    /// appends to its partition, in order, and its frames go into the log
    /// exactly as they came (no producer identity, not a queue that
    /// encrypts, no transaction id twice). Anything else is compressed here
    /// as before.
    fn txn_stored_forms(
        &self,
        ctx: &mut ReqCtx,
        framed: &[Framed<'_>],
        flat: &Flat,
        encrypted: &BTreeSet<String>,
    ) {
        if framed.is_empty() || ctx.producer_sub.is_some() || codec::level() <= 0 {
            return;
        }
        let whole = |span: &Range<usize>| {
            !span.is_empty()
                && flat.groups.iter().any(|g| {
                    g.members.len() == span.len() && g.members.iter().copied().eq(span.clone())
                })
        };
        let as_sent = framed
            .iter()
            .zip(&flat.spans)
            .filter(|(f, span)| whole(span) && !encrypted.contains(f.group.queue))
            .map(|(f, _)| f);
        if self.early_codec() {
            for f in as_sent {
                codec::preseed(f.blob, f.group.z.to_vec());
            }
        } else if self.offload && *FORWARD_STORED_FORMS {
            // Another node leads: the stored forms travel beside the
            // forwarded command, and the leader files them the same way.
            let forms: Vec<StoredForm> = as_sent
                .map(|f| StoredForm {
                    key: codec::early_key(f.blob),
                    raw_len: f.blob.len() as u32,
                    z: bytes::Bytes::copy_from_slice(f.group.z),
                })
                .collect();
            if !forms.is_empty() {
                ctx.stored_forms = Some(Arc::new(forms));
            }
        }
    }

    /// The bundle's acks, one target per (pid, group, worker).
    async fn txn_ack_targets(&self, ctx: &ReqCtx, flat: &mut Flat) -> Result<Vec<AckTarget>, Stop> {
        let mut targets = Vec::new();
        // A step's finish writes the rows its prepare's engine computed for
        // its acks (`planner/cross.rs`): they are not resolved again (their
        // leases are the step's since its prepare, released by this finish).
        if matches!(ctx.cross, Some(CrossRole::Finish { .. })) {
            return Ok(targets);
        }
        let lease = flat.one_lease();
        for (group, mut acks) in std::mem::take(&mut flat.acks) {
            if let Some(lease) = &lease {
                for a in acks.iter_mut().filter(|a| a.worker.is_empty()) {
                    a.worker = lease.clone();
                }
            }
            let resolved = self.resolve_acks(ctx, &group, acks).await?;
            let (found, _per_item, bad) = resolved.map_err(RsmError::Internal)?;
            if let Some(denied) = scope_denial(&bad) {
                return Err(denied.into());
            }
            if let Some(b) = bad.first() {
                return Err(refused_ack(&b.why, b.unknown));
            }
            targets.extend(found);
        }
        Ok(targets)
    }

    /// One group's part of a step across namespaces (`planner/cross.rs`): the
    /// transaction travels inside the step's own command. A prepare is
    /// answered with its vote; a finish goes on as a transaction does, unless
    /// there was nothing left to finish. `kv_at`: the first ordinal of its KV
    /// results ([`Riders`]).
    #[allow(clippy::too_many_arguments)]
    async fn txn_part(
        &self,
        ctx: &ReqCtx,
        role: CrossRole,
        cmd: &TxnCommand,
        kv_at: usize,
        raw: &[u8],
        body: &TxnBody<'_>,
        txn_id: &str,
    ) -> Result<Reply, Stop> {
        let acked: Vec<Pid> = cmd.acks.iter().map(|t| t.pid).collect();
        let bytes = postcard::to_allocvec(cmd)
            .map_err(|e| RsmError::Internal(format!("a step's part: {e}")))?;
        let submit = |op: CatalogOp| {
            let step = Command::Catalog(CatalogCommand {
                request_id: ctx.request_id,
                tenant: ctx.tenant.clone(),
                op,
            });
            self.submit(ctx, step)
        };
        match role {
            CrossRole::Prepare {
                step,
                deadline_us,
                groups,
                decider,
            } => {
                // Store JSON parts verbatim (wire-compatible with older nodes)
                // and non-UTF-8 / binary parts as lossless
                // `"b64:<standard-base64>"` so the resolver can replay binary
                // cross-steps without U+FFFD corruption.
                let body = match std::str::from_utf8(raw) {
                    Ok(json) if body.binary.is_none() => json.to_string(),
                    _ => {
                        use base64::Engine as _;
                        format!(
                            "b64:{}",
                            base64::engine::general_purpose::STANDARD.encode(raw)
                        )
                    }
                };
                let vote = match submit(CatalogOp::CrossPrepare {
                    step,
                    body,
                    cmd: bytes,
                    deadline_us,
                    groups,
                    decider,
                })
                .await?
                {
                    Reply::Done { .. } => json!({"vote": "yes"}),
                    Reply::Refused(r) if !r.retryable => {
                        self.unless_gone(ctx, &r.code, acked).await?;
                        let mut vote = json!({
                            "vote": "no",
                            "reason": r.code,
                            "error": r.message,
                        });
                        // What one sub-cluster answers the whole transaction
                        // for this, its index this part's.
                        match r.cause.as_deref() {
                            Some(NoCause::Refused { code, message }) => {
                                vote["answer"] = verdict(txn_id, code, message, None);
                            }
                            Some(NoCause::Lost(f)) => {
                                vote["answer"] = kv_precondition(txn_id, &cmd.kv, f, kv_at);
                                let op = cmd.kv.get(f.index as usize);
                                vote["kvKey"] = json!([
                                    op.map_or("", KvOp::ns),
                                    op.and_then(KvOp::key).unwrap_or(""),
                                ]);
                            }
                            None => {}
                        }
                        vote
                    }
                    other => return Err(reply_error(other).into()),
                };
                Err(Stop::Answer(TxnOut {
                    status: 200,
                    committed: false,
                    body: vote.to_string(),
                }))
            }
            CrossRole::Finish { step, commit } => {
                let finish = CatalogOp::CrossFinish {
                    step,
                    commit,
                    cmd: bytes,
                };
                match submit(finish).await? {
                    // Nothing was prepared here, or it finished already.
                    Reply::Done {
                        outcome: Outcome::Empty,
                        ..
                    } => Err(Stop::Answer(TxnOut {
                        status: 200,
                        committed: commit,
                        body: json!({
                            "transactionId": txn_id,
                            "success": commit,
                            "finished": true,
                            "results": [],
                        })
                        .to_string(),
                    })),
                    other => Ok(other),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The answer
// ---------------------------------------------------------------------------

/// The first ordinal of each rider's results: they follow the operations' (the
/// SQL wire's layout: operations keep their indices, the riders append).
#[derive(Clone, Copy)]
struct Riders {
    kv: usize,
    timers: usize,
    positions: usize,
    /// One past the last result.
    end: usize,
}

impl Riders {
    fn after(operations: usize, kv: usize, timers: usize, positions: usize) -> Riders {
        let timers_at = operations + kv;
        let positions_at = timers_at + timers;
        Riders {
            kv: operations,
            timers: timers_at,
            positions: positions_at,
            end: positions_at + positions,
        }
    }
}

/// The body of a bundle that wrote nothing ([`Stop::Verdict`]).
fn verdict(txn_id: &str, reason: &str, error: &str, code: Option<&str>) -> Value {
    let mut body = json!({
        "transactionId": txn_id,
        "success": false,
        "reason": reason,
        "error": error,
        "results": [],
    });
    if let Some(code) = code {
        body["code"] = json!(code);
    }
    body
}

/// A lost `required` KV precondition rolled the whole bundle back: 024's
/// precondition body (failedIndex in the FLAT space, kvReason, version,
/// value), HTTP 200.
fn kv_precondition(txn_id: &str, ops: &[KvOp], failed: &KvPrecondition, kv_at: usize) -> Value {
    let mut body = json!({
        "transactionId": txn_id,
        "success": false,
        "reason": "kv_precondition",
        "error": "QKV a required KV precondition failed; the transaction rolled back",
        "results": [],
        "ok": false,
    });
    let detail = kvp::precondition_detail(ops, failed);
    if let Ok(v) = serde_json::from_str::<Value>(&detail) {
        let field = |k: &str| v.get(k).cloned().unwrap_or(Value::Null);
        body["failedIndex"] = v
            .get("index")
            .and_then(Value::as_u64)
            .map_or(Value::Null, |n| Value::from(kv_at + n as usize));
        body["kvReason"] = field("reason");
        body["version"] = field("version");
        body["value"] = field("value");
    }
    body
}

/// The results of a KV rider that reads: rendered by apply at the
/// transaction's own position, never read off this node's state as it is now:
/// that can hold a later command's write (Jepsen W32, G1c). Registered ids are
/// unique (minted here per call, D6).
async fn txn_kv_reads(
    ctx: &ReqCtx,
    registered: Option<&crate::rsm::kv_reads::Registration>,
) -> Result<Vec<Value>, RsmError> {
    let Some(reg) = registered else {
        return Err(RsmError::Internal(
            "txn kv read: the transaction's id was already registered".into(),
        ));
    };
    match super::kv::rendered(reg, ctx).await {
        Some(answer) => answer.map_err(|e| RsmError::Internal(format!("txn kv render: {e}"))),
        // Committed, but its answer is gone: the outcome is unknown to the
        // client, never answered from later state.
        None => Err(RsmError::Timeout),
    }
}

impl RaftFacade {
    /// The results of a KV rider without a read: the verdicts alone (024 §6.4).
    async fn txn_kv_verdicts(
        &self,
        ctx: &ReqCtx,
        ops: Vec<KvOp>,
        verdicts: &[KvOpOutcome],
    ) -> Result<Vec<Value>, RsmError> {
        let store = self.store.clone();
        let tenant = ctx.tenant.clone();
        let verdicts = verdicts.to_vec();
        let now = wall_micros();
        tokio::task::spawn_blocking(move || {
            store.read(|r| kvp::render_call(r, &tenant, &ops, &verdicts, now))
        })
        .await
        .map_err(|e| RsmError::Internal(format!("txn kv render: {e}")))?
        .map_err(|e| RsmError::Internal(format!("txn kv render: {e}")))
    }
}

/// Whether the `k`th message of push group `g` was stored.
fn created(out: &TxnOutcome, g: usize, k: usize) -> bool {
    let verdict = out.pushes.get(g).and_then(|o| o.items.get(k));
    matches!(verdict, Some(PushVerdict::Created { .. }))
}

/// Dashboard counters (data.rs ≈6090): one transaction, and one per distinct
/// queue it pushed to; its DLQ filings. And per queue what it stored and
/// settled, which a push or an ack call would have counted: without them a
/// pipeline that acks and forwards in one transaction shows pops never acked
/// upstream and acks never pushed downstream.
fn count_txn(ctx: &ReqCtx, flat: &Flat, out: &TxnOutcome, settled: &[(String, u64, u64)]) {
    use std::sync::atomic::Ordering::Relaxed;
    let Some(m) = crate::metrics::global() else {
        return;
    };
    m.transactions.fetch_add(1, Relaxed);
    let queues: BTreeSet<&str> = flat.pushes.iter().map(|p| p.queue.as_str()).collect();
    for queue in queues {
        m.per_queue.add_transaction(&ctx.tenant, queue);
    }
    for (g, group) in flat.groups.iter().enumerate() {
        let stored = (0..group.members.len()).filter(|&k| created(out, g, k));
        m.per_queue
            .add_pushed(&ctx.tenant, &group.queue, stored.count() as u64);
    }
    for (queue, ok, failed) in settled {
        m.per_queue.add_settled(&ctx.tenant, queue, *ok, *failed);
    }
    let dead = flat.acked.iter().filter(|(_, _, s)| *s == AckStatus::Dlq);
    let dead = dead.count() as u64;
    if dead > 0 {
        m.dlq_moved.fetch_add(dead, Relaxed);
    }
}

/// The answer to a bundle that committed: one result per flat ordinal, the SQL
/// wire's shapes. With `short` (the binary body's flag) the pushes' and the
/// acks' results are counted, not rendered: the client built the messages and
/// their ids itself, and a committed bundle settled every ack.
fn txn_answer(
    txn_id: &str,
    short: bool,
    flat: &Flat,
    at: Riders,
    out: &TxnOutcome,
    kv: Vec<Value>,
) -> TxnOut {
    let mut results = vec![Value::Null; at.end];
    let mut stored = 0usize;
    for (g, group) in flat.groups.iter().enumerate() {
        for (k, &i) in group.members.iter().enumerate() {
            let created = created(out, g, k);
            stored += created as usize;
            if !short {
                results[flat.pushes[i].flat] = push_result(&flat.pushes[i], created);
            }
        }
    }
    if !short {
        for p in &flat.pushes {
            if let Some(first) = p.follower_of {
                results[p.flat] = json!({
                    "index": p.flat,
                    "type": "push",
                    "success": true,
                    "transactionId": p.txn,
                    "messageId": flat.pushes[first].message_id,
                    "queueName": p.queue,
                    "duplicate": true,
                });
            }
        }
        for (i, txn, status) in &flat.acked {
            results[*i] = json!({
                "index": i,
                "type": "ack",
                "success": true,
                "transactionId": txn,
                "error": Value::Null,
                "dlq": *status == AckStatus::Dlq,
            });
        }
    }
    for (i, v) in kv.into_iter().enumerate() {
        results[at.kv + i] = rider_result("kv", i, at.kv + i, v);
    }
    for (i, v) in out.timers.iter().enumerate() {
        if let Some(slot) = results.get_mut(at.timers + i) {
            *slot = rider_result("timer", i, at.timers + i, v.clone());
        }
    }
    for index in at.positions..at.end {
        results[index] = json!({
            "index": index,
            "opIndex": index - at.positions,
            "type": "position",
            "success": true,
        });
    }
    let body = if short {
        results.retain(|r| !r.is_null());
        json!({
            "transactionId": txn_id,
            "success": true,
            "results": results,
            "pushed": stored,
            "duplicate": flat.pushes.len() - stored,
            "acked": flat.acked.len(),
        })
    } else {
        json!({
            "transactionId": txn_id,
            "success": true,
            "results": results,
        })
    };
    TxnOut {
        status: 200,
        committed: true,
        body: body.to_string(),
    }
}

/// A message's result. A committed bundle's only duplicate is a link the
/// partition already held: done, as asked.
fn push_result(p: &TxnPush, created: bool) -> Value {
    let link = crate::frames::all_links(&p.frame);
    let mut r = json!({
        "index": p.flat,
        "type": if link { "link" } else { "push" },
        "success": created || link,
        "transactionId": p.txn,
        "messageId": p.message_id,
        "queueName": p.queue,
    });
    if link && !created {
        r["duplicate"] = Value::Bool(true);
    }
    r
}

/// A rider's result as its own route renders it, under its place in the rider
/// and in the whole answer.
fn rider_result(kind: &str, op_index: usize, index: usize, v: Value) -> Value {
    let mut obj = match v {
        Value::Object(m) => m,
        other => serde_json::Map::from_iter([("result".to_string(), other)]),
    };
    obj.insert("opIndex".into(), Value::from(op_index));
    obj.insert("index".into(), Value::from(index));
    obj.insert("type".into(), Value::from(kind));
    Value::Object(obj)
}
