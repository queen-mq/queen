//! A raft group this node does not run (PLAN_NAMESPACES.md phase 2).
//!
//! With `QUEEN_GROUP_MEMBERS` a raft group runs on its own nodes: a node opens
//! only the groups it is a member of. It still answers every call for every
//! group: for a group it does not run, the router holds a [`RemoteGroup`],
//! which sends the call to a member of the group, on that member's Raft port
//! for the group (`/raft/v1/call`, with the cluster's token). There the
//! member's facade of the group answers it ([`serve`]) as it answers its own
//! clients: it plans what it leads, and forwards to its leader what it does
//! not.
//!
//! # The wire
//!
//! One postcard frame each way: [`Request`] (the call, with the parts of the
//! request context that travel) and [`Answer`]. Values the facades carry as
//! JSON (KV ops, timer ops and their results) travel as JSON text inside it.
//!
//! # A call that gets no answer
//!
//! The request id travels with the call, so a call sent again — to the same
//! member or another — is the same command to the group's leader, which
//! answers a repeat of a logged one from its record (I6). A member that could
//! not be reached is skipped for the next. The one exception is what the
//! consumption engine serves from memory and must not run twice — an ack
//! (`Command::runs_once`): one whose answer was lost is in doubt
//! (`outcome_unknown`), as it is for a node's own forward to its leader.
//!
//! The calls after it ask the member that gave no answer last (`asking.rs`).
//!
//! # A long answer
//!
//! A sub-cluster's part of a dashboard read can be megabytes long. Both nodes
//! pay for it from their answers budget: the member until its frame is sent
//! ([`serve`]), the node that asks before it reads any of it ([`part_room`]).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::membudget::{ByteBudget, Permit};
use crate::rsm::dashboard::gather;
use crate::rsm::facade::*;
use crate::rsm::lives::Lives;
use crate::rsm::replicator::raft::rpc_client::{self, Fail, HttpClient, Read};

use super::asking::Asking;

/// The member route that answers a call of its group.
pub(crate) const CALL_ROUTE: &str = "/raft/v1/call";

/// Beyond a call's own deadline: how long the caller waits for the member's
/// answer to come back (a long-poll pop is held there for its whole budget).
const SLACK: Duration = Duration::from_secs(2);

/// How long a silent member that is said to lead has for a small question
/// ([`RemoteGroup::led_by`]). One that runs and leads answers it at once.
const ASK_AGAIN: Duration = Duration::from_secs(1);

// ---------------------------------------------------------------------------
// The wire
// ---------------------------------------------------------------------------

/// The request context's parts that travel.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct WireCtx {
    tenant: String,
    request_id: [u8; 16],
    deadline_ms: u64,
    producer_sub: Option<String>,
    pop_frames: bool,
    push_refusals: bool,
    fetch_max_bytes: Option<usize>,
    /// `queen_protocol::scope::Scope`, as its header encodes it.
    scope: Option<String>,
    cross: Option<CrossRole>,
}

impl WireCtx {
    fn of(ctx: &ReqCtx) -> WireCtx {
        WireCtx {
            tenant: ctx.tenant.clone(),
            request_id: ctx.request_id,
            deadline_ms: ctx.deadline.remaining().as_millis() as u64,
            producer_sub: ctx.producer_sub.clone(),
            pop_frames: ctx.pop_frames,
            push_refusals: ctx.push_refusals,
            fetch_max_bytes: ctx.fetch_max_bytes,
            scope: ctx.scope.as_ref().map(|s| s.encode()),
            cross: ctx.cross.clone(),
        }
    }

    fn ctx(&self) -> Result<ReqCtx, String> {
        let mut ctx = ReqCtx::new(
            self.tenant.clone(),
            Deadline::after(Duration::from_millis(self.deadline_ms)),
        );
        ctx.request_id = self.request_id;
        ctx.producer_sub = self.producer_sub.clone();
        ctx.pop_frames = self.pop_frames;
        ctx.push_refusals = self.push_refusals;
        ctx.fetch_max_bytes = self.fetch_max_bytes;
        ctx.cross = self.cross.clone();
        ctx.scope = match &self.scope {
            Some(s) => Some(Arc::new(queen_protocol::scope::Scope::decode(
                s.as_bytes(),
            )?)),
            None => None,
        };
        Ok(ctx)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct WirePopOptions {
    max_parts: u32,
    lease_seconds: i32,
    subscription_mode: String,
    subscription_from_us: Option<i64>,
    subscription_from_now: bool,
    conflate: bool,
    conflate_requested: Option<bool>,
    auto_parts: bool,
    auto_batch: bool,
    where_filter: Option<String>,
}

impl WirePopOptions {
    fn of(o: &PopOptions) -> WirePopOptions {
        WirePopOptions {
            max_parts: o.max_parts,
            lease_seconds: o.lease_seconds,
            subscription_mode: o.subscription_mode.clone(),
            subscription_from_us: o.subscription_from_us,
            subscription_from_now: o.subscription_from_now,
            conflate: o.conflate,
            conflate_requested: o.conflate_requested,
            auto_parts: o.auto_parts,
            auto_batch: o.auto_batch,
            where_filter: o.where_filter.clone(),
        }
    }

    fn options(&self) -> PopOptions {
        PopOptions {
            max_parts: self.max_parts,
            lease_seconds: self.lease_seconds,
            subscription_mode: self.subscription_mode.clone(),
            subscription_from_us: self.subscription_from_us,
            subscription_from_now: self.subscription_from_now,
            conflate: self.conflate,
            conflate_requested: self.conflate_requested,
            auto_parts: self.auto_parts,
            auto_batch: self.auto_batch,
            where_filter: self.where_filter.clone(),
        }
    }
}

/// One call of a group's facade.
#[derive(Serialize, Deserialize, Debug, Clone)]
enum Call {
    Push {
        #[serde(with = "serde_bytes")]
        raw: Vec<u8>,
    },
    PushRecords {
        #[allow(clippy::type_complexity)]
        items: Vec<(
            String,
            String,
            serde_bytes::ByteBuf,
            Option<String>,
            Vec<(String, String)>,
        )>,
    },
    FetchRecords {
        entries: Vec<(String, String, u64, usize)>,
        max_wait_ms: u64,
        min_bytes: usize,
        log: bool,
    },
    PartitionsChanged {
        asks: Vec<(String, Option<i64>, Option<String>, usize)>,
    },
    PopWildcard {
        queue: String,
        group: Option<String>,
        batch: u32,
        auto_ack: bool,
        wait: bool,
        timeout_ms: u64,
        options: WirePopOptions,
    },
    PopPinned {
        queue: String,
        partition: String,
        group: Option<String>,
        batch: u32,
        auto_ack: bool,
        wait: bool,
        timeout_ms: u64,
        options: WirePopOptions,
    },
    PopDiscover {
        namespace: String,
        task: String,
        group: Option<String>,
        batch: u32,
        auto_ack: bool,
        wait: bool,
        timeout_ms: u64,
        options: WirePopOptions,
    },
    Ack {
        queue: Option<String>,
        group: String,
        #[serde(with = "serde_bytes")]
        raw: Vec<u8>,
    },
    Renew {
        lease_id: String,
        seconds: i64,
    },
    Transaction {
        #[serde(with = "serde_bytes")]
        raw: Vec<u8>,
    },
    DlqHead {
        queue: String,
        group: String,
    },
    HasPending {
        queue: String,
        group: Option<String>,
    },
    Depth {
        queue: String,
        group: Option<String>,
    },
    /// `ops`: the JSON array, as text.
    Kv {
        ops: String,
        raw: bool,
    },
    KvList {
        namespace: String,
        prefix: String,
        after: Option<String>,
        limit: Option<i64>,
        keys_only: bool,
        include_expired: bool,
    },
    KvNamespaces,
    TimersApply {
        ops: String,
        producer_sub: Option<String>,
    },
    TimerPeek {
        queue: String,
        timer_key: String,
    },
    TimersList {
        queue: String,
        after: Option<String>,
        limit: i32,
    },
    TimersCount {
        queue: String,
        prefix: String,
    },
    TimersListAll {
        per_queue: i32,
    },
    Api {
        method: String,
        path: String,
        query: Option<String>,
        #[serde(with = "serde_bytes")]
        body: Vec<u8>,
    },
    /// The catalog's rows, as JSON text of a
    /// [`crate::rsm::planner::catalog::CatalogOp`].
    CatalogChange {
        op: String,
    },
    /// A namespace move's call (`crate::rsm::moving::MoveReq`, postcard).
    Moving {
        #[serde(with = "serde_bytes")]
        req: Vec<u8>,
    },
    /// A call to the catalog group (`crate::rsm::catalog::ClusterReq`, as
    /// JSON text: its rows carry free JSON).
    Cluster {
        req: String,
    },
    RaftMembership,
    /// A `MembershipChange`, as JSON text.
    ChangeMembership {
        change: String,
    },
    /// What the tenant holds in the group, counted up to these limits
    /// ([`KvCaps`]).
    KvUsage {
        rows: Option<i64>,
        bytes: Option<i64>,
        timers: Option<i64>,
    },
    /// Whether the group has each of these partitions
    /// ([`Rsm::partitions_at`]). A member of an older build cannot read this
    /// call, and the next one is asked.
    PartitionsAt {
        pids: Vec<u64>,
    },
    /// What the member says of these connectors
    /// ([`Rsm::connector_statuses`]). As with [`Call::PartitionsAt`], a member
    /// of an older build cannot read it.
    ConnectorStatuses {
        names: Vec<String>,
    },
}

impl Call {
    /// Whether a second run of this call could answer differently from the
    /// first: the consumption engine serves an ack from memory, and no
    /// request-id record answers its repeat (`Command::runs_once`).
    fn runs_once(&self) -> bool {
        matches!(self, Call::Ack { .. })
    }
}

#[derive(Serialize, Deserialize, Debug)]
struct Request {
    ctx: WireCtx,
    call: Call,
}

/// What follows a [`Request`] in its frame. A member of an older build reads
/// the request and leaves the rest; a frame that ends with the request has
/// the defaults.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
struct More {
    /// [`ReqCtx::placed_here`].
    placed_here: bool,
}

/// The frame of `call` for a member.
fn frame_of(ctx: &ReqCtx, call: Call) -> Result<Vec<u8>, String> {
    let request = Request {
        ctx: WireCtx::of(ctx),
        call,
    };
    let more = More {
        placed_here: ctx.placed_here,
    };
    encode(&(request, more))
}

/// The call and its context off a frame.
fn read_frame(frame: &[u8]) -> Result<(ReqCtx, Call), String> {
    let (req, rest) =
        postcard::take_from_bytes::<Request>(frame).map_err(|e| format!("decode: {e}"))?;
    let more: More = match rest.is_empty() {
        true => More::default(),
        false => decode(rest)?,
    };
    let mut ctx = req.ctx.ctx()?;
    ctx.placed_here = more.placed_here;
    Ok((ctx, req.call))
}

#[derive(Serialize, Deserialize, Debug, Clone)]
enum WireErr {
    Unsupported,
    Retry(Option<String>),
    NoLeader,
    NameTooLong(String, usize, usize),
    StorageFull,
    Overloaded(u64),
    Timeout,
    InDoubt,
    Standby,
    Rejected(String, String),
    Forbidden(String, String),
    Internal(String),
}

/// A `&'static str` the wire carried as text: one of `known`, else `other`.
fn interned(s: &str, known: &[&'static str], other: &'static str) -> &'static str {
    known.iter().copied().find(|k| *k == s).unwrap_or(other)
}

impl WireErr {
    fn of(e: &RsmError) -> WireErr {
        match e {
            RsmError::Unsupported => WireErr::Unsupported,
            RsmError::Retry { leader_hint } => WireErr::Retry(leader_hint.clone()),
            RsmError::NoLeader => WireErr::NoLeader,
            RsmError::NameTooLong { field, len, limit } => {
                WireErr::NameTooLong(field.to_string(), *len, *limit)
            }
            RsmError::StorageFull => WireErr::StorageFull,
            RsmError::Overloaded { retry_after_s } => WireErr::Overloaded(*retry_after_s),
            RsmError::Timeout => WireErr::Timeout,
            RsmError::InDoubt => WireErr::InDoubt,
            RsmError::Standby => WireErr::Standby,
            RsmError::Rejected { code, message } => {
                WireErr::Rejected(code.clone(), message.clone())
            }
            RsmError::Forbidden { code, message } => {
                WireErr::Forbidden(code.to_string(), message.clone())
            }
            RsmError::Internal(m) => WireErr::Internal(m.clone()),
        }
    }

    fn error(self) -> RsmError {
        match self {
            WireErr::Unsupported => RsmError::Unsupported,
            WireErr::Retry(h) => RsmError::Retry { leader_hint: h },
            WireErr::NoLeader => RsmError::NoLeader,
            WireErr::NameTooLong(field, len, limit) => RsmError::NameTooLong {
                field: interned(
                    &field,
                    &[
                        "queue",
                        "partition",
                        "consumerGroup",
                        "group",
                        "namespace",
                        "key",
                        "task",
                    ],
                    "name",
                ),
                len,
                limit,
            },
            WireErr::StorageFull => RsmError::StorageFull,
            WireErr::Overloaded(s) => RsmError::Overloaded { retry_after_s: s },
            WireErr::Timeout => RsmError::Timeout,
            WireErr::InDoubt => RsmError::InDoubt,
            WireErr::Standby => RsmError::Standby,
            WireErr::Rejected(code, message) => RsmError::Rejected { code, message },
            WireErr::Forbidden(code, message) => RsmError::Forbidden {
                code: interned(&code, &["scope_denied"], "forbidden"),
                message,
            },
            WireErr::Internal(m) => RsmError::Internal(m),
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
enum WireKvErr {
    Invalid(u16, String, String),
    Precondition(String),
    NotYet(String, String),
    Rsm(WireErr),
}

impl WireKvErr {
    fn of(e: &KvFailure) -> WireKvErr {
        match e {
            KvFailure::Invalid {
                status,
                reason,
                detail,
            } => WireKvErr::Invalid(*status, reason.clone(), detail.clone()),
            KvFailure::Precondition { detail } => WireKvErr::Precondition(detail.clone()),
            KvFailure::NotYet { reason, detail } => {
                WireKvErr::NotYet(reason.clone(), detail.clone())
            }
            KvFailure::Rsm(e) => WireKvErr::Rsm(WireErr::of(e)),
        }
    }

    fn failure(self) -> KvFailure {
        match self {
            WireKvErr::Invalid(status, reason, detail) => KvFailure::Invalid {
                status,
                reason,
                detail,
            },
            WireKvErr::Precondition(detail) => KvFailure::Precondition { detail },
            WireKvErr::NotYet(reason, detail) => KvFailure::NotYet { reason, detail },
            WireKvErr::Rsm(e) => KvFailure::Rsm(e.error()),
        }
    }
}

const RECORD_ERRORS: [&str; 3] = [
    "OFFSET_OUT_OF_RANGE",
    "UNKNOWN_TOPIC_OR_PARTITION",
    "BAD_CURSOR",
];

#[derive(Serialize, Deserialize, Debug)]
struct WireRecord {
    offset: u64,
    created_at_us: i64,
    #[serde(with = "serde_bytes")]
    payload: Vec<u8>,
    txn: Option<String>,
    headers: Option<serde_bytes::ByteBuf>,
}

#[derive(Serialize, Deserialize, Debug)]
struct WireFetched {
    records: Vec<WireRecord>,
    high_watermark: u64,
    log_start_offset: u64,
    error: Option<String>,
}

impl WireFetched {
    fn of(f: RecordsFetched) -> WireFetched {
        WireFetched {
            records: f
                .records
                .into_iter()
                .map(|r| WireRecord {
                    offset: r.offset,
                    created_at_us: r.created_at_us,
                    payload: r.payload.to_vec(),
                    txn: r.txn,
                    headers: r.headers.map(|h| serde_bytes::ByteBuf::from(h.to_vec())),
                })
                .collect(),
            high_watermark: f.high_watermark,
            log_start_offset: f.log_start_offset,
            error: f.error.map(str::to_string),
        }
    }

    fn fetched(self) -> RecordsFetched {
        RecordsFetched {
            records: self
                .records
                .into_iter()
                .map(|r| RecordRead {
                    offset: r.offset,
                    created_at_us: r.created_at_us,
                    payload: bytes::Bytes::from(r.payload),
                    txn: r.txn,
                    headers: r.headers.map(|h| bytes::Bytes::from(h.into_vec())),
                })
                .collect(),
            high_watermark: self.high_watermark,
            log_start_offset: self.log_start_offset,
            error: self
                .error
                .map(|e| interned(&e, &RECORD_ERRORS, "UNKNOWN_TOPIC_OR_PARTITION")),
        }
    }
}

/// One partitions-changed entry on the wire: its partitions (name, id, last
/// offset, log start, last write), its next cursor, its error.
type WireChanged = (
    Vec<(String, String, i64, u64, i64)>,
    Option<String>,
    Option<String>,
);

/// The answer of a call.
#[derive(Serialize, Deserialize, Debug)]
enum Answer {
    Err(WireErr),
    KvErr(WireKvErr),
    Body(String),
    Pushed(Vec<(String, Option<u64>)>),
    Records {
        entries: Vec<WireFetched>,
        waited: bool,
        no_room_ms: Option<u64>,
    },
    Changed {
        safe_time_us: i64,
        entries: Vec<WireChanged>,
    },
    Pop {
        body: String,
        empty: bool,
        conflation: bool,
        conflation_conflict: bool,
        filtered: bool,
        frames: Option<serde_bytes::ByteBuf>,
    },
    DlqHead(Option<String>),
    Pending(bool),
    Depth(i64),
    Txn {
        status: u16,
        body: String,
        committed: bool,
    },
    /// JSON array text.
    Results(String),
    Api {
        status: u16,
        body: String,
        /// [`ApiOut::lives`], which follows the answer in its frame
        /// ([`frame_of_answer`]).
        #[serde(skip)]
        lives: Option<Vec<Lives>>,
        /// [`ApiOut::permit`], on the node that answers.
        #[serde(skip)]
        permit: Option<Arc<Permit>>,
    },
    Done,
    /// A namespace move's answer (`crate::rsm::moving::MoveOut`, postcard).
    Moving(serde_bytes::ByteBuf),
    /// The catalog's answer (`crate::rsm::catalog::ClusterOut`, JSON text).
    Cluster(String),
    /// [`KvUsage`].
    KvUsage {
        rows: i64,
        bytes: i64,
        timers: i64,
        took_us: u64,
    },
    /// One for each partition asked, in the order asked.
    PartitionsAt(Vec<PartitionAt>),
    /// One for each connector asked, in the order asked: a JSON array, as
    /// text, with `null` for one the member does not have.
    ConnectorStatuses(String),
}

fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, String> {
    postcard::to_allocvec(v).map_err(|e| format!("encode: {e}"))
}

fn decode<T: for<'de> Deserialize<'de>>(b: &[u8]) -> Result<T, String> {
    postcard::from_bytes(b).map_err(|e| format!("decode: {e}"))
}

// ---------------------------------------------------------------------------
// The member's side
// ---------------------------------------------------------------------------

/// Answer one call of `group` (this node's facade of it): what
/// `/raft/v1/call` runs. `Err`: a frame this build cannot read. What pays for a
/// long answer pays for its frame too, until that is sent.
pub(crate) async fn serve(group: &dyn Rsm, frame: &[u8]) -> Result<bytes::Bytes, String> {
    let (ctx, call) = read_frame(frame)?;
    let mut answer = run(group, ctx, call).await;
    let permit = match &mut answer {
        Answer::Api { permit, .. } => permit.take().and_then(Arc::into_inner),
        _ => None,
    };
    let frame = frame_of_answer(&answer)?;
    drop(answer);
    Ok(match permit {
        Some(mut permit) => {
            permit.shrink_to(frame.capacity());
            crate::membudget::charged(frame, permit)
        }
        None => frame.into(),
    })
}

/// The frame of `answer`. What is newer than the answer itself follows it: a
/// node of an older build reads the answer and leaves the rest.
fn frame_of_answer(answer: &Answer) -> Result<Vec<u8>, String> {
    match answer {
        Answer::Api {
            lives: Some(lives), ..
        } => encode(&(answer, lives)),
        _ => encode(answer),
    }
}

/// The answer off a frame.
fn read_answer(frame: &[u8]) -> Result<Answer, String> {
    let (mut answer, rest) =
        postcard::take_from_bytes::<Answer>(frame).map_err(|e| format!("decode: {e}"))?;
    if let (Answer::Api { lives, .. }, false) = (&mut answer, rest.is_empty()) {
        *lives = Some(decode(rest)?);
    }
    Ok(answer)
}

fn values(text: &str) -> Result<Vec<serde_json::Value>, String> {
    serde_json::from_str(text).map_err(|e| format!("json: {e}"))
}

async fn run(g: &dyn Rsm, ctx: ReqCtx, call: Call) -> Answer {
    let err = |e: RsmError| Answer::Err(WireErr::of(&e));
    let pop_answer = |out: Result<PopOut, RsmError>| match out {
        Ok(o) => Answer::Pop {
            body: o.body,
            empty: o.empty,
            conflation: o.conflation,
            conflation_conflict: o.conflation_conflict,
            filtered: o.filtered,
            frames: o.frames.map(serde_bytes::ByteBuf::from),
        },
        Err(e) => err(e),
    };
    match call {
        Call::Push { raw } => match g.push(ctx, PushReq { raw }).await {
            Ok(o) => Answer::Body(o.body),
            Err(e) => err(e),
        },
        Call::PushRecords { items } => {
            let items = items
                .into_iter()
                .map(|(queue, partition, payload, txn, headers)| RecordPush {
                    queue,
                    partition,
                    payload: payload.into_vec(),
                    txn,
                    headers,
                })
                .collect();
            match g.push_records(ctx, items).await {
                Ok(v) => Answer::Pushed(
                    v.into_iter()
                        .map(|p| (p.status.to_string(), p.offset))
                        .collect(),
                ),
                Err(e) => err(e),
            }
        }
        Call::FetchRecords {
            entries,
            max_wait_ms,
            min_bytes,
            log,
        } => {
            let entries: Vec<RecordFetch> = entries
                .into_iter()
                .map(|(queue, partition, offset, max_bytes)| RecordFetch {
                    queue,
                    partition,
                    offset,
                    max_bytes,
                })
                .collect();
            if log {
                match g.fetch_log(ctx, entries, max_wait_ms, min_bytes).await {
                    Ok(v) => Answer::Records {
                        entries: v.into_iter().map(WireFetched::of).collect(),
                        waited: false,
                        no_room_ms: None,
                    },
                    Err(e) => err(e),
                }
            } else {
                if !g.leads(&ctx.tenant) {
                    return err(RsmError::Retry { leader_hint: None });
                }
                match g.fetch_records(ctx, entries, max_wait_ms, min_bytes).await {
                    // The member's answers budget is held while the answer is
                    // encoded, and given back once it is on its way.
                    Ok(held) => Answer::Records {
                        entries: held.entries.into_iter().map(WireFetched::of).collect(),
                        waited: held.waited,
                        no_room_ms: held.no_room.map(|d| d.as_millis() as u64),
                    },
                    Err(e) => err(e),
                }
            }
        }
        Call::PartitionsChanged { asks } => {
            let asks = asks
                .into_iter()
                .map(|(queue, since_us, after, limit)| ChangedAsk {
                    queue,
                    since_us,
                    after,
                    limit,
                })
                .collect();
            match g.partitions_changed(ctx, asks).await {
                Ok(c) => Answer::Changed {
                    safe_time_us: c.safe_time_us,
                    entries: c
                        .entries
                        .into_iter()
                        .map(|a| {
                            (
                                a.partitions
                                    .into_iter()
                                    .map(|p| {
                                        (
                                            p.name,
                                            p.id,
                                            p.last_offset,
                                            p.log_start,
                                            p.last_write_at_us,
                                        )
                                    })
                                    .collect(),
                                a.next,
                                a.error.map(str::to_string),
                            )
                        })
                        .collect(),
                },
                Err(e) => err(e),
            }
        }
        Call::PopWildcard {
            queue,
            group,
            batch,
            auto_ack,
            wait,
            timeout_ms,
            options,
        } => pop_answer(
            g.pop_wildcard(
                ctx,
                PopReq {
                    queue,
                    group,
                    batch,
                    auto_ack,
                    wait,
                    timeout_ms,
                    options: options.options(),
                },
            )
            .await,
        ),
        Call::PopPinned {
            queue,
            partition,
            group,
            batch,
            auto_ack,
            wait,
            timeout_ms,
            options,
        } => pop_answer(
            g.pop_pinned(
                ctx,
                PopPinnedReq {
                    queue,
                    partition,
                    group,
                    batch,
                    auto_ack,
                    wait,
                    timeout_ms,
                    options: options.options(),
                },
            )
            .await,
        ),
        Call::PopDiscover {
            namespace,
            task,
            group,
            batch,
            auto_ack,
            wait,
            timeout_ms,
            options,
        } => pop_answer(
            g.pop_discover(
                ctx,
                PopDiscoverReq {
                    namespace,
                    task,
                    group,
                    batch,
                    auto_ack,
                    wait,
                    timeout_ms,
                    options: options.options(),
                },
            )
            .await,
        ),
        Call::Ack { queue, group, raw } => match g.ack(ctx, AckReq { queue, group, raw }).await {
            Ok(o) => Answer::Body(o.body),
            Err(e) => err(e),
        },
        Call::Renew { lease_id, seconds } => {
            match g.renew(ctx, RenewReq { lease_id, seconds }).await {
                Ok(o) => Answer::Body(o.body),
                Err(e) => err(e),
            }
        }
        Call::Transaction { raw } => match g.transaction(ctx, TxnReq { raw }).await {
            Ok(o) => Answer::Txn {
                status: o.status,
                body: o.body,
                committed: o.committed,
            },
            Err(e) => err(e),
        },
        Call::DlqHead { queue, group } => {
            match g.dlq_head(ctx, DlqHeadReq { queue, group }).await {
                Ok(o) => Answer::DlqHead(o.body),
                Err(e) => err(e),
            }
        }
        Call::HasPending { queue, group } => {
            match g.has_pending(ctx, PendingReq { queue, group }).await {
                Ok(b) => Answer::Pending(b),
                Err(e) => err(e),
            }
        }
        Call::Depth { queue, group } => match g.depth(ctx, DepthReq { queue, group }).await {
            Ok(o) => Answer::Depth(o.pending),
            Err(e) => err(e),
        },
        Call::Kv { ops, raw } => {
            let ops = match values(&ops) {
                Ok(v) => v,
                Err(e) => return err(RsmError::Internal(e)),
            };
            let out = if raw {
                g.kv_raw(ctx, KvReq { ops }).await
            } else {
                g.kv(ctx, KvReq { ops }).await
            };
            match out {
                Ok(o) => Answer::Results(serde_json::Value::Array(o.results).to_string()),
                Err(e) => Answer::KvErr(WireKvErr::of(&e)),
            }
        }
        Call::KvList {
            namespace,
            prefix,
            after,
            limit,
            keys_only,
            include_expired,
        } => {
            let req = KvListReq {
                namespace,
                prefix,
                after,
                limit,
                keys_only,
                include_expired,
            };
            match g.kv_list(ctx, req).await {
                Ok(s) => Answer::Body(s),
                Err(e) => Answer::KvErr(WireKvErr::of(&e)),
            }
        }
        Call::KvNamespaces => match g.kv_namespaces(ctx).await {
            Ok(s) => Answer::Body(s),
            Err(e) => Answer::KvErr(WireKvErr::of(&e)),
        },
        Call::TimersApply { ops, producer_sub } => {
            let ops = match values(&ops) {
                Ok(v) => v,
                Err(e) => return err(RsmError::Internal(e)),
            };
            match g.timers_apply(ctx, TimersReq { ops, producer_sub }).await {
                Ok(o) => Answer::Results(serde_json::Value::Array(o.results).to_string()),
                Err(e) => err(e),
            }
        }
        Call::TimerPeek { queue, timer_key } => {
            match g.timer_peek(ctx, TimerPeekReq { queue, timer_key }).await {
                Ok(o) => Answer::Body(o.body),
                Err(e) => err(e),
            }
        }
        Call::TimersList {
            queue,
            after,
            limit,
        } => {
            match g
                .timers_list(
                    ctx,
                    TimersListReq {
                        queue,
                        after,
                        limit,
                    },
                )
                .await
            {
                Ok(o) => Answer::Body(o.body),
                Err(e) => err(e),
            }
        }
        Call::TimersCount { queue, prefix } => {
            match g.timers_count(ctx, TimersCountReq { queue, prefix }).await {
                Ok(o) => Answer::Body(o.body),
                Err(e) => err(e),
            }
        }
        Call::TimersListAll { per_queue } => {
            match g.timers_list_all(ctx, TimersAllReq { per_queue }).await {
                Ok(o) => Answer::Body(o.body),
                Err(e) => err(e),
            }
        }
        Call::Api {
            method,
            path,
            query,
            body,
        } => {
            let req = ApiReq {
                method,
                path,
                query,
                body,
            };
            // The node that asked waits no longer than this: nor does the walk.
            let ctx = ReqCtx {
                part_of_list: super::nsroute::is_list_read(&req),
                ..ctx
            };
            match g.api(ctx, req).await {
                Ok(o) => Answer::Api {
                    status: o.status,
                    body: o.body,
                    lives: o.lives,
                    permit: o.permit,
                },
                Err(e) => err(e),
            }
        }
        Call::Cluster { req } => {
            let req: crate::rsm::catalog::ClusterReq = match serde_json::from_str(&req) {
                Ok(r) => r,
                Err(e) => return err(RsmError::Internal(format!("catalog call: {e}"))),
            };
            match g.cluster(ctx, req).await {
                Ok(out) => match serde_json::to_string(&out) {
                    Ok(b) => Answer::Cluster(b),
                    Err(e) => err(RsmError::Internal(e.to_string())),
                },
                Err(e) => err(e),
            }
        }
        Call::Moving { req } => {
            let req: crate::rsm::moving::MoveReq = match decode(&req) {
                Ok(r) => r,
                Err(e) => return err(RsmError::Internal(format!("move call: {e}"))),
            };
            match g.moving(ctx, req).await {
                Ok(out) => match encode(&out) {
                    Ok(b) => Answer::Moving(serde_bytes::ByteBuf::from(b)),
                    Err(e) => err(RsmError::Internal(e)),
                },
                Err(e) => err(e),
            }
        }
        Call::CatalogChange { op } => {
            let op: crate::rsm::planner::catalog::CatalogOp = match serde_json::from_str(&op) {
                Ok(op) => op,
                Err(e) => return err(RsmError::Internal(format!("catalog op: {e}"))),
            };
            match g.catalog_change(ctx, op).await {
                Ok(()) => Answer::Done,
                Err(e) => err(e),
            }
        }
        Call::ChangeMembership { change } => {
            let change: crate::rsm::replicator::MembershipChange =
                match serde_json::from_str(&change) {
                    Ok(c) => c,
                    Err(e) => return err(RsmError::Internal(format!("membership change: {e}"))),
                };
            match g.raft_change_membership(ctx, change).await {
                Ok(o) => Answer::Api {
                    status: o.status,
                    body: o.body,
                    lives: o.lives,
                    permit: o.permit,
                },
                Err(e) => err(e),
            }
        }
        Call::RaftMembership => match g.raft_membership(ctx).await {
            Ok(o) => Answer::Api {
                status: o.status,
                body: o.body,
                lives: o.lives,
                permit: o.permit,
            },
            Err(e) => err(e),
        },
        Call::KvUsage {
            rows,
            bytes,
            timers,
        } => {
            let caps = KvCaps {
                rows,
                bytes,
                timers,
            };
            match g.kv_usage(ctx, caps).await {
                Ok(u) => Answer::KvUsage {
                    rows: u.rows,
                    bytes: u.bytes,
                    timers: u.timers,
                    took_us: u.took.as_micros() as u64,
                },
                Err(e) => err(e),
            }
        }
        Call::PartitionsAt { pids } => match g.partitions_at(ctx, pids).await {
            Ok(at) => Answer::PartitionsAt(at),
            Err(e) => err(e),
        },
        Call::ConnectorStatuses { names } => match g.connector_statuses(ctx, names).await {
            Ok(said) => Answer::ConnectorStatuses(serde_json::json!(said).to_string()),
            Err(e) => err(e),
        },
    }
}

// ---------------------------------------------------------------------------
// The caller's side
// ---------------------------------------------------------------------------

/// A raft group this node does not run: every call is sent to a member of
/// it, on the member's Raft port for the group (its base port, under
/// `/g/<group>`, when it runs its groups there: `replicator::raft::shared_port`).
pub struct RemoteGroup {
    group: usize,
    /// The members' Raft addresses for this group (`host:port + group`).
    members: Vec<String>,
    token: Option<String>,
    client: HttpClient,
    /// Which of the members a call asks first, by what the calls before it
    /// showed of them.
    asking: Asking,
}

impl RemoteGroup {
    /// With no member, a group number whose nodes this node has not learned
    /// (yet: its copy of the catalog loads at boot, a sub-cluster's nodes
    /// appear with their first reports): every call answers retry, and
    /// nothing is sent.
    pub fn new(group: usize, members: Vec<String>, token: Option<String>) -> RemoteGroup {
        RemoteGroup {
            group,
            asking: Asking::new(members.len()),
            members,
            token,
            client: rpc_client::http_client(),
        }
    }

    /// The member addresses this handle sends to.
    pub fn members(&self) -> &[String] {
        &self.members
    }

    /// The catalog's reports say that the member at `addr` leads the group:
    /// calls begin with it. They may still name a node that has stopped. So one
    /// that is silent is asked a small question here, and is the first only once
    /// it has answered: no client's call waits for it.
    pub(super) async fn led_by(&self, addr: &str) {
        let Some(i) = self.members.iter().position(|m| m == addr) else {
            return;
        };
        self.asking.start_with(i);
        if !self.asking.is_silent(i) {
            return;
        }
        let ctx = ReqCtx::new(crate::rsm::catalog::TENANT, Deadline::after(ASK_AGAIN));
        let Ok(frame) = frame_of(&ctx, Call::RaftMembership) else {
            return;
        };
        let call = self.ask(i, frame.into(), ctx.deadline, None);
        let _ = tokio::time::timeout(ASK_AGAIN, call).await;
    }

    /// Send a call's frame to member `i`: its answer, and what came of it noted
    /// for the calls after it. `budget`: what pays for the answer
    /// ([`part_room`]).
    async fn ask(
        &self,
        i: usize,
        frame: bytes::Bytes,
        deadline: Deadline,
        budget: Option<&ByteBudget>,
    ) -> Result<Read<Option<Permit>, RsmError>, Fail> {
        // Before the first wait: a caller that gives up ends the call there.
        let asked = self.asking.begin(i);
        let (addr, token) = (&self.members[i], self.token.as_deref());
        let url = rpc_client::url(addr, self.group, CALL_ROUTE, token).await;
        let ttl = deadline.remaining() + SLACK;
        const FRAME: &str = "application/octet-stream";
        let (client, body) = (&self.client, axum::body::Body::from(frame));
        let answer = match budget {
            None => rpc_client::post(client, &url, token, FRAME, body, ttl)
                .await
                .map(|answer| Read::Whole(answer, None)),
            Some(budget) => {
                let room = |declared| part_room(budget, declared);
                rpc_client::post_with_room(client, &url, token, FRAME, body, ttl, room).await
            }
        };
        match &answer {
            Ok(_) => asked.answered(),
            Err(_) => rpc_client::refresh(addr, self.group, token),
        }
        answer
    }

    /// Send `call` to a member, and to the next when that one was not reached,
    /// gave no answer or says that it does not lead: each once at most, in the
    /// order of [`Asking`].
    async fn send(&self, ctx: &ReqCtx, call: Call) -> Result<Answer, RsmError> {
        let (answer, _) = self.send_paid(ctx, call, None).await?;
        Ok(answer)
    }

    /// [`RemoteGroup::send`] for an answer that `budget` pays for, and what it
    /// took of it.
    async fn send_paid(
        &self,
        ctx: &ReqCtx,
        call: Call,
        budget: Option<&ByteBudget>,
    ) -> Result<(Answer, Option<Permit>), RsmError> {
        let runs_once = call.runs_once();
        let frame = frame_of(ctx, call).map_err(RsmError::Internal)?;
        let frame = bytes::Bytes::from(frame);
        if self.members.is_empty() {
            tracing::debug!(target: "rsm", sub_cluster = self.group, "groups: no node of this sub-cluster is known here yet: retry");
            return Err(RsmError::Retry { leader_hint: None });
        }
        let mut last = String::new();
        let mut passed_over = false;
        for i in self.asking.order() {
            if ctx.deadline.expired() {
                return Err(RsmError::Timeout);
            }
            match self.ask(i, frame.clone(), ctx.deadline, budget).await {
                // The member did its part, and another one's would be as long.
                Ok(Read::NoRoom(e)) => return Err(e),
                Ok(Read::Longer) => {
                    return Err(RsmError::Internal(format!(
                        "member {} did not say how long its answer is, and it is too long",
                        self.members[i]
                    )))
                }
                Ok(Read::Whole(answer, permit)) => {
                    let answer = read_answer(&answer).map_err(RsmError::Internal)?;
                    // A member that does not lead says so before anything
                    // runs: the next member is asked.
                    if let Answer::Err(WireErr::Retry(_) | WireErr::NoLeader) = &answer {
                        last = format!("member {} does not lead", self.members[i]);
                        passed_over = true;
                        continue;
                    }
                    // It took what another could not: the next call begins here.
                    if passed_over {
                        self.asking.start_with(i);
                    }
                    return Ok((answer, permit));
                }
                // Not reached: nothing ran there.
                Err(Fail::Unreachable(m)) => last = m,
                // Reached, and no answer: a repeat is the same command to
                // the leader (its request id), except what runs once.
                Err(Fail::Network(m)) => {
                    if runs_once {
                        return Err(RsmError::InDoubt);
                    }
                    last = m;
                }
            }
        }
        tracing::debug!(target: "rsm", group = self.group, error = %last, "remote group: no member answered");
        Err(RsmError::Retry { leader_hint: None })
    }

    async fn body(&self, ctx: &ReqCtx, call: Call) -> Result<String, RsmError> {
        match self.send(ctx, call).await? {
            Answer::Body(b) => Ok(b),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }

    async fn pop(&self, ctx: &ReqCtx, call: Call) -> Result<PopOut, RsmError> {
        match self.send(ctx, call).await? {
            Answer::Pop {
                body,
                empty,
                conflation,
                conflation_conflict,
                filtered,
                frames,
            } => Ok(PopOut {
                body,
                empty,
                conflation,
                conflation_conflict,
                filtered,
                frames: frames.map(serde_bytes::ByteBuf::into_vec),
                permit: None,
                stream: None,
            }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }

    async fn kv_call(&self, ctx: &ReqCtx, call: Call) -> Result<Answer, KvFailure> {
        match self.send(ctx, call).await {
            Ok(Answer::KvErr(e)) => Err(e.failure()),
            Ok(Answer::Err(e)) => Err(KvFailure::Rsm(e.error())),
            Ok(a) => Ok(a),
            Err(e) => Err(KvFailure::Rsm(e)),
        }
    }
}

/// Room at this node for a member's part of a dashboard read, before any of it
/// is read, and the most bytes to read. It is in memory twice: as its frame and
/// its text, then as its text and in the whole answer. A member that does not
/// say how long its answer is (each one does) may send an eighth of the budget.
fn part_room(
    budget: &ByteBudget,
    declared: Option<u64>,
) -> Result<(Option<Permit>, usize), RsmError> {
    let len = declared.unwrap_or(budget.cap_bytes() / 8);
    let permit = gather::more_room(budget, 0, len.saturating_mul(2))?;
    Ok((permit, usize::try_from(len).unwrap_or(usize::MAX)))
}

fn unexpected(a: &Answer) -> RsmError {
    RsmError::Internal(format!("remote group: an answer of another call: {a:?}"))
}

fn results(text: &str) -> Result<Vec<serde_json::Value>, RsmError> {
    serde_json::from_str(text).map_err(|e| RsmError::Internal(format!("results: {e}")))
}

#[async_trait]
impl Rsm for RemoteGroup {
    async fn push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        let body = self.body(&ctx, Call::Push { raw: req.raw }).await?;
        Ok(PushOut { body })
    }
    async fn push_records(
        &self,
        ctx: ReqCtx,
        items: Vec<RecordPush>,
    ) -> Result<Vec<RecordPushed>, RsmError> {
        let call = Call::PushRecords {
            items: items
                .into_iter()
                .map(|r| {
                    (
                        r.queue,
                        r.partition,
                        serde_bytes::ByteBuf::from(r.payload),
                        r.txn,
                        r.headers,
                    )
                })
                .collect(),
        };
        match self.send(&ctx, call).await? {
            Answer::Pushed(v) => Ok(v
                .into_iter()
                .map(|(status, offset)| RecordPushed {
                    status: interned(&status, &["queued", "duplicate", "error"], "error"),
                    offset,
                })
                .collect()),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn fetch_records(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<RecordsHeld, RsmError> {
        let call = Call::FetchRecords {
            entries: entries
                .into_iter()
                .map(|e| (e.queue, e.partition, e.offset, e.max_bytes))
                .collect(),
            max_wait_ms,
            min_bytes,
            log: false,
        };
        match self.send(&ctx, call).await? {
            Answer::Records {
                entries,
                waited,
                no_room_ms,
            } => Ok(RecordsHeld {
                entries: entries.into_iter().map(WireFetched::fetched).collect(),
                held: None,
                waited,
                no_room: no_room_ms.map(Duration::from_millis),
            }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn fetch_log(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<Vec<RecordsFetched>, RsmError> {
        let call = Call::FetchRecords {
            entries: entries
                .into_iter()
                .map(|e| (e.queue, e.partition, e.offset, e.max_bytes))
                .collect(),
            max_wait_ms,
            min_bytes,
            log: true,
        };
        match self.send(&ctx, call).await? {
            Answer::Records { entries, .. } => {
                Ok(entries.into_iter().map(WireFetched::fetched).collect())
            }
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn partitions_changed(
        &self,
        ctx: ReqCtx,
        asks: Vec<ChangedAsk>,
    ) -> Result<PartitionsChanged, RsmError> {
        let call = Call::PartitionsChanged {
            asks: asks
                .into_iter()
                .map(|a| (a.queue, a.since_us, a.after, a.limit))
                .collect(),
        };
        match self.send(&ctx, call).await? {
            Answer::Changed {
                safe_time_us,
                entries,
            } => Ok(PartitionsChanged {
                safe_time_us,
                entries: entries
                    .into_iter()
                    .map(|(parts, next, error)| ChangedAnswer {
                        partitions: parts
                            .into_iter()
                            .map(|(name, id, last_offset, log_start, last_write_at_us)| {
                                ChangedPartition {
                                    name,
                                    id,
                                    last_offset,
                                    log_start,
                                    last_write_at_us,
                                }
                            })
                            .collect(),
                        next,
                        error: error
                            .map(|e| interned(&e, &RECORD_ERRORS, "UNKNOWN_TOPIC_OR_PARTITION")),
                    })
                    .collect(),
            }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn pop_wildcard(&self, ctx: ReqCtx, req: PopReq) -> Result<PopOut, RsmError> {
        let call = Call::PopWildcard {
            queue: req.queue,
            group: req.group,
            batch: req.batch,
            auto_ack: req.auto_ack,
            wait: req.wait,
            timeout_ms: req.timeout_ms,
            options: WirePopOptions::of(&req.options),
        };
        self.pop(&ctx, call).await
    }
    async fn pop_pinned(&self, ctx: ReqCtx, req: PopPinnedReq) -> Result<PopOut, RsmError> {
        let call = Call::PopPinned {
            queue: req.queue,
            partition: req.partition,
            group: req.group,
            batch: req.batch,
            auto_ack: req.auto_ack,
            wait: req.wait,
            timeout_ms: req.timeout_ms,
            options: WirePopOptions::of(&req.options),
        };
        self.pop(&ctx, call).await
    }
    async fn pop_discover(&self, ctx: ReqCtx, req: PopDiscoverReq) -> Result<PopOut, RsmError> {
        let call = Call::PopDiscover {
            namespace: req.namespace,
            task: req.task,
            group: req.group,
            batch: req.batch,
            auto_ack: req.auto_ack,
            wait: req.wait,
            timeout_ms: req.timeout_ms,
            options: WirePopOptions::of(&req.options),
        };
        self.pop(&ctx, call).await
    }
    async fn ack(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError> {
        let body = self
            .body(
                &ctx,
                Call::Ack {
                    queue: req.queue,
                    group: req.group,
                    raw: req.raw,
                },
            )
            .await?;
        Ok(AckOut { body })
    }
    async fn renew(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError> {
        let body = self
            .body(
                &ctx,
                Call::Renew {
                    lease_id: req.lease_id,
                    seconds: req.seconds,
                },
            )
            .await?;
        Ok(RenewOut { body })
    }
    async fn transaction(&self, ctx: ReqCtx, req: TxnReq) -> Result<TxnOut, RsmError> {
        match self.send(&ctx, Call::Transaction { raw: req.raw }).await? {
            Answer::Txn {
                status,
                body,
                committed,
            } => Ok(TxnOut {
                status,
                body,
                committed,
            }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn dlq_head(&self, ctx: ReqCtx, req: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        match self
            .send(
                &ctx,
                Call::DlqHead {
                    queue: req.queue,
                    group: req.group,
                },
            )
            .await?
        {
            Answer::DlqHead(body) => Ok(DlqHeadOut { body }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn has_pending(&self, ctx: ReqCtx, req: PendingReq) -> Result<bool, RsmError> {
        match self
            .send(
                &ctx,
                Call::HasPending {
                    queue: req.queue,
                    group: req.group,
                },
            )
            .await?
        {
            Answer::Pending(b) => Ok(b),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn depth(&self, ctx: ReqCtx, req: DepthReq) -> Result<DepthOut, RsmError> {
        match self
            .send(
                &ctx,
                Call::Depth {
                    queue: req.queue,
                    group: req.group,
                },
            )
            .await?
        {
            Answer::Depth(pending) => Ok(DepthOut { pending }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn kv(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        let ops = serde_json::Value::Array(req.ops).to_string();
        match self.kv_call(&ctx, Call::Kv { ops, raw: false }).await? {
            Answer::Results(r) => Ok(KvOut {
                results: results(&r).map_err(KvFailure::Rsm)?,
            }),
            other => Err(KvFailure::Rsm(unexpected(&other))),
        }
    }
    /// Plain values: a raw value is spliced into the HTTP answer with a
    /// token of the process that read it (`planner::kv::to_json_spliced`),
    /// which this node's splicer does not know.
    async fn kv_raw(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        let ops = serde_json::Value::Array(req.ops).to_string();
        match self.kv_call(&ctx, Call::Kv { ops, raw: false }).await? {
            Answer::Results(r) => Ok(KvOut {
                results: results(&r).map_err(KvFailure::Rsm)?,
            }),
            other => Err(KvFailure::Rsm(unexpected(&other))),
        }
    }
    async fn kv_list(&self, ctx: ReqCtx, req: KvListReq) -> Result<String, KvFailure> {
        let call = Call::KvList {
            namespace: req.namespace,
            prefix: req.prefix,
            after: req.after,
            limit: req.limit,
            keys_only: req.keys_only,
            include_expired: req.include_expired,
        };
        match self.kv_call(&ctx, call).await? {
            Answer::Body(b) => Ok(b),
            other => Err(KvFailure::Rsm(unexpected(&other))),
        }
    }
    async fn kv_namespaces(&self, ctx: ReqCtx) -> Result<String, KvFailure> {
        match self.kv_call(&ctx, Call::KvNamespaces).await? {
            Answer::Body(b) => Ok(b),
            other => Err(KvFailure::Rsm(unexpected(&other))),
        }
    }
    async fn kv_usage(&self, ctx: ReqCtx, caps: KvCaps) -> Result<KvUsage, RsmError> {
        let call = Call::KvUsage {
            rows: caps.rows,
            bytes: caps.bytes,
            timers: caps.timers,
        };
        match self.send(&ctx, call).await? {
            Answer::KvUsage {
                rows,
                bytes,
                timers,
                took_us,
            } => Ok(KvUsage {
                rows,
                bytes,
                timers,
                took: Duration::from_micros(took_us),
            }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn cluster(
        &self,
        ctx: ReqCtx,
        req: crate::rsm::catalog::ClusterReq,
    ) -> Result<crate::rsm::catalog::ClusterOut, RsmError> {
        let req = serde_json::to_string(&req).map_err(|e| RsmError::Internal(e.to_string()))?;
        match self.send(&ctx, Call::Cluster { req }).await? {
            Answer::Cluster(b) => {
                serde_json::from_str(&b).map_err(|e| RsmError::Internal(e.to_string()))
            }
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }

    async fn moving(
        &self,
        ctx: ReqCtx,
        req: crate::rsm::moving::MoveReq,
    ) -> Result<crate::rsm::moving::MoveOut, RsmError> {
        let req = encode(&req).map_err(RsmError::Internal)?;
        match self.send(&ctx, Call::Moving { req }).await? {
            Answer::Moving(b) => decode(&b).map_err(RsmError::Internal),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn partitions_at(
        &self,
        ctx: ReqCtx,
        pids: Vec<u64>,
    ) -> Result<Vec<PartitionAt>, RsmError> {
        match self.send(&ctx, Call::PartitionsAt { pids }).await? {
            Answer::PartitionsAt(at) => Ok(at),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn connector_statuses(
        &self,
        ctx: ReqCtx,
        names: Vec<String>,
    ) -> Result<Vec<Option<serde_json::Value>>, RsmError> {
        match self.send(&ctx, Call::ConnectorStatuses { names }).await? {
            Answer::ConnectorStatuses(said) => serde_json::from_str(&said)
                .map_err(|e| RsmError::Internal(format!("connector statuses: {e}"))),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn catalog_change(
        &self,
        ctx: ReqCtx,
        op: crate::rsm::planner::catalog::CatalogOp,
    ) -> Result<(), RsmError> {
        let op = serde_json::to_string(&op).map_err(|e| RsmError::Internal(e.to_string()))?;
        match self.send(&ctx, Call::CatalogChange { op }).await? {
            Answer::Done => Ok(()),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn timers_apply(&self, ctx: ReqCtx, req: TimersReq) -> Result<TimersOut, RsmError> {
        let call = Call::TimersApply {
            ops: serde_json::Value::Array(req.ops).to_string(),
            producer_sub: req.producer_sub,
        };
        match self.send(&ctx, call).await? {
            Answer::Results(r) => Ok(TimersOut {
                results: results(&r)?,
            }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn timer_peek(&self, ctx: ReqCtx, req: TimerPeekReq) -> Result<TimerReadOut, RsmError> {
        let body = self
            .body(
                &ctx,
                Call::TimerPeek {
                    queue: req.queue,
                    timer_key: req.timer_key,
                },
            )
            .await?;
        Ok(TimerReadOut { body })
    }
    async fn timers_list(&self, ctx: ReqCtx, req: TimersListReq) -> Result<TimerReadOut, RsmError> {
        let body = self
            .body(
                &ctx,
                Call::TimersList {
                    queue: req.queue,
                    after: req.after,
                    limit: req.limit,
                },
            )
            .await?;
        Ok(TimerReadOut { body })
    }
    async fn timers_count(
        &self,
        ctx: ReqCtx,
        req: TimersCountReq,
    ) -> Result<TimerReadOut, RsmError> {
        let body = self
            .body(
                &ctx,
                Call::TimersCount {
                    queue: req.queue,
                    prefix: req.prefix,
                },
            )
            .await?;
        Ok(TimerReadOut { body })
    }
    async fn timers_list_all(
        &self,
        ctx: ReqCtx,
        req: TimersAllReq,
    ) -> Result<TimerReadOut, RsmError> {
        let body = self
            .body(
                &ctx,
                Call::TimersListAll {
                    per_queue: req.per_queue,
                },
            )
            .await?;
        Ok(TimerReadOut { body })
    }
    async fn api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let budget =
            super::nsroute::is_dashboard_read(&req).then(|| answer_permit::budget_of(&ctx));
        let call = Call::Api {
            method: req.method,
            path: req.path,
            query: req.query,
            body: req.body,
        };
        let (answer, permit) = self.send_paid(&ctx, call, budget.as_ref()).await?;
        match answer {
            Answer::Api {
                status,
                body,
                lives,
                ..
            } => Ok(ApiOut {
                lives,
                permit: permit.map(Arc::new),
                ..ApiOut::json(status, body)
            }),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    async fn raft_membership(&self, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        match self.send(&ctx, Call::RaftMembership).await? {
            Answer::Api { status, body, .. } => Ok(ApiOut::json(status, body)),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }
    /// Changed by a member, on the group's leader.
    async fn raft_change_membership(
        &self,
        ctx: ReqCtx,
        change: crate::rsm::replicator::MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        let change =
            serde_json::to_string(&change).map_err(|e| RsmError::Internal(e.to_string()))?;
        match self.send(&ctx, Call::ChangeMembership { change }).await? {
            Answer::Api { status, body, .. } => Ok(ApiOut::json(status, body)),
            Answer::Err(e) => Err(e.error()),
            other => Err(unexpected(&other)),
        }
    }

    fn bootstrap(&self) -> RsmBootstrap {
        RsmBootstrap::default()
    }
    fn route(&self) -> Route {
        Route::Local
    }
    /// A group this node does not run says nothing of this node's health:
    /// its members answer for it.
    fn health(&self) -> RaftHealth {
        RaftHealth {
            role: "remote".into(),
            leader_known: true,
            term: 0,
            applied: 0,
            commit: 0,
            lag_ms: 0,
            quorum_ack_ms: None,
            storage_ready: true,
            apply: None,
            cluster_version: None,
            kinds: None,
            link: None,
        }
    }
    fn leads(&self, _tenant: &str) -> bool {
        false
    }
    fn leader_node(&self, _tenant: &str) -> Option<u64> {
        None
    }
    fn feed_followers(&self, _tenant: &str) -> Vec<String> {
        Vec::new()
    }
    fn dlq_depth_by_queue(&self) -> Vec<(String, String, i64)> {
        Vec::new()
    }
    fn prometheus(&self) -> String {
        String::new()
    }
    fn notifier(&self) -> Option<&Arc<crate::notify::Notifier>> {
        None
    }
    fn cluster_id(&self) -> Option<String> {
        None
    }
    async fn hand_off_leadership(&self, _wait: Duration) {}
}

/// A member that takes a call and never answers.
#[cfg(all(test, feature = "server"))]
mod silent;

/// A member whose answer is long.
#[cfg(all(test, feature = "server"))]
mod long;

#[cfg(test)]
mod tests {
    use super::*;

    /// At boot a node's copy of the catalog is empty: a call for another
    /// sub-cluster waits like a call with no leader, it is not a client error.
    #[tokio::test]
    async fn a_sub_cluster_not_learned_yet_answers_retry() {
        let g = RemoteGroup::new(3, Vec::new(), None);
        let ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(3)));
        let req = ApiReq {
            method: "GET".into(),
            path: "/api/v1/kv/acme/orders/k".into(),
            query: None,
            body: Vec::new(),
        };
        match g.api(ctx, req).await {
            Err(RsmError::Retry { .. }) => {}
            other => panic!("expected retry, got {other:?}"),
        }
    }

    /// The node that is asked for its part of a list ends its walk when the one
    /// that asks stops waiting. Another call it does to its end, as before.
    #[tokio::test]
    async fn a_member_ends_the_walk_of_a_list_at_the_time_of_the_call() {
        use crate::rsm::tests::parts::Part;
        for (path, ends) in [
            ("/api/v1/resources/queues", true),
            ("/streams/v1/queries", true),
            ("/api/v1/resources/queues/orders", false),
        ] {
            let member = Part::new(|ctx, _| {
                let until = ctx.walks_until().map(|at| at <= ctx.deadline.instant());
                Some(Ok(ApiOut::json(200, format!("{until:?}"))))
            });
            let ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(3)));
            let call = Call::Api {
                method: "GET".into(),
                path: path.into(),
                query: None,
                body: Vec::new(),
            };
            let frame = frame_of(&ctx, call).unwrap();
            let said = serve(&member, &frame).await.expect("an answer");
            match decode::<Answer>(&said).expect("an answer") {
                Answer::Api { body, .. } => {
                    let want = ends.then_some(true);
                    assert_eq!(body, format!("{want:?}"), "{path}");
                }
                other => panic!("{path}: {other:?}"),
            }
        }
    }

    /// During an upgrade a member of the build before reads the frames of a
    /// newer one, and the other way round.
    #[test]
    fn a_frame_is_read_by_the_build_before_and_after() {
        let call = || Call::Push {
            raw: b"{\"items\":[]}".to_vec(),
        };
        for placed_here in [false, true] {
            let mut ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(3)));
            ctx.placed_here = placed_here;
            let frame = frame_of(&ctx, call()).unwrap();
            let (back, got) = read_frame(&frame).unwrap();
            assert_eq!(back.placed_here, placed_here);
            assert_eq!(back.request_id, ctx.request_id);
            assert!(matches!(got, Call::Push { raw } if raw == b"{\"items\":[]}"));
            // The build before reads a request alone, and wrote one alone.
            let before: Request = decode(&frame).unwrap();
            assert_eq!(before.ctx.request_id, ctx.request_id);
            assert!(matches!(before.call, Call::Push { raw } if raw == b"{\"items\":[]}"));
            let alone = encode(&Request {
                ctx: WireCtx::of(&ctx),
                call: call(),
            });
            let (back, _) = read_frame(&alone.unwrap()).unwrap();
            assert!(!back.placed_here);
        }
        assert!(read_frame(&[]).is_err());
    }

    /// A part of a list says which namespaces it has across nodes too. A node of
    /// the build before reads the answer alone, and sends one alone.
    #[tokio::test]
    async fn a_part_of_a_list_says_what_it_has_across_builds() {
        use crate::rsm::tests::parts::Part;
        let lives = vec![Lives {
            namespace: "billing".into(),
            group: 1,
            version: 2,
            here: true,
            changed: false,
        }];
        let said = lives.clone();
        let member = Part::new(move |ctx, _| {
            Some(Ok(ApiOut {
                lives: ctx.part_of_list.then(|| said.clone()),
                ..ApiOut::json(200, "{}")
            }))
        });
        let ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(3)));
        let ask = |path: &str| {
            let call = Call::Api {
                method: "GET".into(),
                path: path.into(),
                query: None,
                body: Vec::new(),
            };
            frame_of(&ctx, call).unwrap()
        };
        let queues = ask("/api/v1/resources/queues");
        let frame = serve(&member, &queues).await.expect("an answer");
        let lives_of = |answer: Answer| match answer {
            Answer::Api { lives, .. } => lives,
            other => panic!("{other:?}"),
        };
        assert_eq!(lives_of(read_answer(&frame).unwrap()), Some(lives));
        assert_eq!(lives_of(decode(&frame).unwrap()), None);
        let one = ask("/api/v1/resources/queues/q");
        let frame = serve(&member, &one).await.expect("an answer");
        assert_eq!(lives_of(read_answer(&frame).unwrap()), None);
    }

    /// Where partitions are is asked of a group whose nodes are elsewhere as
    /// it is asked of a local one.
    #[test]
    fn the_question_where_partitions_are_round_trips() {
        let ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(3)));
        let pids = vec![7, 1 << 40];
        let frame = frame_of(&ctx, Call::PartitionsAt { pids: pids.clone() }).unwrap();
        let (_, call) = read_frame(&frame).unwrap();
        assert!(matches!(call, Call::PartitionsAt { pids: asked } if asked == pids));
        let said = vec![
            PartitionAt::Here,
            PartitionAt::Elsewhere(1),
            PartitionAt::Unknown,
        ];
        let answer = encode(&Answer::PartitionsAt(said.clone())).unwrap();
        match decode::<Answer>(&answer).unwrap() {
            Answer::PartitionsAt(back) => assert_eq!(back, said),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_call_and_its_answer_round_trip() {
        let mut ctx = ReqCtx::new("acme", Deadline::after(Duration::from_secs(3)));
        ctx.push_refusals = true;
        let req = Request {
            ctx: WireCtx::of(&ctx),
            call: Call::Push {
                raw: b"{\"items\":[]}".to_vec(),
            },
        };
        let back: Request = decode(&encode(&req).unwrap()).unwrap();
        assert_eq!(back.ctx.tenant, "acme");
        assert_eq!(back.ctx.request_id, ctx.request_id);
        assert!(back.ctx.push_refusals);
        assert!(matches!(back.call, Call::Push { raw } if raw == b"{\"items\":[]}"));
        let answer = Answer::Err(WireErr::of(&RsmError::Rejected {
            code: "wrong_group".into(),
            message: "m".into(),
        }));
        match decode::<Answer>(&encode(&answer).unwrap()).unwrap() {
            Answer::Err(e) => assert!(
                matches!(e.error(), RsmError::Rejected { code, .. } if code == "wrong_group")
            ),
            other => panic!("{other:?}"),
        }
        // A static name the wire carried as text comes back as one.
        let e = WireErr::of(&RsmError::Forbidden {
            code: "scope_denied",
            message: "no".into(),
        });
        assert!(matches!(
            e.error(),
            RsmError::Forbidden {
                code: "scope_denied",
                ..
            }
        ));
    }
}
