//! Clients served from every node (`QUEEN_RAFT_CLIENT_OFFLOAD`, default on in
//! a cluster).
//!
//! A follower does its clients' work itself: it parses and validates the
//! request, prepares the command exactly as the leader would, and renders the
//! answer from its OWN state. Only the prepared command crosses to the leader,
//! whose intake serves it as it serves its own clients' ([`super::intake`]):
//! consumption by the engine — which HOLDS a long-poll pop there until data
//! arrives, so no follower parks one — the rest planned by the batcher with
//! every other command. The reply comes back with the index its entry landed
//! at (or the leader's applied index, for an answer from memory), and the
//! follower waits until it has applied that far itself before it answers — so
//! a pop reads its payloads from the follower's own queue logs. A push, an ack
//! or a pop that found nothing, whose answer renders from its outcome alone,
//! waits less: until the follower knows the entry committed with the reply's
//! term, one append after the leader's commit, however far behind its apply
//! runs (`QUEEN_RAFT_FOLLOWER_ANSWER_AT_DONE`, `RaftFacade::submit_offloaded`).
//! A read of this node's state after such an answer takes the read barrier,
//! as a read after another node's answer always had to.
//!
//! The request and the reply travel as postcard (payload bytes as raw bytes),
//! over the Raft RPC listener, with the cluster token: many to a write over the
//! follower's streams (`/raft/v1/forward`, [`crate::rsm::replicator::raft`]'s
//! `forward`), or one `/raft/v1/submit` call each to a leader that predates the
//! streams. A retried command keeps its request
//! id, so a reply lost in transit and a retry never plan it twice (I6).
//!
//! # Shapes across releases (D20)
//!
//! Both ends may run different releases in a rolling upgrade. A NEW shape of
//! a request ([`Command`]: new variants go last, so postcard keeps every
//! older one's index) or of a reply is sent only once the cluster version,
//! read from the sender's own committed state, admits the catalogue version
//! that introduced it ([`crate::rsm::effect::cluster_allows`],
//! `RaftFacade::cluster_allows`): every member, the leader included, then
//! decodes it. A leader that receives a request it cannot decode answers
//! `retry` ([`serve`]): it did not run, and the caller retries, never takes it
//! for an answer lost in flight.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::RsmError;
use crate::rsm::batcher::{Command, CommandTx, Reply, Submission};
use crate::rsm::consume::Engine;
use crate::rsm::entry::Outcome;
use crate::rsm::planner::Refusal;
use crate::rsm::replicator::AppliedAt;

/// What a follower sends the leader.
#[derive(Serialize, Deserialize)]
struct SubmitReq {
    /// How long the leader may take, from when it receives the request.
    budget_ms: u64,
    command: Command,
}

/// What the leader answers.
#[derive(Serialize, Deserialize)]
enum WireReply {
    Done {
        #[serde(with = "serde_bytes")]
        outcome: Vec<u8>,
        at: Option<(u64, u64)>,
        /// The leader's applied index when it answered: a follower answering
        /// from committed state alone (`at` = `None`, a request-id hit) waits
        /// until it has applied this far, so it reads what the leader read.
        seen: u64,
    },
    Refused(Refusal),
    Retry {
        hint: Option<u64>,
    },
    /// The leader could not take the command (its own admission budget, a
    /// timeout, a closed pipeline).
    Error {
        code: String,
        message: String,
        retry_after_s: Option<u64>,
    },
}

/// First bytes of what may FOLLOW the encoded request: the stored forms of a
/// push's groups ([`super::StoredForm`]). A leader that predates them decodes
/// the request and never looks past it, so nothing changes for it.
const STORED_FORMS_MAGIC: &[u8; 4] = b"QSF1";

/// First bytes of what may follow the stored forms: the headers blocks of the
/// command's dead letters ([`crate::rsm::planner::DlqSnapshot::headers`],
/// kept out of the serde shape), one per snapshot in
/// [`Command::dlq_snapshots`] order. Sent only when one has headers, which
/// only a cluster at catalogue version 8 has: every leader that gets them
/// reads them, and an older one never does.
const DLQ_HEADERS_MAGIC: &[u8; 4] = b"QDH1";

/// First bytes of what follows a pop that stops waiting before its deadline
/// ([`crate::rsm::planner::PopCommand::wait_us`], kept out of the serde
/// shape). A leader that predates it lets the pop wait until its deadline.
const POP_WAIT_MAGIC: &[u8; 4] = b"QPW1";

/// First bytes of what may follow the encoded reply to a pop that found
/// nothing: one byte, whether its group conflates
/// ([`crate::rsm::entry::PopOutcome::conflation`], kept out of the outcome's
/// codec). A follower that predates it never looks past the reply. A leader
/// that predates it does not send it, and the follower catches up and reads
/// its own state, as before.
const POP_CONFLATION_MAGIC: &[u8; 4] = b"QPC1";

/// First bytes of what may follow the encoded refusal of a step's prepare: its
/// cause ([`crate::rsm::planner::NoCause`], kept out of the refusal's serde
/// shape). A follower that predates it never looks past the reply. A leader
/// that predates it does not send it, and the step is answered with the
/// vote's own code and words, as before.
const STEP_NO_MAGIC: &[u8; 4] = b"QNO1";

fn pop_of(command: &mut Command) -> Option<&mut crate::rsm::planner::PopCommand> {
    match command {
        Command::PopPinned(c) | Command::PopWildcard(c) | Command::PopDiscover(c) => Some(c),
        _ => None,
    }
}

/// The leader side of [`POP_WAIT_MAGIC`].
fn take_pop_wait(rest: &[u8], command: &mut Command) {
    if let (Some(pop), Some(us)) = (
        pop_of(command),
        rest.strip_prefix(POP_WAIT_MAGIC.as_slice())
            .and_then(|b| b.first_chunk::<8>()),
    ) {
        pop.wait_us = Some(i64::from_le_bytes(*us));
    }
}

pub(super) fn encode_request(
    command: &Command,
    budget: Duration,
    stored: &[super::StoredForm],
) -> Result<Vec<u8>, RsmError> {
    #[derive(Serialize)]
    struct Ref<'a> {
        budget_ms: u64,
        command: &'a Command,
    }
    let mut out = postcard::to_stdvec(&Ref {
        budget_ms: budget.as_millis() as u64,
        command,
    })
    .map_err(|e| RsmError::Internal(format!("encode a prepared command: {e}")))?;
    if !stored.is_empty() {
        out.extend_from_slice(STORED_FORMS_MAGIC);
        out.extend_from_slice(&(stored.len() as u32).to_le_bytes());
        for s in stored {
            out.extend_from_slice(&s.key.to_le_bytes());
            out.extend_from_slice(&s.raw_len.to_le_bytes());
            out.extend_from_slice(&(s.z.len() as u32).to_le_bytes());
            out.extend_from_slice(&s.z);
        }
    }
    let snapshots = command.dlq_snapshots();
    if snapshots.iter().any(|s| !s.headers.is_empty()) {
        out.extend_from_slice(DLQ_HEADERS_MAGIC);
        out.extend_from_slice(&(snapshots.len() as u32).to_le_bytes());
        for s in snapshots {
            out.extend_from_slice(&(s.headers.len() as u32).to_le_bytes());
            out.extend_from_slice(&s.headers);
        }
    }
    if let Command::PopPinned(c) | Command::PopWildcard(c) | Command::PopDiscover(c) = command {
        if let Some(us) = c.wait_us {
            out.extend_from_slice(POP_WAIT_MAGIC);
            out.extend_from_slice(&us.to_le_bytes());
        }
    }
    Ok(out)
}

/// The leader side of [`DLQ_HEADERS_MAGIC`]: each block back on its snapshot.
/// A count that is not the command's, or a cut block, sets none: those dead
/// letters keep no headers, as before headers.
fn take_dlq_headers(rest: &[u8], command: &mut Command) {
    let Some(mut b) = rest.strip_prefix(DLQ_HEADERS_MAGIC.as_slice()) else {
        return;
    };
    let mut take = |n: usize| -> Option<&[u8]> {
        if b.len() < n {
            return None;
        }
        let (head, tail) = b.split_at(n);
        b = tail;
        Some(head)
    };
    let Some(count) = take(4).map(|x| u32::from_le_bytes(x.try_into().expect("4 bytes"))) else {
        return;
    };
    let mut blocks = Vec::new();
    for _ in 0..count {
        let Some(len) = take(4).map(|x| u32::from_le_bytes(x.try_into().expect("4 bytes"))) else {
            return;
        };
        let Some(block) = take(len as usize) else {
            return;
        };
        blocks.push(block.to_vec());
    }
    let mut snapshots = command.dlq_snapshots_mut();
    if snapshots.len() != blocks.len() {
        return;
    }
    for (s, block) in snapshots.iter_mut().zip(blocks) {
        s.headers = block;
    }
}

/// The leader side of [`STORED_FORMS_MAGIC`]: file every stored form that is
/// exactly one zstd frame of the size it declares with the queue-log codec,
/// before the command is planned. Anything else is ignored: the leader then
/// compresses those frames itself, as it always did. Answers what follows the
/// stored forms (all of `rest` when there are none, nothing when they are cut).
fn take_stored_forms(rest: &[u8]) -> &[u8] {
    use crate::rsm::qlog::codec;
    let Some(mut b) = rest.strip_prefix(STORED_FORMS_MAGIC.as_slice()) else {
        return rest;
    };
    let mut take = |n: usize| -> Option<&[u8]> {
        if b.len() < n {
            return None;
        }
        let (head, tail) = b.split_at(n);
        b = tail;
        Some(head)
    };
    let Some(count) = take(4).map(|x| u32::from_le_bytes(x.try_into().expect("4 bytes"))) else {
        return &[];
    };
    for _ in 0..count {
        let Some(key) = take(16).map(|x| u128::from_le_bytes(x.try_into().expect("16 bytes")))
        else {
            return &[];
        };
        let Some(raw_len) = take(4).map(|x| u32::from_le_bytes(x.try_into().expect("4 bytes")))
        else {
            return &[];
        };
        let Some(z_len) = take(4).map(|x| u32::from_le_bytes(x.try_into().expect("4 bytes")))
        else {
            return &[];
        };
        let Some(z) = take(z_len as usize) else {
            return &[];
        };
        let one_frame = zstd::zstd_safe::find_frame_compressed_size(z).ok() == Some(z.len());
        let sized = matches!(zstd::zstd_safe::get_frame_content_size(z), Ok(Some(n)) if n == raw_len as u64);
        if one_frame && sized {
            codec::preseed_key(key, raw_len as usize, z.to_vec());
        }
    }
    b
}

fn encode_reply(r: Result<Reply, RsmError>, seen: u64) -> Vec<u8> {
    let conflation = match &r {
        Ok(Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        }) => p.conflation,
        _ => None,
    };
    let cause = match &r {
        Ok(Reply::Refused(r)) => r.cause.as_deref().and_then(|c| postcard::to_stdvec(c).ok()),
        _ => None,
    };
    let w = match r {
        Ok(Reply::Done { outcome, at }) => WireReply::Done {
            outcome: outcome.encode(),
            at: at.map(|a| (a.index, a.term)),
            seen,
        },
        // Short of memory for it (`Refusal::overloaded`): sent as the error a
        // follower of any 2.x release answers `429` + `Retry-After`. As a
        // refusal, a 2.11 follower would answer it `503 retry`.
        Ok(Reply::Refused(r)) if r.is_overloaded() => WireReply::Error {
            code: crate::rsm::planner::OVERLOADED_CODE.to_string(),
            message: r.message,
            retry_after_s: Some(crate::memguard::retry_after_s()),
        },
        Ok(Reply::Refused(r)) => WireReply::Refused(r),
        Ok(Reply::Retry { hint }) => WireReply::Retry { hint },
        Err(e) => WireReply::Error {
            code: e.code().to_string(),
            message: e.to_string(),
            retry_after_s: match e {
                RsmError::Overloaded { retry_after_s } => Some(retry_after_s),
                _ => None,
            },
        },
    };
    let mut out = postcard::to_stdvec(&w).unwrap_or_default();
    if let Some(on) = conflation {
        out.extend_from_slice(POP_CONFLATION_MAGIC);
        out.push(u8::from(on));
    }
    if let Some(cause) = cause {
        out.extend_from_slice(STEP_NO_MAGIC);
        out.extend_from_slice(&cause);
    }
    out
}

/// The reply a follower got back, as its own batcher would have answered, and
/// the index it must have applied before it answers from it.
pub(super) fn decode_reply(b: &[u8]) -> Result<(Reply, u64), RsmError> {
    let (w, rest) = postcard::take_from_bytes::<WireReply>(b)
        .map_err(|e| RsmError::Internal(format!("the leader's reply does not decode: {e}")))?;
    match w {
        WireReply::Done { outcome, at, seen } => {
            let mut outcome = Outcome::decode(&outcome)
                .map_err(|e| RsmError::Internal(format!("the leader's outcome: {e:?}")))?;
            if let Outcome::Pop(p) = &mut outcome {
                p.conflation = rest
                    .strip_prefix(POP_CONFLATION_MAGIC.as_slice())
                    .and_then(|b| b.first())
                    .map(|on| *on != 0);
            }
            Ok((
                Reply::Done {
                    outcome,
                    at: at.map(|(index, term)| AppliedAt { index, term }),
                },
                at.map_or(seen, |(index, _)| index),
            ))
        }
        WireReply::Refused(mut r) => {
            r.cause = rest
                .strip_prefix(STEP_NO_MAGIC.as_slice())
                .and_then(|b| postcard::from_bytes(b).ok())
                .map(Box::new);
            Ok((Reply::Refused(r), 0))
        }
        WireReply::Retry { hint } => Ok((Reply::Retry { hint }, 0)),
        WireReply::Error {
            code,
            message,
            retry_after_s,
        } => Err(match code.as_str() {
            "overloaded" => RsmError::Overloaded {
                retry_after_s: retry_after_s.unwrap_or(1),
            },
            "storage_full" => RsmError::StorageFull,
            "timeout" => RsmError::Timeout,
            "outcome_unknown" => RsmError::InDoubt,
            crate::rsm::link::STANDBY_CODE => RsmError::Standby,
            "no_leader" => RsmError::NoLeader,
            "retry" => RsmError::Retry { leader_hint: None },
            _ => RsmError::Internal(format!("leader: {message}")),
        }),
    }
}

/// The leader side: serve a follower's prepared command here as this node's
/// own client's is served ([`super::intake::submit_here`]: consumption by
/// the engine, the rest planned by this node's batcher), under the push
/// admission budget (its share of it: `from` names the follower,
/// [`crate::rsm::admit`]), and answer the encoded reply. `cmd_tx` is weak, so
/// a follower's request never keeps a stopped facade's batcher alive.
pub(super) async fn serve(
    engine: Arc<Engine>,
    cmd_tx: tokio::sync::mpsc::WeakSender<Submission>,
    admit: Option<&'static crate::rsm::admit::AdmitGate>,
    gate: Option<Arc<super::gate::WriteGate>>,
    applied: Arc<dyn Fn() -> u64 + Send + Sync>,
    from: crate::rsm::admit::Source,
    body: bytes::Bytes,
) -> Result<bytes::Bytes, String> {
    let req: SubmitReq = match postcard::take_from_bytes::<SubmitReq>(&body) {
        Ok((mut req, rest)) => {
            let rest = take_stored_forms(rest);
            take_dlq_headers(rest, &mut req.command);
            take_pop_wait(rest, &mut req.command);
            req.command.learn_links();
            req
        }
        // A shape this build does not know (D20: a follower that sent it
        // before the cluster version admitted it, or a damaged frame). It
        // never ran: answered `retry`, which the follower hands its caller
        // as a retryable 503 — not the failed call it was, which a follower
        // takes for "sent, maybe ran" and answers an ack `outcome_unknown`.
        Err(e) => {
            tracing::warn!(target: "rsm", error = %e, "a forwarded command does not decode here; answered retry");
            return Ok(bytes::Bytes::from(encode_reply(
                Err(RsmError::Retry { leader_hint: None }),
                applied(),
            )));
        }
    };
    let deadline = Instant::now() + Duration::from_millis(req.budget_ms.clamp(1, 120_000));
    let reply = submit_local(
        &engine,
        cmd_tx,
        admit,
        gate.as_deref(),
        from,
        req.command,
        deadline,
    )
    .await;
    Ok(bytes::Bytes::from(encode_reply(reply, applied())))
}

async fn submit_local(
    engine: &Engine,
    cmd_tx: tokio::sync::mpsc::WeakSender<Submission>,
    admit: Option<&'static crate::rsm::admit::AdmitGate>,
    gate: Option<&super::gate::WriteGate>,
    from: crate::rsm::admit::Source,
    command: Command,
    deadline: Instant,
) -> Result<Reply, RsmError> {
    // The leader's own disk and memory, BEFORE the admission budget: a
    // command waits there up to its deadline with its bytes already in this
    // node's memory. The follower's edge checked only the follower's
    // (2026-11-30: leader 87% full refused its own clients' pushes and took
    // every follower's; at the hard level it took ~20,000 messages through
    // the followers in ~12 s, then the kernel killed it). Both refusals are
    // ones a 2.11 follower decodes (`overloaded` with its seconds,
    // `storage_full`).
    if let Some(gate) = gate {
        gate.check(engine, &command, super::gate::Origin::Forwarded)?;
    }
    // The follower's own edge admitted the request as its memory guard; the
    // leader decides how the planner's budget is shared, and answers an
    // explicit overload (the follower's 429) well within the caller's time.
    let _admitted = match (admit, command.grows_storage()) {
        (Some(gate), true) => Some(
            gate.admit_forwarded(
                from,
                command.size_hint(),
                deadline.saturating_duration_since(Instant::now()),
            )
            .await
            .map_err(|o| RsmError::Overloaded {
                retry_after_s: o.retry_after_s,
            })?,
        ),
        _ => None,
    };
    super::intake::submit_here(engine, || cmd_tx.upgrade(), command, deadline, None).await
}

/// The handler a cluster node installs on its replicator.
///
/// The Raft RPC server runs on the `queen-raft` runtime, whose few threads
/// also carry openraft's core, the replication to every follower and the
/// votes: a follower's command decoded, admitted and awaited there queued the
/// commits behind it. Called from that runtime, the handler hands the work to
/// the runtime the facade opened on (the client-facing one) and only awaits
/// the answer there; called from anywhere else (the batched intake, which
/// already runs off it) it runs in place.
pub(super) fn handler(
    engine: Arc<Engine>,
    cmd_tx: &CommandTx,
    admit: Option<&'static crate::rsm::admit::AdmitGate>,
    gate: Option<Arc<super::gate::WriteGate>>,
    applied: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> crate::rsm::replicator::raft::RemoteHandler {
    type Answer =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<bytes::Bytes, String>> + Send>>;
    let weak = cmd_tx.downgrade();
    let clients = tokio::runtime::Handle::try_current().ok();
    Arc::new(move |body: bytes::Bytes| -> Answer {
        let from = crate::rsm::admit::forwarded_from();
        let fut = serve(
            engine.clone(),
            weak.clone(),
            admit,
            gate.clone(),
            applied.clone(),
            from,
            body,
        );
        match &clients {
            Some(rt) if on_raft_runtime() => {
                // The route stops waiting when the follower's connection
                // goes (it died, or gave the command up): the command goes
                // with it, as it does when it is worked on the route's own
                // task. Left running, a pop in its long poll took the next
                // messages for a follower that was gone.
                let mut task = crate::util::AbortOnDrop(rt.spawn(fut));
                Box::pin(async move {
                    (&mut task.0)
                        .await
                        .map_err(|e| format!("the forwarded command's task: {e}"))?
                })
            }
            _ => Box::pin(fut),
        }
    })
}

/// Whether the calling thread is one of the `queen-raft` runtime's
/// (`replicator::raft`, `QUEEN_RAFT_RT_THREADS`).
fn on_raft_runtime() -> bool {
    std::thread::current().name() == Some("queen-raft")
}

/// A test's faults on a follower's forwards, by request id: the first
/// answer the leader gives is lost (as if the connection broke after the
/// leader ran it), and every later one is replaced by the leader's
/// `overloaded` refusal (what its admission budget answers a retry it has
/// no room for, before its request-id lookup).
#[cfg(test)]
pub(crate) mod fwd_faults {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use crate::rsm::replicator::raft::RemoteError;

    static PLAN: Mutex<Option<HashMap<[u8; 16], u32>>> = Mutex::new(None);

    /// Lose the first answer to `id`'s forward, then refuse the rest.
    pub(crate) fn lose_then_refuse(id: [u8; 16]) {
        PLAN.lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(id, 0);
    }

    /// How many answers to `id` the faults took.
    pub(crate) fn seen(id: &[u8; 16]) -> u32 {
        PLAN.lock()
            .unwrap()
            .as_ref()
            .and_then(|m| m.get(id).copied())
            .unwrap_or(0)
    }

    /// `forwarded` as the faults planned for `id`.
    pub(crate) fn apply(
        id: &[u8; 16],
        forwarded: Result<bytes::Bytes, RemoteError>,
    ) -> Result<bytes::Bytes, RemoteError> {
        let mut g = PLAN.lock().unwrap();
        let Some(n) = g.as_mut().and_then(|m| m.get_mut(id)) else {
            return forwarded;
        };
        if forwarded.is_err() {
            return forwarded;
        }
        *n += 1;
        if *n == 1 {
            return Err(RemoteError::Lost("a test lost the answer".into()));
        }
        Ok(bytes::Bytes::from(super::encode_reply(
            Err(super::RsmError::Overloaded { retry_after_s: 1 }),
            0,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rsm::planner::positions::PositionOp;
    use crate::rsm::planner::txn::TxnCommand;
    use crate::rsm::planner::SubIntent;

    /// Called from a `queen-raft` thread (the per-command route of the Raft RPC
    /// server), the handler works the command on the runtime the facade
    /// installed it from: it reaches the batcher while the raft runtime's only
    /// thread is busy, and the raft runtime only awaits the encoded reply.
    #[test]
    fn a_command_from_the_raft_runtime_is_worked_on_the_clients_runtime() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let rt = |name: &str| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name(name)
                .enable_all()
                .build()
                .expect("runtime")
        };
        let (clients, raft) = (rt("clients"), rt("queen-raft"));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Submission>(8);
        let dir = std::env::temp_dir().join(format!(
            "queen-remote-handler-{}-{}",
            std::process::id(),
            crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes())
        ));
        let store = Arc::new(
            crate::rsm::store::HeedStore::open(
                &dir.join("store"),
                &crate::rsm::store::StoreOpts {
                    map_bytes: Some(64 << 20),
                    ..Default::default()
                },
            )
            .expect("store"),
        );
        let engine = Engine::new(store);
        let h = clients.block_on(async { handler(engine, &tx, None, None, Arc::new(|| 7)) });
        let reached = Arc::new(AtomicBool::new(false));
        let seen = reached.clone();
        clients.spawn(async move {
            while let Some(sub) = rx.recv().await {
                seen.store(true, Ordering::SeqCst);
                let _ = sub.reply.send(Reply::Retry { hint: Some(3) });
            }
        });
        // A command the batcher plans (consumption is the engine's, which
        // this node, leading nothing, would answer `Retry` itself).
        let cmd = Command::Effects(crate::rsm::planner::EffectsCommand {
            request_id: [9; 16],
            tenant: "t".into(),
            effects: vec![crate::rsm::effect::Effect::Noop],
        });
        let body = bytes::Bytes::from(encode_request(&cmd, Duration::from_secs(5), &[]).unwrap());
        let answer = raft
            .block_on(raft.spawn(async move {
                assert!(on_raft_runtime(), "called on the raft runtime");
                let answer = h(body);
                // The raft runtime's one thread stays busy: worked here, the
                // command would not even start before it is awaited.
                let t0 = std::time::Instant::now();
                while !reached.load(Ordering::SeqCst) && t0.elapsed() < Duration::from_secs(5) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    reached.load(Ordering::SeqCst),
                    "the command reached the batcher while the raft thread was busy"
                );
                answer.await
            }))
            .expect("the raft runtime's task");
        let (reply, _) = decode_reply(&answer.expect("answered")).expect("decodes");
        assert!(matches!(reply, Reply::Retry { hint: Some(3) }), "{reply:?}");
        assert!(!on_raft_runtime(), "a test thread is not a raft one");
        drop(tx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The per-command route of the Raft RPC server stops waiting when the
    /// follower's connection goes. The command it awaited was a task of the
    /// clients' runtime, and went on without it: a pop in its long poll then
    /// took the next messages for a follower that was gone (Jepsen W29,
    /// 2026-11-14). The command goes with the route's future.
    #[test]
    fn a_command_the_raft_route_stopped_awaiting_is_dropped() {
        use std::sync::Mutex;
        let rt = |name: &str| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name(name)
                .enable_all()
                .build()
                .expect("runtime")
        };
        let (clients, raft) = (rt("clients"), rt("queen-raft"));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Submission>(8);
        let dir = std::env::temp_dir().join(format!(
            "queen-remote-handler-dropped-{}-{}",
            std::process::id(),
            crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes())
        ));
        let store = Arc::new(
            crate::rsm::store::HeedStore::open(
                &dir.join("store"),
                &crate::rsm::store::StoreOpts {
                    map_bytes: Some(64 << 20),
                    ..Default::default()
                },
            )
            .expect("store"),
        );
        let engine = Engine::new(store);
        let h = clients.block_on(async { handler(engine, &tx, None, None, Arc::new(|| 7)) });
        // A batcher that takes the command and never answers: a command that
        // waits, as a pop does in its long poll.
        let held: Arc<Mutex<Option<Submission>>> = Arc::new(Mutex::new(None));
        let keep = held.clone();
        clients.spawn(async move {
            while let Some(sub) = rx.recv().await {
                *keep.lock().unwrap() = Some(sub);
            }
        });
        let cmd = Command::Effects(crate::rsm::planner::EffectsCommand {
            request_id: [9; 16],
            tenant: "t".into(),
            effects: vec![crate::rsm::effect::Effect::Noop],
        });
        let body = bytes::Bytes::from(encode_request(&cmd, Duration::from_secs(30), &[]).unwrap());
        let reached = held.clone();
        raft.block_on(raft.spawn(async move {
            assert!(on_raft_runtime(), "called on the raft runtime");
            let answer = h(body);
            let t0 = std::time::Instant::now();
            while reached.lock().unwrap().is_none() && t0.elapsed() < Duration::from_secs(5) {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(
                reached.lock().unwrap().is_some(),
                "the command reached the batcher"
            );
            // The follower's connection goes: the route's future is dropped.
            drop(answer);
        }))
        .expect("the raft runtime's task");
        let waits = || {
            held.lock()
                .unwrap()
                .as_ref()
                .is_some_and(|sub| !sub.reply.is_closed())
        };
        let t0 = std::time::Instant::now();
        while waits() && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            !waits(),
            "the command still waits for its reply: its task went on without the route"
        );
        drop(tx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// D20: a forwarded command whose shape this build does not know — a
    /// variant past the last one it has (what a follower on a newer release
    /// would send too early), or a damaged frame — is answered `retry`: it
    /// never ran. Not a failed call, which the follower takes for "sent, maybe
    /// ran" and answers an ack `outcome_unknown`; and never a panic.
    #[test]
    fn a_forwarded_command_this_build_cannot_decode_is_answered_retry() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let dir = std::env::temp_dir().join(format!(
            "queen-remote-undecodable-{}-{}",
            std::process::id(),
            crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes())
        ));
        let store = Arc::new(
            crate::rsm::store::HeedStore::open(
                &dir.join("store"),
                &crate::rsm::store::StoreOpts {
                    map_bytes: Some(64 << 20),
                    ..Default::default()
                },
            )
            .expect("store"),
        );
        let engine = Engine::new(store);
        let (tx, _rx) = tokio::sync::mpsc::channel::<Submission>(1);
        // budget_ms = 1000 (a varint), then the Command variant 99.
        let unknown_variant = bytes::Bytes::from_static(&[0xE8, 0x07, 99]);
        let garbage = bytes::Bytes::from_static(&[0xFF; 9]);
        for body in [unknown_variant, garbage] {
            let answer = rt
                .block_on(serve(
                    engine.clone(),
                    tx.downgrade(),
                    None,
                    None,
                    Arc::new(|| 5),
                    crate::rsm::admit::Source::Forwarded,
                    body,
                ))
                .expect("an answer, not a failed call");
            match decode_reply(&answer) {
                Err(RsmError::Retry { leader_hint: None }) => {}
                other => panic!("expected retry, got {other:?}"),
            }
        }
        drop(tx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn scratch_engine(
        tag: &str,
    ) -> (
        std::path::PathBuf,
        Arc<crate::rsm::store::HeedStore>,
        Arc<Engine>,
    ) {
        let dir = std::env::temp_dir().join(format!(
            "queen-remote-{tag}-{}-{}",
            std::process::id(),
            crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes())
        ));
        let store = Arc::new(
            crate::rsm::store::HeedStore::open(
                &dir.join("store"),
                &crate::rsm::store::StoreOpts {
                    map_bytes: Some(64 << 20),
                    ..Default::default()
                },
            )
            .expect("store"),
        );
        let engine = Engine::new(store.clone());
        (dir, store, engine)
    }

    /// 2.12 W1: the leader checks a forwarded command that adds data against
    /// ITS OWN memory and disk, before its admission budget, and answers the
    /// refusals a 2.11 follower decodes. Until 2.12 only the follower's edge
    /// looked (its own memory and disk), and a leader at the hard memory
    /// level or over the disk mark took every follower's push (2026-11-30).
    /// What drains (an ack, a delete) and a retry of a command that
    /// committed (its request id is recorded) still pass.
    #[test]
    fn the_leader_refuses_a_forwarded_write_it_has_no_room_for() {
        use crate::rsm::facade::gate::{DiskCfg, WriteGate};
        use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (dir, store, engine) = scratch_engine("gate");
        let gate = Arc::new(WriteGate::new(
            DiskCfg {
                enabled: false,
                interval_us: 0,
                high_pct: 85.0,
                low_pct: 80.0,
            },
            Arc::new(|| 0.0),
            Arc::new(|| 0.0),
        ));
        let level = Arc::new(AtomicU8::new(crate::memguard::LEVEL_OK));
        let disk = Arc::new(AtomicBool::new(false));
        let (l, d) = (level.clone(), disk.clone());
        gate.set_memory_probe(Arc::new(move || l.load(Ordering::SeqCst)));
        gate.set_disk_probe(Arc::new(move || d.load(Ordering::SeqCst)));
        let push = |id: u8| {
            Command::Push(crate::rsm::planner::PushCommand {
                request_id: [id; 16],
                tenant: "t".into(),
                queue: "q".into(),
                partition: "p".into(),
                items: Vec::new(),
                create_cfg: crate::rsm::tests::samples::queue_config(),
                links: Default::default(),
            })
        };
        let delete = Command::Kv(crate::rsm::planner::KvCommand {
            request_id: [20; 16],
            tenant: "t".into(),
            ops: vec![crate::rsm::planner::KvOp::Delete {
                ns: "n".into(),
                key: "k".into(),
                expect: None,
                required: false,
            }],
        });
        let ack = Command::Ack(crate::rsm::planner::AckCommand {
            request_id: [21; 16],
            targets: Vec::new(),
        });
        // A push recorded as committed (the planner answers its retry from
        // the record, I6).
        {
            use crate::rsm::store::{Store, TypedWrites, Writes};
            let mut w = store.write().expect("write");
            w.put_request_outcome(&[9; 16], 1_000, b"outcome")
                .expect("put");
            w.commit().expect("commit");
        }
        rt.block_on(async {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Submission>(8);
            tokio::spawn(async move {
                while let Some(sub) = rx.recv().await {
                    let _ = sub.reply.send(Reply::Retry { hint: Some(3) });
                }
            });
            let ask = |cmd: Command| {
                let body = bytes::Bytes::from(
                    encode_request(&cmd, Duration::from_millis(300), &[]).unwrap(),
                );
                let fut = serve(
                    engine.clone(),
                    tx.downgrade(),
                    None,
                    Some(gate.clone()),
                    Arc::new(|| 5),
                    crate::rsm::admit::Source::Forwarded,
                    body,
                );
                async move { decode_reply(&fut.await.expect("an answer")) }
            };
            let planned = |r: &Result<(Reply, u64), RsmError>| {
                matches!(r, Ok((Reply::Retry { hint: Some(3) }, _)))
            };
            let refused = |r: &Result<(Reply, u64), RsmError>| {
                matches!(r, Err(RsmError::Overloaded { .. } | RsmError::StorageFull))
            };
            assert!(planned(&ask(push(1)).await), "room: planned");

            level.store(crate::memguard::LEVEL_HARD, Ordering::SeqCst);
            let r = ask(push(1)).await;
            assert!(matches!(r, Err(RsmError::Overloaded { .. })), "{r:?}");
            assert!(planned(&ask(push(9)).await), "a recorded command passes");
            assert!(planned(&ask(delete.clone()).await), "a delete passes");
            assert!(!refused(&ask(ack.clone()).await), "an ack passes");

            level.store(crate::memguard::LEVEL_OK, Ordering::SeqCst);
            disk.store(true, Ordering::SeqCst);
            let r = ask(push(1)).await;
            assert!(matches!(r, Err(RsmError::StorageFull)), "{r:?}");
            assert!(planned(&ask(push(9)).await), "a recorded command passes");
            assert!(planned(&ask(delete.clone()).await), "a delete passes");
            assert!(!refused(&ask(ack.clone()).await), "an ack passes");

            disk.store(false, Ordering::SeqCst);
            assert!(planned(&ask(push(1)).await), "room again: planned");
        });
        let st = crate::rsm::facade::gate::stats();
        assert!(st.refused[1][0] >= 1 && st.refused[1][1] >= 1, "counted");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 2.12 W1: after a forward's answer was lost, the leader's refusal for
    /// lack of room is not taken for "not stored" (the first send may have
    /// committed, and the leader refuses before its request-id lookup).
    #[test]
    fn a_refusal_for_room_is_told_apart() {
        use crate::rsm::facade::real::RaftFacade;
        use crate::rsm::replicator::raft::RemoteError;
        let answer = |e: RsmError| Ok(bytes::Bytes::from(encode_reply(Err(e), 1)));
        assert!(RaftFacade::refused_for_room(&answer(
            RsmError::Overloaded { retry_after_s: 2 }
        )));
        assert!(RaftFacade::refused_for_room(&answer(RsmError::StorageFull)));
        assert!(!RaftFacade::refused_for_room(&answer(RsmError::NoLeader)));
        assert!(!RaftFacade::refused_for_room(&Ok(bytes::Bytes::from(
            encode_reply(Ok(Reply::Retry { hint: None }), 1)
        ))));
        assert!(!RaftFacade::refused_for_room(&Err(RemoteError::Lost(
            "gone".into()
        ))));
    }

    /// A follower's prepared transaction reaches the leader with its positions
    /// rider intact: the offload path is how a commit made on a follower is
    /// planned at all.
    #[test]
    fn a_prepared_transaction_keeps_its_positions() {
        let txn = TxnCommand {
            request_id: [7; 16],
            tenant: "t".into(),
            pushes: Vec::new(),
            acks: Vec::new(),
            positional_acks: Vec::new(),
            kv: Vec::new(),
            timers: Vec::new(),
            extra_effects: Vec::new(),
            allow_duplicate: false,
            positions: vec![PositionOp {
                queue: "orders".into(),
                partition: "3".into(),
                group: "billing".into(),
                offset: Some(42),
                metadata: "batch-42".into(),
                sub: SubIntent {
                    mode: "new".into(),
                    from_us: None,
                    now: false,
                },
            }],
            engine_acks: Default::default(),
        };
        let bytes = encode_request(
            &Command::Transaction(txn.clone()),
            Duration::from_secs(1),
            &[],
        )
        .expect("encode");
        let back: SubmitReq = postcard::from_bytes(&bytes).expect("decode");
        match back.command {
            Command::Transaction(t) => assert_eq!(t, txn),
            other => panic!("{other:?}"),
        }
    }

    /// A dead letter's headers are not in the serde shape: they travel after
    /// the command, and a leader puts them back on its snapshot. Without
    /// headers the request is byte for byte what it was before them.
    #[test]
    fn a_forwarded_dead_letter_keeps_its_headers() {
        use crate::rsm::planner::{DlqHeadCommand, DlqSnapshot};
        let block = crate::frames::encode_headers([("type", "order")]);
        let cmd = |headers: Vec<u8>| {
            Command::DlqHead(DlqHeadCommand {
                request_id: [3; 16],
                pid: 9,
                tenant: "t".into(),
                queue: "q".into(),
                group: "g".into(),
                worker: "w".into(),
                offset: 4,
                error: "poison".into(),
                snapshot: DlqSnapshot {
                    message_id: Some([1; 16]),
                    txn: "t1".into(),
                    payload: b"{}".to_vec(),
                    headers,
                },
            })
        };
        let plain = encode_request(&cmd(Vec::new()), Duration::from_secs(1), &[]).unwrap();
        let with = encode_request(&cmd(block.clone()), Duration::from_secs(1), &[]).unwrap();
        assert_eq!(
            &with[..plain.len()],
            &plain[..],
            "the command itself is unchanged"
        );
        let (mut req, rest) = postcard::take_from_bytes::<SubmitReq>(&with).expect("decode");
        let rest = take_stored_forms(rest);
        take_dlq_headers(rest, &mut req.command);
        match req.command {
            Command::DlqHead(c) => assert_eq!(c.snapshot.headers, block),
            other => panic!("{other:?}"),
        }
    }

    /// How long a pop waits travels after the command, whose own bytes stay
    /// what an older leader reads, and only when it ends before the deadline.
    #[test]
    fn a_forwarded_pop_keeps_how_long_it_waits() {
        use crate::rsm::planner::PopCommand;
        let cmd = |wait_us: Option<i64>| {
            Command::PopWildcard(PopCommand {
                request_id: [4; 16],
                tenant: "t".into(),
                queue: "q".into(),
                partition: None,
                group: "g".into(),
                worker: "w".into(),
                budget: 10,
                max_parts: 1,
                lease_seconds: 60,
                auto_ack: false,
                conflate: false,
                sub: Default::default(),
                skip_window_debounce: false,
                namespace: String::new(),
                task: String::new(),
                create_cfg: None,
                deadline_us: 7,
                wait: true,
                wait_us,
                wait_until_us: None,
            })
        };
        let plain = encode_request(&cmd(None), Duration::from_secs(1), &[]).unwrap();
        for wait_us in [None, Some(0), Some(20_000)] {
            let bytes = encode_request(&cmd(wait_us), Duration::from_secs(1), &[]).unwrap();
            assert_eq!(&bytes[..plain.len()], &plain[..]);
            assert_eq!(bytes.len() == plain.len(), wait_us.is_none());
            let (mut req, rest) = postcard::take_from_bytes::<SubmitReq>(&bytes).expect("decode");
            take_pop_wait(rest, &mut req.command);
            assert_eq!(pop_of(&mut req.command).expect("a pop").wait_us, wait_us);
        }
    }

    /// What a pop that found nothing says of its group travels behind the
    /// reply, whose own bytes stay what an older follower reads. An older
    /// leader's reply says nothing of it.
    #[test]
    fn a_reply_that_found_nothing_says_whether_its_group_conflates() {
        let reply = |conflation: Option<bool>| Reply::Done {
            outcome: Outcome::Pop(crate::rsm::entry::PopOutcome {
                claims: Vec::new(),
                conflation,
            }),
            at: Some(AppliedAt { index: 9, term: 2 }),
        };
        let plain = encode_reply(Ok(reply(None)), 12);
        for says in [None, Some(false), Some(true)] {
            let bytes = encode_reply(Ok(reply(says)), 12);
            assert_eq!(&bytes[..plain.len()], &plain[..]);
            assert_eq!(bytes.len() == plain.len(), says.is_none());
            // Up to 2.12 a follower decoded the reply with this call.
            match postcard::from_bytes::<WireReply>(&bytes).expect("an older follower") {
                WireReply::Done { outcome, at, seen } => {
                    assert_eq!((at, seen), (Some((9, 2)), 12));
                    let read = Outcome::decode(&outcome).expect("its outcome");
                    assert!(matches!(read, Outcome::Pop(p) if p.claims.is_empty()));
                }
                _ => panic!("an older follower reads another reply"),
            }
            match decode_reply(&bytes).expect("decodes") {
                (
                    Reply::Done {
                        outcome: Outcome::Pop(p),
                        at: Some(at),
                    },
                    upto,
                ) => {
                    assert_eq!((at.index, at.term, upto), (9, 2, 9));
                    assert_eq!((p.claims.len(), p.conflation), (0, says));
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// The cause of a step's NO travels behind the refusal, whose own bytes
    /// stay what an older follower reads. An older leader's refusal has none,
    /// and neither has one whose cause this node cannot read.
    #[test]
    fn a_steps_no_carries_its_cause_behind_the_reply() {
        use crate::rsm::entry::{KvPrecondition, KvReason};
        use crate::rsm::planner::{cross::VOTE_NO, NoCause, Refusal};
        let no = |cause: Option<NoCause>| {
            let mut r = Refusal::client(VOTE_NO, "duplicate: `m1` is there already");
            r.cause = cause.map(Box::new);
            r
        };
        let refused = |b: &[u8]| match decode_reply(b).expect("decodes") {
            (Reply::Refused(r), 0) => r,
            other => panic!("{other:?}"),
        };
        // What every release before 3.0.0 final sends, and reads: the second
        // kind of reply, the code, the words, and that it is not sent again.
        let mut plain = vec![1];
        for text in [no(None).code, no(None).message] {
            plain.push(text.len() as u8);
            plain.extend(text.into_bytes());
        }
        plain.push(0);
        for cause in [
            None,
            Some(NoCause::Refused {
                code: "duplicate".into(),
                message: "`m1` is there already".into(),
            }),
            Some(NoCause::Lost(KvPrecondition {
                index: 3,
                reason: KvReason::Version,
                version: 41,
                value: Some(b"{\"owner\":\"w2\"}".to_vec()),
            })),
            Some(NoCause::Lost(KvPrecondition {
                index: 0,
                reason: KvReason::Absent,
                version: 0,
                value: None,
            })),
        ] {
            let bytes = encode_reply(Ok(Reply::Refused(no(cause.clone()))), 12);
            assert_eq!(&bytes[..plain.len()], &plain[..]);
            assert_eq!(bytes.len() == plain.len(), cause.is_none());
            // A follower of an older release decodes the reply with one of
            // these calls.
            let whole = postcard::from_bytes::<WireReply>(&bytes).expect("an older follower");
            let (first, _) = postcard::take_from_bytes::<WireReply>(&bytes).expect("one of 3.0");
            for read in [whole, first] {
                assert!(matches!(read, WireReply::Refused(r) if r == no(None)));
            }
            assert_eq!(refused(&bytes), no(cause));
        }
        for unreadable in [&b"QNO2\x00\x01a\x01b"[..], b"QNO1", b"QNO1\x07"] {
            let bytes = [&plain[..], unreadable].concat();
            assert_eq!(refused(&bytes), no(None), "{unreadable:?}");
        }
    }
}
