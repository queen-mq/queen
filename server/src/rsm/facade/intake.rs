//! The leader's intake: where one prepared command — this node's own
//! client's ([`super::real::RaftFacade`]'s `submit`) or a follower's forwarded
//! one ([`super::remote`]) — meets the state machine on the node that leads.
//!
//! Consumption never goes through the log (2026-09-30). Pops, acks, nacks,
//! renews, DLQ heads and positional acks are the consumption engine's
//! ([`crate::rsm::consume`]): it answers them from the leader's memory and
//! checkpoints the cursors and leases they changed on its own clock
//! ([`spawn_ticker`]). A transaction's consumption half — its acks,
//! positional acks and positions — is the engine's too: the engine validates
//! and reserves it HERE, before the planner, and the command that reaches the
//! batcher carries the rows it writes (`extra_effects`) and the per-target
//! results (`engine_acks`) with those legs stripped (but for positions on
//! partitions that do not exist yet: the planner creates those in the same
//! entry); the batcher tells the engine when that entry lands
//! (`Engine::txn_resolve`). Everything else is the batcher's.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use super::RsmError;
use crate::rsm::batcher::{Command, CommandTx, Reply, Submission};
use crate::rsm::consume::{Engine, Served, RESERVED};
use crate::rsm::effect::Effect;
use crate::rsm::entry::{Outcome, RequestId};
use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
use crate::rsm::planner::txn::TxnCommand;
use crate::rsm::planner::{EffectsCommand, Refusal};

/// Whether a transaction carries a consumption half for the engine.
fn has_consumption_half(t: &TxnCommand) -> bool {
    !t.acks.is_empty() || !t.positional_acks.is_empty() || !t.positions.is_empty()
}

/// Whether an effects command writes consumer-group positions (an admin
/// seek, a consumer-group delete): rows the engine owns.
fn writes_positions(c: &EffectsCommand) -> bool {
    c.effects.iter().any(|e| {
        matches!(
            e,
            Effect::CursorSet { .. } | Effect::CursorDelete { .. } | Effect::GroupDelete { .. }
        )
    })
}

/// How much earlier than its caller's deadline a pop stops claiming (on top
/// of the engine's own reply margin): a claim is answered once the checkpoint
/// holding its lease commits, and a follower's answer still has to cross
/// back, apply on that node, and be rendered. Every pop, the leader's own
/// clients' too: with the margin on followers only, a leader-attached
/// long-poll claimed in its last 50 ms and missed its deadline waiting for
/// the checkpoint (2026-09-30, 10k queues: 478-966 timeouts per leader-attached
/// loader against 71-245 per follower-attached one).
///
/// Capped at a quarter of the time the pop has left. Whole, it swallowed short
/// long-polls: with the planner's 50 ms a follower pop with `timeout=300` never
/// claimed at all (the Rust streams runner polls every 300 ms: 4 of 39 tests
/// passed against a follower, 39 against the leader). A claim nobody receives
/// in time is handed back (the facade's `release_unanswered`, the engine's
/// `release_claims`).
pub(super) const POP_ANSWER_MARGIN: Duration = Duration::from_millis(250);

/// A pop's deadline on the ENGINE's clock: the time its caller has left,
/// measured here on the leader (a forwarded command carries its budget), less
/// the answer margin. The deadline a facade stamped came off ITS wall clock,
/// which a clock jump or a skewed follower can put anywhere.
fn pop_deadline_us(engine: &Engine, deadline: Instant) -> i64 {
    let left = deadline.saturating_duration_since(Instant::now());
    let usable = left.saturating_sub(POP_ANSWER_MARGIN.min(left / 4));
    engine
        .now_us()
        .saturating_add(usable.as_micros().min(i64::MAX as u128) as i64)
}

/// Serve `command` on this node, the leader, before `deadline`: the engine's
/// consumption commands from memory, a transaction's consumption half
/// prepared by the engine, and the rest (and the prepared transaction)
/// through the batcher, whose sender `batcher` hands out (`None`: the
/// batcher is gone). A node that does not lead answers `Retry` (the engine
/// and the batcher both know), and its caller takes the command to the
/// leader. No sender is held while the engine holds an answer (a long-poll
/// may wait its whole budget), so a stopping facade's batcher is never kept
/// alive by one.
pub(super) async fn submit_here(
    engine: &Engine,
    batcher: impl FnOnce() -> Option<CommandTx>,
    command: Command,
    deadline: Instant,
    proposed: Option<crate::rsm::batcher::ProposedHook>,
) -> Result<Reply, RsmError> {
    // A standby takes no client command (`crate::rsm::link`): neither its
    // engine nor its planner runs, so the answer is given here, at once. The
    // one command it takes is its own promotion, which is the batcher's.
    if engine.is_standby()
        && !matches!(&command, Command::Effects(c) if crate::rsm::link::is_promote_command(c))
    {
        return Ok(Reply::Refused(crate::rsm::link::standby_refusal()));
    }
    // Phase 5: the rows planning and apply will read, into the store's cache
    // on a bounded blocking pool rather than the planner's ([`super::warm`]).
    super::warm::warm(&engine.store, &command, deadline).await;
    if Instant::now() >= deadline {
        return Err(RsmError::Timeout);
    }
    // A step's prepare whose consumption half this call reserved: released
    // when the prepare is refused (nothing of it was logged).
    let mut reserved_step: Option<RequestId> = None;
    let command = match command {
        // A retry of a transaction that committed (its reply lost, or the
        // leader changed under it): the batcher answers it from the record
        // its entry left (I6). Preparing it again would find its acks applied
        // — their leases released — and roll it back, although it committed.
        Command::Transaction(t) if has_consumption_half(&t) && engine.recorded(&t.request_id) => {
            Command::Transaction(t)
        }
        Command::Catalog(c) if matches!(c.op, CatalogOp::CrossPrepare { .. }) => {
            match prepare_step(engine, c, deadline).await {
                Ok((c, created)) => {
                    reserved_step = created;
                    Command::Catalog(c)
                }
                Err(refusal) if refusal.retryable && refusal.code == "not_leader" => {
                    return Ok(Reply::Retry { hint: None })
                }
                Err(refusal) => return Ok(Reply::Refused(refusal)),
            }
        }
        Command::Transaction(t) if has_consumption_half(&t) => {
            match prepare(engine, t, deadline, false).await {
                Ok(c) => c,
                // This node stopped leading: the caller takes the transaction to
                // whoever leads now, as it does a batcher's `Retry`.
                Err(refusal) if refusal.retryable && refusal.code == "not_leader" => {
                    return Ok(Reply::Retry { hint: None })
                }
                Err(refusal) => return Ok(Reply::Refused(refusal)),
            }
        }
        other => other,
    };
    let mut command = command;
    if let Command::PopWildcard(c) | Command::PopPinned(c) | Command::PopDiscover(c) = &mut command
    {
        c.deadline_us = pop_deadline_us(engine, deadline);
        c.wait_until_us = c.wait_us.map(|w| engine.now_us().saturating_add(w));
    }
    if command.is_consumption() || matches!(&command, Command::Effects(c) if writes_positions(c)) {
        if let Some(reply) = consume(engine, &command, deadline).await? {
            return Ok(reply);
        }
    }
    let Some(tx) = batcher() else {
        if let Some(step) = reserved_step {
            engine.txn_resolve(step, false);
        }
        return Err(RsmError::Internal("planner channel closed".into()));
    };
    let reply = to_batcher(tx, command, deadline, proposed).await;
    if let (Some(step), Ok(Reply::Refused(_))) = (reserved_step, &reply) {
        // Refused (a NO, or a refusal to try again): nothing of it was
        // logged, and its parts are free again. An outcome not known keeps
        // them: its entry may still land, and its finish releases them (or,
        // past its deadline, the engine's own look, `Engine::expire_txns`).
        engine.txn_resolve(step, false);
    }
    reply
}

/// Serve a command of the engine's; `None` when it is not one.
///
/// A push is answered once its entry is committed, which is before it applies
/// here, and the engine knows what applied. So "nothing there" (an empty pop,
/// the refusal of what does not exist) is said only once everything committed
/// when the command came has applied, after a second look. Until 2026-12-22
/// about one pop in two hundred, sent to the leader right behind the push that
/// created its queue or its partition, came back empty.
async fn consume(
    engine: &Engine,
    command: &Command,
    deadline: Instant,
) -> Result<Option<Reply>, RsmError> {
    let unapplied = engine.unapplied();
    let reply = look(engine, command, deadline).await?;
    match (unapplied, &reply) {
        (Some(index), Some(r))
            if nothing_there(r) && engine.wait_applied(index, deadline).await =>
        {
            look(engine, command, deadline).await
        }
        _ => Ok(reply),
    }
}

/// The engine's answer to `command`, given now or later.
async fn look(
    engine: &Engine,
    command: &Command,
    deadline: Instant,
) -> Result<Option<Reply>, RsmError> {
    match engine.serve(command, engine.now_us()) {
        Served::Now(reply) => Ok(Some(reply)),
        Served::Later(rx) => answer_later(rx, deadline).await.map(Some),
        Served::NotMine => Ok(None),
    }
}

/// Whether `reply` says that what its command names is not there. Its command
/// did nothing, so it can run again.
fn nothing_there(reply: &Reply) -> bool {
    match reply {
        Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        } => p.claims.is_empty(),
        Reply::Refused(r) => !r.retryable,
        _ => false,
    }
}

/// A step's prepare (`planner/cross.rs`) whose part carries a consumption
/// half — acks, positions: the engine validates and reserves it here, as it
/// does a transaction's ([`prepare`]), but under the STEP's id, and keeps the
/// reservation until the step finishes, not for `QUEEN_CONSUME_TXN_TTL_MS`
/// ([`Engine::hold_for_step`]). The part's rows ride in its prepare, and its
/// finish writes them. `Some(step)` when this call made the reservation.
///
/// A step this engine already knows as prepared by an earlier leader (its
/// parts pinned) or as finished is not prepared again: the planner answers
/// it as prepared or finished, and a reservation made now would hold parts
/// nobody finishes.
async fn prepare_step(
    engine: &Engine,
    mut c: CatalogCommand,
    deadline: Instant,
) -> Result<(CatalogCommand, Option<RequestId>), Refusal> {
    let CatalogOp::CrossPrepare {
        step,
        cmd,
        deadline_us,
        ..
    } = &mut c.op
    else {
        return Ok((c, None));
    };
    let Ok(t) = postcard::from_bytes::<TxnCommand>(cmd) else {
        // The planner refuses what it cannot read.
        return Ok((c, None));
    };
    if !has_consumption_half(&t) {
        return Ok((c, None));
    }
    let Some(step_id) = crate::frames::uuid_string_to_bytes(step) else {
        return Err(Refusal::client("bad_request", "a step id is a uuid"));
    };
    if engine.recorded(&c.request_id) || engine.step_settled(&step_id) {
        return Ok((c, None));
    }
    let existing = engine.holds_reservation(&step_id);
    let own_id = t.request_id;
    let mut t = t;
    t.request_id = step_id;
    let Command::Transaction(mut t) = prepare(engine, t, deadline, true).await? else {
        unreachable!("prepare answers a transaction");
    };
    t.request_id = own_id;
    let created = (!existing).then_some(step_id);
    match postcard::to_allocvec(&t) {
        Ok(bytes) => *cmd = bytes,
        Err(e) => {
            if let Some(step) = created {
                engine.txn_resolve(step, false);
            }
            return Err(Refusal::client("internal", format!("a step's part: {e}")));
        }
    }
    engine.hold_for_step(&step_id, *deadline_us);
    Ok((c, created))
}

/// The engine's half of a transaction: validated and reserved against its
/// live state, carried by the command as rows (`extra_effects`) and results
/// (`engine_acks`), with the legs the planner no longer plans stripped — but
/// for the positions on partitions that do not exist yet, which the planner
/// creates (their pids are its to allocate) in the same entry. The planner
/// (planner/txn.rs) refuses any other consumption leg and records
/// `engine_acks` as its outcome's acks.
///
/// A cursor somebody else holds ([`RESERVED`]: another transaction reserved
/// it, or a checkpoint still carries its last change) is held for one commit,
/// and the refusal reserved nothing of this transaction: the engine prepares
/// it again, here on the leader, until `deadline` less
/// [`RESERVED_ANSWER_MARGIN`], waiting [`RESERVED_FIRST_WAIT`] first and twice
/// as long each time after, up to [`RESERVED_LONGEST_WAIT`]. Only a cursor
/// held for that whole time is answered `reserved`: a definite refusal,
/// nothing written. Answered at once, it reached every caller of a
/// transaction that met another one on its cursor, though the docs tell them
/// to send it again (2026-11-19: Kafka transactions that commit one group's
/// offsets on the same partitions; the facade turned the refusal into a fatal
/// `INVALID_TXN_STATE`, and a JS worker's handler throws it and nacks its
/// message).
///
/// A step's part (`step`) waits [`STEP_RESERVED_WAIT`] at most, then votes no.
///
/// A queue the engine does not have is refused after a second look, as
/// [`consume`] does.
async fn prepare(
    engine: &Engine,
    mut t: TxnCommand,
    deadline: Instant,
    step: bool,
) -> Result<Command, Refusal> {
    let mut wait = RESERVED_FIRST_WAIT;
    let mut round = 0usize;
    let began = Instant::now();
    let mut unapplied = engine.unapplied();
    let part = loop {
        match engine.txn_prepare(&t, engine.now_us()) {
            Err(r) if r.retryable && r.code == RESERVED => {
                let nap = jittered(wait, &t.request_id, round);
                if step && began.elapsed() + nap > STEP_RESERVED_WAIT {
                    return Err(Refusal::client(
                        crate::rsm::planner::cross::VOTE_BUSY,
                        format!(
                            "a cursor this part sets or acks is held by another step or \
                             transaction for longer than a step's part waits ({} ms): the step \
                             is let go, send it again",
                            STEP_RESERVED_WAIT.as_millis()
                        ),
                    ));
                }
                if Instant::now() + nap + RESERVED_ANSWER_MARGIN >= deadline {
                    return Err(r);
                }
                tokio::time::sleep(nap).await;
                wait = (wait * 2).min(RESERVED_LONGEST_WAIT);
                round += 1;
            }
            Err(r) if !r.retryable => match unapplied.take() {
                Some(index) if engine.wait_applied(index, deadline).await => {}
                _ => return Err(r),
            },
            other => break other?,
        }
    };
    if let Some(part) = part {
        t.acks.clear();
        t.positional_acks.clear();
        t.positions = part.planner_positions;
        t.extra_effects.extend(part.effects);
        t.engine_acks = part.acks;
    }
    Ok(Command::Transaction(t))
}

/// The first wait of a transaction whose cursor somebody else holds
/// ([`prepare`]): a checkpoint is cut every 5 ms and commits within a few,
/// and another transaction's entry within one commit, so the first try again
/// usually finds the cursor free.
const RESERVED_FIRST_WAIT: Duration = Duration::from_millis(2);

/// The longest wait between two tries of a transaction whose cursor
/// somebody else holds: many transactions on one cursor take it one commit
/// each, and a free cursor is seen within this.
const RESERVED_LONGEST_WAIT: Duration = Duration::from_millis(50);

/// How much earlier than its deadline a transaction whose cursor somebody
/// else holds stops trying: its refusal still has to reach the caller, and a
/// follower that forwarded it waits on the same budget, before they give up
/// on it and call the outcome unknown.
const RESERVED_ANSWER_MARGIN: Duration = Duration::from_millis(100);

/// The longest a step's part waits for a cursor somebody else holds before
/// its prepare votes no ([`prepare`]). A transaction's or a checkpoint's
/// hold ends within a commit, but another step's ends only when that step
/// finishes, and that step can be waiting, in another group, for a cursor
/// this one holds: steps that wait on each other wait for ever, as the
/// planner's NO on a key or partition another step holds never waits. Until
/// 2026-12-21 a part waited until its deadline (Jepsen mv-k-sub-txn-move:
/// twelve Kafka commits of one group's offsets over two sub-clusters held
/// each other 30 s, then were refused `retry` with no fault active).
const STEP_RESERVED_WAIT: Duration = Duration::from_millis(200);

/// `wait` less up to half of it, by one of the request id's random bytes
/// (a uuidv7's last eight): transactions that met one held cursor at the
/// same moment do not all try it again at the same moment.
fn jittered(wait: Duration, id: &RequestId, round: usize) -> Duration {
    let b = u32::from(id[8 + round % 8]);
    wait - wait * b / 512
}

/// An answer the engine gives later (a held long-poll, or a claim or an ack
/// waiting for its checkpoint to commit), awaited until `deadline`. An
/// answer the engine let go of without sending (it stopped leading) is a
/// `Retry`: the caller takes the command to whoever leads now.
async fn answer_later(rx: oneshot::Receiver<Reply>, deadline: Instant) -> Result<Reply, RsmError> {
    match tokio::time::timeout(deadline.saturating_duration_since(Instant::now()), rx).await {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(_dropped)) => Ok(Reply::Retry { hint: None }),
        Err(_elapsed) => Err(RsmError::Timeout),
    }
}

/// Submit one command to the batcher and await its [`Reply`] until
/// `deadline`. The sender is dropped once the command is in the channel. A
/// closed channel or an elapsed deadline is a failure the caller maps (I15).
pub(super) async fn to_batcher(
    cmd_tx: CommandTx,
    command: Command,
    deadline: Instant,
    proposed: Option<crate::rsm::batcher::ProposedHook>,
) -> Result<Reply, RsmError> {
    let (mut sub, rx) = Submission::new(command);
    sub.proposed = proposed;
    // The bounded channel absorbs back-pressure; a full channel waits, up to
    // the deadline.
    let remaining = deadline.saturating_duration_since(Instant::now());
    match tokio::time::timeout(remaining, cmd_tx.send(sub)).await {
        Ok(Ok(())) => {}
        Ok(Err(_closed)) => return Err(RsmError::Internal("planner channel closed".into())),
        Err(_elapsed) => return Err(RsmError::Timeout),
    }
    drop(cmd_tx);
    let remaining = deadline.saturating_duration_since(Instant::now());
    match tokio::time::timeout(remaining, rx).await {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(_dropped)) => Err(RsmError::Internal("planner dropped the reply".into())),
        Err(_elapsed) => Err(RsmError::Timeout),
    }
}

/// `QUEEN_CONSUME_CHECKPOINT_MS` (default 5, at least 1): how often the
/// engine's checkpoint is taken and logged. Group commit: every claim and ack
/// the engine answered since the last one rides the next.
pub(crate) fn checkpoint_period() -> Duration {
    static MS: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
        crate::config::env_u64("QUEEN_CONSUME_CHECKPOINT_MS")
            .unwrap_or(5)
            .clamp(1, 60_000)
    });
    Duration::from_millis(*MS)
}

/// How often the engine's clock runs ([`Engine::tick`]): held long-polls'
/// deadlines, lease expiries, delayed readiness, the leader lease.
const TICK_EVERY: Duration = Duration::from_millis(10);

/// The engine's clock, on every node (only a leader's engine has anything to
/// do): every [`checkpoint_period`] the checkpoint is taken and its commands
/// go to the batcher as they are ([`Command::Effects`], never through the
/// engine again); their replies are awaited off the ticker, so the next
/// checkpoint can be taken while one is in flight, and the engine learns
/// whether each committed ([`Engine::checkpoint_resolved`]). Every
/// [`TICK_EVERY`] the engine's clock runs. The sender is held weakly, so the
/// ticker never keeps a stopping facade's batcher alive; it ends with it.
pub(super) fn spawn_ticker(engine: Arc<Engine>, cmd_tx: &CommandTx) {
    let weak = cmd_tx.downgrade();
    tokio::spawn(async move {
        let mut every = tokio::time::interval(checkpoint_period());
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ticked = Instant::now();
        loop {
            // The tick, or sooner when an answer waits on a change and no
            // checkpoint is in flight ([`Engine::want_checkpoint`]).
            tokio::select! {
                _ = every.tick() => {}
                _ = engine.checkpoint_wanted() => {}
            }
            let Some(tx) = weak.upgrade() else {
                break;
            };
            let now = engine.now_us();
            if ticked.elapsed() >= TICK_EVERY {
                ticked = Instant::now();
                engine.tick(now);
            }
            let Some(cp) = engine.take_checkpoint(now) else {
                continue;
            };
            let ticket = cp.ticket;
            let mut replies = Vec::with_capacity(cp.commands.len());
            let mut sent = true;
            for fx in cp.commands {
                let (sub, rx) = Submission::new(Command::Effects(fx));
                if tx.send(sub).await.is_err() {
                    sent = false;
                    break;
                }
                replies.push(rx);
            }
            drop(tx);
            if !sent {
                engine.checkpoint_resolved(ticket, false);
                break;
            }
            let engine = engine.clone();
            tokio::spawn(async move {
                let mut committed = true;
                for rx in replies {
                    committed &= matches!(rx.await, Ok(Reply::Done { .. }));
                }
                engine.checkpoint_resolved(ticket, committed);
            });
        }
    });
}
