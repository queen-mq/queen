//! Pops — the port of the planner's `004_log_pop` (`planner/pop.rs` at
//! 08050fed): pinned, wildcard and discovery claims sharing one budget, the
//! width (`max_parts`), first-contact registration and seeding by the
//! subscription instant, conflation (the newest frame, leasing the whole
//! span), delayed processing and the window buffer, the lease, auto-ack, the
//! delivery attempt, the empty-partition seal, and `deadline_us` (never claim
//! for a pop nobody can receive).
//!
//! What changes from the planner: the ready ring is the engine's own (a part
//! is armed by an append, a released lease, an expired one or a hold running
//! out), and a long-poll pop that finds nothing is held here ([`super::wait`]).

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::sync::oneshot;

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::effect::Pid;
use crate::rsm::entry::{Outcome, PopClaim, PopOutcome};
use crate::rsm::planner::{PopCommand, Refusal, MAX_PARTS_AUTO};
use crate::rsm::store::{Reads, Store, StoreError, TypedReads};

use super::checkpoint::Deps;
use super::frames::{ColdNeed, Frames};
use super::load::{contiguous, registration_meta, Seed};
use super::state::{
    lock, schedule, shard_of, Gid, Group, GroupCfg, Held, Lease, Load, Shard, Waiter, SHARDS,
};
use super::{Engine, SEC_US};

type Result<T> = std::result::Result<T, StoreError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Wildcard,
    Pinned,
    Discover,
}

/// Arm `(gid, pid)`: into the ready list when claimable now, or a timer when
/// a lease or a hold ends later. `true` when it became ready: the caller
/// wakes the group. A part still in the ready list from before a claim
/// ([`Part::ready_stale`](super::state::Part::ready_stale)) that is claimable
/// again stays where it is and answers `true` too.
pub(crate) fn arm(sh: &mut Shard, gid: Gid, pid: Pid, now_us: i64, grace_us: i64) -> bool {
    let Shard {
        pids,
        groups,
        timers,
        idle,
        idle_us,
        ..
    } = sh;
    let (Some(pi), Some(gs)) = (pids.get(&pid), groups.get_mut(&gid)) else {
        return false;
    };
    let Some(part) = gs.parts.get_mut(&pid) else {
        return false;
    };
    if (part.queued && !part.ready_stale) || part.reserved.is_some() {
        return false;
    }
    if part.cur.leased(now_us, grace_us) {
        if let Some(t) = part.cur.lease_until(grace_us) {
            schedule(timers, part, t, gid, pid);
        }
        return false;
    }
    if pi.tail <= part.cur.committed && part.seed_ts.is_none() {
        // Caught up. A part that holds nothing gets its idle look
        // ([`super::unload`]).
        super::unload::arm_idle(idle, part, Some(pi), &gs.g, *idle_us, now_us, gid, pid);
        return false;
    }
    if part.ready_at > now_us {
        let t = part.ready_at;
        schedule(timers, part, t, gid, pid);
        return false;
    }
    part.ready_at = 0;
    if part.queued {
        // Still in the ready list: claimable again, and news to the group.
        part.ready_stale = false;
        gs.news(pid);
        return true;
    }
    part.queued = true;
    gs.ready.push_back(pid);
    gs.g.ready_n.fetch_add(1, Ordering::AcqRel);
    // L5: its look at the end of the idle window: still waiting there,
    // unclaimed and unchanged, it becomes a cold entry in its slot
    // ([`super::unload::idle_due_within`]). A part keeps ONE wheel entry
    // (2026-11-25: two per part cost the clock work 2.5 times its share), so
    // one already filed is its look: it files the part again if it is due
    // too early.
    if *idle_us > 0 && gs.g.whole.load(Ordering::Acquire) {
        part.idle_ver = part.ver;
        part.idle_since_us = now_us;
        if part.idle_at == 0 {
            let due = now_us.saturating_add(*idle_us);
            part.idle_at = due;
            idle.push(due, gid, pid);
        }
    }
    gs.news(pid);
    true
}

/// What one claim attempt did.
pub(crate) enum Claimed {
    /// Delivered: the claim, the frames it took, the bytes their rows say
    /// they weigh, and whether the pop's byte budget is spent with them.
    Took(PopClaim, i64, u64, bool),
    /// Nothing now; claimable again from this instant (a delay, a window).
    Hold(i64),
    /// Nothing (caught up, leased, or a seal that moved the cursor).
    Nothing,
    /// The claim needs frames that have no row any more, and the queue log
    /// is not read under the shard lock ([`Frames::defer_cold`]): nothing
    /// was claimed, the pop reads them with the lock released and claims
    /// again ([`Engine::claim_cold`]).
    Cold(ColdNeed),
}

/// The claim knobs of one pop.
pub(crate) struct ClaimReq<'a> {
    pub worker: &'a Arc<str>,
    pub lease_seconds: i32,
    pub auto_ack: bool,
    pub conflate: bool,
    pub skip_window: bool,
}

/// A pop command's message budget, at least one and at most
/// `QUEEN_POP_MAX_BATCH`: the leader also plans commands a follower (maybe an
/// older build) forwarded, so the route's clamp is not the only one.
fn budget_of(b: i32) -> i64 {
    (b.max(1) as i64).min(crate::frames::pop_max_batch() as i64)
}

/// Claim frames of ONE part for one group — the claim core (004
/// `log_pop_v1`, the planner's `claim_one`). Mutates the part in place and
/// marks it changed when it delivered (or sealed).
#[allow(clippy::too_many_arguments)]
pub(crate) fn claim_one<R: Reads + ?Sized>(
    fr: &Frames<'_, R>,
    sh: &mut Shard,
    gid: Gid,
    pid: Pid,
    cfg: &GroupCfg,
    req: &ClaimReq<'_>,
    budget: i64,
    bytes_used: u64,
    now: i64,
    grace: i64,
) -> Result<Claimed> {
    let Shard {
        pids,
        groups,
        workers,
        dirty,
        ..
    } = sh;
    let (Some(pi), Some(gs)) = (pids.get(&pid), groups.get_mut(&gid)) else {
        return Ok(Claimed::Nothing);
    };
    let Some(part) = gs.parts.get_mut(&pid) else {
        return Ok(Claimed::Nothing);
    };
    if part.reserved.is_some() || !fr.available() {
        return Ok(Claimed::Nothing);
    }
    let budget = budget.max(1);
    let tail = pi.tail;
    let log_start = pi.log_start;
    let conflate = cfg.conflates(req.conflate);
    let q = &cfg.queue;
    let has_live = tail >= log_start as i64;

    if part.cur.leased(now, grace) {
        return Ok(Claimed::Nothing);
    }
    // A `failed` ack's `retryDelay`: the part's next batch starts with the
    // failed message, and none of it goes out before the delay ends, to a
    // named pop either (`ready_at` times only the ready list).
    if part.retry_at > now {
        return Ok(Claimed::Hold(part.retry_at));
    }
    part.retry_at = 0;

    // A first contact whose seed moves (an instant in the future).
    if let Some(ts) = part.seed_ts {
        let floor = log_start as i64 - 1;
        let s = fr
            .seed_from_ts(pid, log_start, tail, ts)?
            .max(floor)
            .max(-1);
        part.cur.committed = s;
        if ts <= now {
            part.seed_ts = None;
        }
    }

    let committed = part.cur.committed;
    let wanted = committed + 1;
    let deadline = (q.delayed_processing > 0).then(|| now - q.delayed_processing as i64 * SEC_US);
    let fresh = |c: i64| deadline.is_none_or(|d| c <= d);

    let mut taken: i64 = 0;
    let mut start: Option<i64> = None;
    let mut last: i64 = -1;
    let mut hold: Option<i64> = None;
    let mut run: Vec<(u64, [u8; 16])> = Vec::new();
    // The pop answer's byte budget (`QUEEN_POP_MAX_BYTES`), shared by every
    // claim of the pop: an append's `txns` row says what it retains, and its
    // messages weigh the append's average. An append whose row does not say
    // (an older row, one read from the queue log) is not weighed here; the
    // render stops at the same budget for those.
    let max_bytes = crate::frames::pop_max_bytes() as u64;
    let mut bytes: u64 = 0;
    let mut full = false;
    // Of `avail` messages weighing `w` each, how many fit in what is left,
    // and whether that spends the budget. A claim always takes its first
    // message, whatever it weighs: a part handed to a claim that takes
    // nothing would leave the ready ring with its messages waiting. So a pop
    // goes past the budget by one message at most, and stops there.
    let fit = |avail: i64, w: Option<u64>, bytes: u64, taken: i64| -> (i64, bool) {
        let Some(w) = w.filter(|w| *w > 0) else {
            return (avail, false);
        };
        let left = max_bytes.saturating_sub(bytes_used.saturating_add(bytes));
        let k = (left / w).min(i64::MAX as u64) as i64;
        let spent = k <= avail;
        let k = if taken == 0 { k.max(1) } else { k };
        (avail.min(k), spent)
    };
    let weight = |s: &super::frames::Seg| s.bytes.map(|b| b / (s.end - s.base + 1).max(1));

    if has_live && tail >= wanted {
        let from = wanted.max(log_start as i64).max(0) as u64;
        // The frames it starts at have no row any more: they are in the
        // queue log, which is not read under this lock. Known here without a
        // scan when the engine already saw the watermark (the walk finds it
        // out by itself otherwise).
        if fr.defer_cold && !conflate && from < pi.rows_start && !fr.has_ready(pid) {
            return Ok(Claimed::Cold(ColdNeed { pid, from }));
        }
        // window_buffer: a partition just written holds its frames for the
        // group, at most until the first of them is window_buffer seconds old.
        if q.window_buffer > 0 && !req.skip_window {
            if let Some(c) = window_hold(fr, pid, from, q.window_buffer as i64 * SEC_US, now)? {
                return Ok(c);
            }
        }
        if conflate {
            // ONE backward step to the newest fresh segment: its last frame is
            // served, (committed, its end] is leased.
            match fr.newest_fresh(pid, from, tail, &fresh, deadline)? {
                Some(head) if head.end as i64 >= wanted => {
                    taken = 1;
                    start = Some(wanted);
                    last = head.end as i64;
                }
                _ => {
                    if deadline.is_some() {
                        let first = fr.gather(pid, from, 1, tail, &|_| true, false)?;
                        if let Some(need) = fr.take_cold_need() {
                            return Ok(Claimed::Cold(need));
                        }
                        if let Some(s) = first.iter().find(|s| s.base >= log_start) {
                            hold = Some(s.created_at_us + q.delayed_processing as i64 * SEC_US);
                        }
                    }
                }
            }
        } else {
            let gathered = fr.gather(pid, from, budget, tail, &fresh, !req.auto_ack)?;
            // What a deferred walk handed over is partial: nothing is
            // claimed from it (a hole in it would read as a retention gap).
            if let Some(need) = fr.take_cold_need() {
                return Ok(Claimed::Cold(need));
            }
            let segs: Vec<_> = gathered
                .into_iter()
                .filter(|s| s.base >= log_start && s.base as i64 <= tail)
                .collect();
            // Head probe: the greatest base <= wanted.
            if let Some(h) = segs.iter().rev().find(|s| (s.base as i64) <= wanted) {
                if h.end as i64 >= wanted {
                    if fresh(h.created_at_us) {
                        let avail = h.end as i64 - wanted + 1;
                        let (take, over) = fit(avail.min(budget), weight(h), bytes, taken);
                        full |= over;
                        bytes += take as u64 * weight(h).unwrap_or(0);
                        taken = take;
                        if take > 0 {
                            start = Some(wanted);
                            last = wanted + take - 1;
                        }
                    } else {
                        hold = Some(h.created_at_us + q.delayed_processing as i64 * SEC_US);
                    }
                }
            }
            if taken < budget && hold.is_none() && !full {
                for s in segs.iter().filter(|s| s.base as i64 > wanted) {
                    if !fresh(s.created_at_us) {
                        if taken == 0 {
                            hold = Some(s.created_at_us + q.delayed_processing as i64 * SEC_US);
                        }
                        break; // created_at monotone: everything after is deferred too
                    }
                    let avail = s.end as i64 - s.base as i64 + 1;
                    let (take, over) = fit(avail.min(budget - taken), weight(s), bytes, taken);
                    full |= over;
                    if take <= 0 {
                        break;
                    }
                    if start.is_none() {
                        start = Some(s.base as i64); // retention gap: the batch starts here
                    }
                    taken += take;
                    bytes += take as u64 * weight(s).unwrap_or(0);
                    last = s.base as i64 + take - 1;
                    if taken >= budget || full {
                        break;
                    }
                }
            }
            if taken > 0 && !req.auto_ack {
                let lo = start.expect("taken") as u64;
                for s in &segs {
                    if let Some(hs) = &s.hashes {
                        for (i, h) in hs.iter().enumerate() {
                            let off = s.base + i as u64;
                            if off >= lo && off as i64 <= last {
                                run.push((off, *h));
                            }
                        }
                    }
                }
            }
        }
    }

    if taken == 0 {
        // Empty-partition seal: every segment was removed by retention, so
        // last_offset > committed would hold for ever. Seal to the tail, but
        // only with no live segment at all (a deferred one must not be
        // skipped).
        if tail > part.cur.committed && !has_live {
            part.cur.committed = tail;
            part.seed_ts = None;
            touch(part, dirty, pid, gid);
        }
        return Ok(match hold {
            Some(h) => Claimed::Hold(h),
            None => Claimed::Nothing,
        });
    }

    let start_off = start.expect("taken > 0 implies a start") as u64;
    let (read_start, read_end) = if conflate {
        (last as u64, last as u64)
    } else {
        (start_off, last as u64)
    };
    let delivery_attempt: u32;
    let lease_expires: Option<i64>;
    let old_worker = part.cur.worker().map(str::to_string);
    if req.auto_ack {
        part.cur.committed = last;
        part.cur.release();
        part.cur.total_consumed += taken as u64;
        delivery_attempt = 1;
        lease_expires = None;
    } else {
        // Attempt tracking: the SAME first offset as the previous non-auto
        // delivery is a redelivery; anywhere else resets to 1. The retry
        // budget is charged only by an explicit `failed`, never by an expiry.
        part.cur.attempt_count = if part.cur.attempt_offset == Some(start_off) {
            part.cur.attempt_count + 1
        } else {
            1
        };
        part.cur.attempt_offset = Some(start_off);
        let exp = now + req.lease_seconds.max(1) as i64 * SEC_US;
        let (frames_lo, frames, delivered) = if conflate {
            let d: Vec<[u8; 16]> = fr
                .hashes(pid, read_end, read_end)?
                .into_iter()
                .map(|(_, h)| h)
                .collect();
            (0, Vec::new(), d)
        } else {
            let mut seen: HashSet<[u8; 16]> = HashSet::with_capacity(run.len());
            let delivered: Vec<[u8; 16]> = run
                .iter()
                .filter(|(o, _)| *o >= read_start && *o <= read_end)
                .map(|(_, h)| *h)
                .filter(|h| seen.insert(*h))
                .collect();
            if contiguous(&run, start_off, last as u64) {
                (start_off, run.iter().map(|(_, h)| *h).collect(), delivered)
            } else {
                (0, Vec::new(), delivered)
            }
        };
        part.cur.lease = Some(Lease {
            worker: req.worker.clone(),
            batch_end: last as u64,
            expires_us: exp,
            acquired_us: Some(now),
            conflated: conflate,
            delivered,
            frames_lo,
            frames,
            foreign: false,
        });
        delivery_attempt = part.cur.attempt_count.max(1);
        lease_expires = Some(exp);
    }
    part.seed_ts = None;
    touch(part, dirty, pid, gid);
    if let Some(w) = old_worker {
        if let Some(set) = workers.get_mut(w.as_str()) {
            set.remove(&(pid, gid));
            if set.is_empty() {
                workers.remove(w.as_str());
            }
        }
    }
    if lease_expires.is_some() && !req.worker.is_empty() {
        workers
            .entry(req.worker.clone())
            .or_default()
            .insert((pid, gid));
    }
    Ok(Claimed::Took(
        PopClaim {
            pid,
            start_offset: read_start,
            end_offset: read_end,
            worker: req.worker.to_string(),
            lease_expires_at_us: lease_expires,
            delivery_attempt,
            conflated: conflate,
        },
        taken,
        bytes,
        full,
    ))
}

/// The window buffer of a part whose next frame for the group is `from`
/// (`win` in µs): `Hold(t)` while the partition was written within the last
/// `win` and the append holding `from`, the oldest waiting, is younger than
/// `win` (`t`: that append's stamp plus `win`); `Cold` when that append has
/// no row ([`Frames::defer_cold`]); `None` when nothing holds the part.
///
/// A burst shorter than the window is one batch, and steady writes give a
/// batch each time the oldest waiting message turns `win` old: the hold ends
/// at `min(newest + win, oldest + win)`, which is `oldest + win`. Before
/// 2026-10-16 it ended at `newest + win` (a quiet debounce), so a partition
/// written more often than every `win` delivered nothing at all.
///
/// The stamps are the stored ones: every leader ends a hold at the same
/// instant. A quiet partition costs the head read; one written within the
/// window also reads the `txns` row holding `from`.
fn window_hold<R: Reads + ?Sized>(
    fr: &Frames<'_, R>,
    pid: Pid,
    from: u64,
    win: i64,
    now: i64,
) -> Result<Option<Claimed>> {
    let newest = match fr.r.partition_head(pid)? {
        Some(h) if h.last_offset >= h.log_start as i64 => h.last_created_at_us,
        _ => return Ok(None),
    };
    if newest <= now - win {
        return Ok(None);
    }
    let oldest = fr.created_at(pid, from)?;
    if let Some(need) = fr.take_cold_need() {
        return Ok(Some(Claimed::Cold(need)));
    }
    Ok(oldest
        .filter(|o| *o > now - win)
        .map(|o| Claimed::Hold(o + win)))
}

/// Mark a part changed (its row goes to the next checkpoint).
pub(crate) fn touch(
    part: &mut super::state::Part,
    dirty: &mut Vec<(Pid, Gid)>,
    pid: Pid,
    gid: Gid,
) -> u64 {
    part.ver += 1;
    part.has_row = true;
    part.delete_row = false;
    if !part.dirty {
        part.dirty = true;
        dirty.push((pid, gid));
    }
    part.ver
}

/// The widest claim the autopilot picks (partitions per pop).
const AUTO_WIDTH_MAX: usize = 64;

/// How many partitions a pop of `g` may claim: the client's `max_parts` (`0`:
/// unlimited), or, for [`MAX_PARTS_AUTO`] (the pop autopilot left the width to
/// the broker), a width chosen here from exact state: the group's partitions
/// ready now, shared among its pops waiting and this one, 1 to 64. Only the
/// leader holds that count, so a pop a follower forwards is sized here too
/// (2026-09-30: a follower read it from `pending` rows every node kept; with
/// those gone it fell back to one partition, and its consumers fell behind).
pub(crate) fn width(c: &PopCommand, g: &Group) -> usize {
    match c.max_parts {
        MAX_PARTS_AUTO => {
            let ready = g.ready_n.load(Ordering::Acquire);
            let pops = g.waiting.load(Ordering::Acquire) + 1;
            ready.div_ceil(pops).clamp(1, AUTO_WIDTH_MAX)
        }
        n if n <= 0 => usize::MAX,
        n => n as usize,
    }
}

/// The refusal of a pop of `g`'s queue when the group filters that queue: it
/// reads a hidden queue of its own ([`crate::rsm::route`]), and the node that
/// sent the pop does not know it yet. Until 2026-12-23 the queue itself was
/// popped: the group got a message that its `where` refuses, and its row or
/// its cursor stayed on a queue that it does not read.
///
/// Only a group that is not registered on the queue is looked up in the
/// queue's list of readers: a registered one reads the queue whole, and its
/// `where` is refused.
fn filters_its_queue(g: &Group) -> Option<Refusal> {
    let cfg = g.cfg();
    if cfg.meta.is_some() || !cfg.queue.has_readers() {
        return None;
    }
    let own = crate::rsm::route::hidden_queue(&g.queue, &g.name);
    let filters = cfg.queue.route().is_some_and(|r| r.readers.contains(&own));
    filters.then(|| {
        Refusal::retry(
            crate::rsm::route::GROUP_FILTERS,
            format!(
                "group {} filters {}, and the node that sent this pop has not applied that yet; \
                 send the pop again",
                g.name, g.queue
            ),
        )
    })
}

/// Whether nobody can receive this pop's answer any more (P1.2).
pub(crate) fn expired(cmd: &PopCommand, now_us: i64, margin_us: i64) -> bool {
    cmd.deadline_us > 0 && now_us.saturating_add(margin_us) > cmd.deadline_us
}

/// The claims of one walk and what the answer waits on.
#[derive(Default)]
pub(crate) struct Walk {
    pub claims: Vec<PopClaim>,
    pub deps: Deps,
    /// Parts whose claim needs the queue log ([`Claimed::Cold`]): still
    /// armed, to be read with no lock held and claimed again.
    pub cold: Vec<ColdNeed>,
    /// Such parts were left after the last round: the pop is not parked on
    /// them (nothing would wake it), it is answered `Retry`.
    pub cold_left: bool,
    /// What the claims took, in stored bytes, as far as the rows say
    /// (`QUEEN_POP_MAX_BYTES`).
    pub bytes: u64,
    /// The pop's byte budget is spent: no further claim.
    pub bytes_full: bool,
}

/// How many times one pop reads cold frames and claims again before it
/// leaves what is left to the next pop.
const COLD_ROUNDS: usize = 4;

/// Run `f`, which reads files that may not be in memory, without holding up
/// the async runtime: a pop is served on the worker thread of its request,
/// and on a multi-threaded runtime that worker's other tasks move to another
/// thread first. Anywhere else (the engine's own threads, a test on a
/// current-thread runtime) `f` just runs.
fn off_runtime<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

impl Engine {
    /// Whether the group `c` names conflates ([`GroupCfg::conflates`]): the
    /// one the look stopped at, else the registry's. A group this engine does
    /// not hold is not registered, or not looked at yet: the request's own
    /// value.
    fn conflates(&self, c: &PopCommand, place: Option<&Place>) -> bool {
        if let Some(p) = place {
            return p.g.cfg().conflates(c.conflate);
        }
        let g = super::state::read(&self.reg).get(&c.tenant, &c.queue, &c.group);
        g.map_or(c.conflate, |g| g.cfg().conflates(c.conflate))
    }

    /// A pop command (the three entry points).
    pub(crate) fn pop(
        &self,
        c: &PopCommand,
        kind: Kind,
        now: i64,
        sink: &mut Option<oneshot::Sender<Reply>>,
    ) -> std::result::Result<Option<Reply>, Refusal> {
        if expired(c, now, self.k.margin_us) {
            return Ok(Some(Engine::empty_pop(self.conflates(c, None))));
        }
        let qlog = self.log_reader();
        let gen = self.gen.load(Ordering::Acquire);
        let res = self.store.read(|r| {
            let fr = self.frames_deferring(r, &qlog);
            match kind {
                Kind::Discover => self.pop_discover(r, &fr, c, now, sink),
                Kind::Wildcard => self.pop_queue(r, &fr, c, now, sink, None),
                Kind::Pinned => {
                    let Some(name) = c.partition.as_deref() else {
                        return Ok(PopStep::Refuse(Refusal::client(
                            "bad_request",
                            "a pinned pop needs a partition",
                        )));
                    };
                    self.pop_pinned(r, &fr, c, name, now, sink)
                }
            }
        });
        let step = res.map_err(Refusal::from_store)?;
        if self.gen.load(Ordering::Acquire) != gen {
            return Ok(Some(Reply::Retry { hint: None }));
        }
        match step {
            PopStep::Taken => Ok(None),
            PopStep::Refuse(r) => Err(r),
            PopStep::Walked(walk, mut place) => {
                let Walk {
                    claims,
                    deps,
                    cold_left,
                    ..
                } = walk;
                if cold_left && claims.is_empty() && deps.rows.is_empty() {
                    // Frames it needs are still being read from the queue
                    // log: asked again, not parked.
                    return Ok(Some(Reply::Retry { hint: None }));
                }
                if claims.is_empty() && deps.rows.is_empty() {
                    // Nothing: hold a long poll (its group's registration
                    // commits meanwhile), answer the rest empty — once a
                    // registration it made is durable.
                    let waits = c.wait && kind != Kind::Discover && sink.is_some();
                    if let Some(place) = place.take_if(|_| waits) {
                        if let Some(tx) = sink.take() {
                            #[cfg(test)]
                            self.parking();
                            self.park(place, c.clone(), tx, now);
                            return Ok(None);
                        }
                    }
                    if deps.cats.is_empty() {
                        let on = self.conflates(c, place.as_ref());
                        return Ok(Some(Engine::empty_pop(on)));
                    }
                }
                let conflation = claims.is_empty().then(|| self.conflates(c, place.as_ref()));
                let reply = Reply::Done {
                    outcome: Outcome::Pop(PopOutcome { claims, conflation }),
                    at: None,
                };
                Ok(self.answer(reply, deps, sink))
            }
        }
    }

    /// A wildcard pop of one queue (`queue` overrides the command's, for a
    /// discovery walk): register the group on first contact, load it whole,
    /// claim its ready parts sharing the budget.
    fn pop_queue<R: Reads + ?Sized>(
        &self,
        r: &R,
        fr: &Frames<'_, R>,
        c: &PopCommand,
        now: i64,
        sink: &mut Option<oneshot::Sender<Reply>>,
        queue: Option<&str>,
    ) -> Result<PopStep> {
        let queue = queue.unwrap_or(&c.queue);
        let mut deps = Deps::default();
        let g = match self.group_for(r, &c.tenant, queue, &c.group)? {
            Some(g) => g,
            None => {
                // The namespace fence (`planner/catalog.rs`): a queue that
                // does not exist here, which the catalog gives to another
                // group, is that group's to serve — said, not answered empty
                // for ever; a namespace group never makes one.
                let may_make = match crate::rsm::planner::catalog::absent_queue_here_committed(
                    r,
                    &self.place(),
                    &c.tenant,
                    queue,
                )? {
                    Ok(may) => may,
                    Err(refused) => return Ok(PopStep::Refuse(refused)),
                };
                // A wildcard pop MAY create a missing queue (004 ≈1046) so the
                // group can register against it; without a create config it
                // answers empty.
                let Some(create) = c.create_cfg.as_ref().filter(|_| may_make) else {
                    return Ok(PopStep::Walked(Walk::default(), None));
                };
                let mut q = create.clone();
                q.created_at_us = now;
                // A queue's label is its namespace: never one that is not
                // active here, as for the queue a push makes. Until 2026-12-23
                // it was, and with the label of a namespace whose moved copy is
                // still kept here the guard refused this group's registration
                // at every checkpoint. A checkpoint settles as one: what else
                // it carried, acks of other tenants too, was not answered
                // either.
                q.namespace = crate::rsm::planner::catalog::first_contact_label_committed(
                    r,
                    &self.place(),
                    &c.tenant,
                    q.namespace.take(),
                )?;
                let g = self.intern(
                    &c.tenant,
                    queue,
                    &c.group,
                    GroupCfg {
                        queue: q.clone(),
                        meta: None,
                    },
                    Load::Full,
                );
                if g.cfg().meta.is_none() {
                    let meta = registration_meta(&c.namespace, &c.task, &c.sub, c.conflate, now);
                    let v = self.register(&g, meta, Some(q));
                    deps.cats.push((g.clone(), v));
                }
                let w = Walk {
                    claims: Vec::new(),
                    deps,
                    ..Walk::default()
                };
                let place = Place::of(&g, None);
                return Ok(PopStep::Walked(w, Some(place)));
            }
        };
        let place = Place::of(&g, None);
        if g.cfg().meta.is_none() {
            if let Some(refused) = filters_its_queue(&g) {
                return Ok(PopStep::Refuse(refused));
            }
            // First contact (§8, 004 the-registrar): one GroupUpsert built from
            // the pop-carried intent.
            let meta = registration_meta(&c.namespace, &c.task, &c.sub, c.conflate, now);
            let v = self.register(&g, meta, None);
            deps.cats.push((g.clone(), v));
        } else if let Some(v) = self.cat_pending(&g) {
            deps.cats.push((g.clone(), v));
        }
        if !self.ensure_full(&g, c, sink, Kind::Wildcard, now)? {
            return Ok(PopStep::Taken);
        }
        self.attach_late(r, fr, &g, now)?;
        let mut walk = Walk {
            claims: Vec::new(),
            deps,
            ..Walk::default()
        };
        let budget = budget_of(c.budget);
        let max_parts = width(c, &g);
        self.walk_group(fr, &g, c, now, budget, max_parts, &mut walk)?;
        Ok(PopStep::Walked(walk, Some(place)))
    }

    /// The group's catalog version still owed to the log, if any.
    fn cat_pending(&self, g: &Arc<Group>) -> Option<u64> {
        let st = lock(&g.st);
        (st.cat_ver > st.cat_durable).then_some(st.cat_ver)
    }

    /// Make sure the group holds its whole queue; `false` when a load had to
    /// start (the command is held in the group and re-run when it ends).
    fn ensure_full(
        &self,
        g: &Arc<Group>,
        c: &PopCommand,
        sink: &mut Option<oneshot::Sender<Reply>>,
        kind: Kind,
        now: i64,
    ) -> Result<bool> {
        // L5: a long-poll wildcard pop is not held through the load: it
        // claims from what the load queued so far, and parks when that is
        // nothing; the load wakes the group as it queues more (a load of
        // millions of partitions took 6-9 s, every pop of the group held for
        // all of it, 2026-11-30). A `wait=false` pop stays held: answered
        // empty mid-load it would read as "nothing to do". The registrar's
        // bulk seed needs the whole queue: held too.
        let (start, serve) = {
            let mut st = lock(&g.st);
            let serve = kind == Kind::Wildcard && c.wait && !st.bulk_pending;
            match st.load {
                Load::Full => return Ok(true),
                Load::Loading => (false, serve),
                Load::Partial => {
                    st.load = Load::Loading;
                    g.sync_whole(&st);
                    (true, serve)
                }
            }
        };
        if serve {
            if start {
                self.spawn_load(g.clone());
            }
            return Ok(true);
        }
        let Some(tx) = sink.take() else {
            return Ok(true);
        };
        let cmd = match kind {
            Kind::Wildcard => Command::PopWildcard(c.clone()),
            Kind::Pinned => Command::PopPinned(c.clone()),
            Kind::Discover => Command::PopDiscover(c.clone()),
        };
        {
            let mut st = lock(&g.st);
            if st.load == Load::Full {
                // Finished in between: run it here after all.
                drop(st);
                *sink = Some(tx);
                return Ok(true);
            }
            st.held.push(Held {
                cmd,
                sink: tx,
                at_us: now,
            });
        }
        if start {
            self.spawn_load(g.clone());
        }
        Ok(false)
    }

    /// Claim the group's ready parts, shard by shard from a rotating start,
    /// sharing `budget` frames and `max_parts` claims.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn walk_group<R: Reads + ?Sized>(
        &self,
        fr: &Frames<'_, R>,
        g: &Arc<Group>,
        c: &PopCommand,
        now: i64,
        mut budget: i64,
        max_parts: usize,
        walk: &mut Walk,
    ) -> Result<()> {
        let cfg = g.cfg();
        let grace = self.grace();
        let worker: Arc<str> = Arc::from(c.worker.as_str());
        let req = ClaimReq {
            worker: &worker,
            lease_seconds: c.lease_seconds,
            auto_ack: c.auto_ack,
            conflate: c.conflate,
            skip_window: c.skip_window_debounce,
        };
        let start = g.rr.fetch_add(1, Ordering::Relaxed);
        let mut claimed = 0usize;
        // A part whose claim needs the queue log counts as a claim to come
        // (`walk.cold`): a pass stops once the claims made and those to come
        // fill the pop's width. Without that a pop of a group far behind
        // would visit every ready part, and read ahead for each of them.
        // When the claims to come did not all happen (another pop took the
        // part while this one read), the ready parts after them get a pass.
        let mut passes = 0;
        loop {
            passes += 1;
            for i in 0..SHARDS {
                if budget <= 0 || claimed + walk.cold.len() >= max_parts {
                    break;
                }
                let si = (start + i) % SHARDS;
                let mut guard = self.shard(si);
                let Some(gs) = guard.groups.get_mut(&g.id) else {
                    continue;
                };
                let mut n = gs.ready.len();
                while n > 0 {
                    if budget <= 0 || claimed + walk.cold.len() >= max_parts {
                        break;
                    }
                    let sh = &mut *guard;
                    let Some(gs) = sh.groups.get_mut(&g.id) else {
                        break;
                    };
                    let Some(&pid) = gs.ready.front() else {
                        break;
                    };
                    // (`is_empty` first: no hashing on the path of a group
                    // with no cold entry, the steady state.)
                    if !gs.cold.is_empty() && gs.cold.contains(&pid) {
                        // A cold entry: its part is built where it sits, with
                        // the lock released ([`Engine::ensure_part`] reads the
                        // store), then the walk looks at the same place again
                        // and claims it as any part. One that turns out to
                        // have nothing to claim (a lease, its row moved)
                        // leaves the list and is armed as usual.
                        drop(guard);
                        let ok = self.ensure_part(fr.r, fr, g, pid, Seed::Policy, now)?;
                        guard = self.shard(si);
                        // One visit of a slot always makes progress: a pid
                        // still cold here (gone: deleted, or the group was
                        // dropped; or, a bug, a part inserted somewhere that
                        // forgot the cold entry) leaves the cold set and its
                        // slot, else the walk would spin on the front.
                        if let Some(gs) = guard.groups.get_mut(&g.id) {
                            if gs.forget_cold(pid) {
                                debug_assert!(
                                    !(ok && gs.parts.contains_key(&pid)),
                                    "pid {pid} both a part and a cold entry"
                                );
                                if gs.ready.front() == Some(&pid) {
                                    gs.ready.pop_front();
                                    g.unready();
                                }
                                n -= 1;
                            }
                        }
                        continue;
                    }
                    n -= 1;
                    gs.ready.pop_front();
                    g.unready();
                    match gs.parts.get_mut(&pid) {
                        // A ghost slot ([`super::state::GroupShard::forget_cold`]),
                        // or a second slot of a part queued elsewhere.
                        None => continue,
                        Some(p) if !p.queued => continue,
                        Some(p) => {
                            p.queued = false;
                            p.ready_stale = false;
                        }
                    }
                    self.claim_into(fr, sh, g.id, pid, &cfg, &req, &mut budget, now, grace, walk)?;
                    if walk.claims.last().is_some_and(|cl| cl.pid == pid) {
                        claimed += 1;
                    }
                }
                if let Some(gs) = guard.groups.get_mut(&g.id) {
                    super::unload::give_back(gs);
                }
            }
            if walk.cold.is_empty() {
                // The pass ended on the budget, the width, or the last
                // ready part.
                return Ok(());
            }
            self.claim_cold(
                fr,
                g.id,
                &cfg,
                &req,
                &mut budget,
                max_parts,
                &mut claimed,
                now,
                grace,
                walk,
            )?;
            if budget <= 0 || claimed >= max_parts || walk.cold_left {
                return Ok(());
            }
            if passes >= COLD_ROUNDS {
                // Ready parts may be left that no pass reached: a pop with
                // nothing to show for it asks again instead of parking.
                walk.cold_left = true;
                return Ok(());
            }
        }
    }

    /// One claim attempt on a part, recording the claim and its dependency,
    /// or re-arming the part for later.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn claim_into<R: Reads + ?Sized>(
        &self,
        fr: &Frames<'_, R>,
        sh: &mut Shard,
        gid: Gid,
        pid: Pid,
        cfg: &GroupCfg,
        req: &ClaimReq<'_>,
        budget: &mut i64,
        now: i64,
        grace: i64,
        walk: &mut Walk,
    ) -> Result<()> {
        let (ver_before, was_queued) = sh
            .groups
            .get(&gid)
            .and_then(|gs| gs.parts.get(&pid))
            .map_or((None, false), |p| (Some(p.ver), p.queued));
        let claimed = claim_one(fr, sh, gid, pid, cfg, req, *budget, walk.bytes, now, grace)?;
        if was_queued && !matches!(claimed, Claimed::Cold(_)) {
            // Claimed where it sits in the ready list (a pop that names the
            // partition): whatever makes it claimable again must wake the
            // group ([`arm`]).
            if let Some(p) = sh
                .groups
                .get_mut(&gid)
                .and_then(|gs| gs.parts.get_mut(&pid))
            {
                p.ready_stale = true;
            }
        }
        match claimed {
            Claimed::Took(claim, taken, bytes, full) => {
                *budget -= taken;
                walk.bytes = walk.bytes.saturating_add(bytes);
                if full {
                    // The answer's byte budget is spent: the pop stops
                    // claiming as on a spent count, and every part it did
                    // not reach stays ready.
                    *budget = 0;
                    walk.bytes_full = true;
                }
                let Shard { groups, timers, .. } = &mut *sh;
                let part = groups
                    .get_mut(&gid)
                    .and_then(|gs| gs.parts.get_mut(&pid))
                    .expect("claimed");
                walk.deps.rows.push((pid, gid, part.ver));
                if let Some(l) = part.cur.lease.as_ref() {
                    walk.deps
                        .claims
                        .push((pid, gid, l.worker.clone(), l.batch_end));
                    if let Some(t) = part.cur.lease_until(grace) {
                        schedule(timers, part, t, gid, pid);
                    }
                } else {
                    // Auto-ack: more behind it stays ready.
                    arm(sh, gid, pid, now, grace);
                }
                walk.claims.push(claim);
            }
            Claimed::Hold(at) => {
                let Shard { groups, timers, .. } = &mut *sh;
                if let Some(p) = groups.get_mut(&gid).and_then(|gs| gs.parts.get_mut(&pid)) {
                    p.ready_at = at;
                    schedule(timers, p, at, gid, pid);
                }
            }
            Claimed::Nothing => {
                // A seal moved the cursor: its row is owed.
                if let Some(p) = sh.groups.get(&gid).and_then(|gs| gs.parts.get(&pid)) {
                    if Some(p.ver) != ver_before {
                        walk.deps.rows.push((pid, gid, p.ver));
                    }
                }
                // Taken out of the ready list with nothing to claim (a slot a
                // claim by name or a build from a cold entry left stale): the
                // idle look it could not get while it was listed, or it would
                // stay in memory until its next change.
                // Not only the idle look: arm it again (2.12, found by the
                // concurrency stress). A pop reads the store through the
                // snapshot it began with; an append committed after that
                // snapshot armed the part (its hook ran), so the claim here
                // found none of the new frames and took nothing: left out of
                // the list with nothing to wake it, its messages waited for
                // the partition's next append. Armed, it goes back to the
                // list (or gets its timer, or its idle look).
                if !was_queued {
                    arm(sh, gid, pid, now, grace);
                }
            }
            Claimed::Cold(need) => {
                // Nothing was claimed: the part goes back to the ready ring
                // (anyone may take it), and this pop reads its frames with
                // the lock released.
                arm(sh, gid, pid, now, grace);
                walk.cold.push(need);
            }
        }
        Ok(())
    }

    /// Read, with no shard lock held, the frames the claims in `walk.cold`
    /// needed from the queue log ([`Frames::preload`]), then claim those
    /// parts again — sharing `budget` and `max_parts` with the walk that
    /// found them. A part another pop took meanwhile simply claims nothing.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn claim_cold<R: Reads + ?Sized>(
        &self,
        fr: &Frames<'_, R>,
        gid: Gid,
        cfg: &GroupCfg,
        req: &ClaimReq<'_>,
        budget: &mut i64,
        max_parts: usize,
        claimed: &mut usize,
        now: i64,
        grace: i64,
        walk: &mut Walk,
    ) -> Result<()> {
        let mut rounds = 0;
        while !walk.cold.is_empty() && *budget > 0 && *claimed < max_parts && rounds < COLD_ROUNDS {
            rounds += 1;
            let needs = std::mem::take(&mut walk.cold);
            for n in needs {
                if *budget <= 0 || *claimed >= max_parts {
                    break;
                }
                // One part at a time, each with what the parts before it left
                // of the budget: a first part that fills the batch costs the
                // others no read.
                self.unload.cold_claims.fetch_add(1, Ordering::Relaxed);
                off_runtime(|| fr.preload(n.pid, n.from, *budget, !req.auto_ack))?;
                let before = walk.cold.len();
                let claims = walk.claims.len();
                {
                    let mut sh = self.shard(shard_of(n.pid));
                    self.claim_into(fr, &mut sh, gid, n.pid, cfg, req, budget, now, grace, walk)?;
                }
                if walk.claims.len() > claims {
                    *claimed += 1;
                }
                if walk.cold.len() == before {
                    // Claimed, or not this pop's to claim any more.
                    fr.forget_ready(n.pid);
                }
            }
        }
        // Budget or width ran out with parts still cold: they are armed, the
        // next pop takes them. Rounds ran out: this pop asks again.
        walk.cold_left = !walk.cold.is_empty() && *budget > 0 && *claimed < max_parts;
        walk.cold.clear();
        Ok(())
    }

    /// A pinned pop of one named partition (`log_pop_specific_v1`). An unknown
    /// partition answers EMPTY and is never provisioned.
    fn pop_pinned<R: Reads + ?Sized>(
        &self,
        r: &R,
        fr: &Frames<'_, R>,
        c: &PopCommand,
        name: &str,
        now: i64,
        sink: &mut Option<oneshot::Sender<Reply>>,
    ) -> Result<PopStep> {
        let Some(g) = self.group_for(r, &c.tenant, &c.queue, &c.group)? else {
            // The namespace fence, as for a wildcard pop.
            if let Err(refused) = crate::rsm::planner::catalog::absent_queue_here_committed(
                r,
                &self.place(),
                &c.tenant,
                &c.queue,
            )? {
                return Ok(PopStep::Refuse(refused));
            }
            return Ok(PopStep::Walked(Walk::default(), None));
        };
        if let Some(refused) = filters_its_queue(&g) {
            return Ok(PopStep::Refuse(refused));
        }
        // No such partition: empty, and not held (a pinned long poll parks
        // on its partition; the facade parks this one itself).
        let Some(pid) = r.pid_of(&c.tenant, &c.queue, name)? else {
            return Ok(PopStep::Walked(Walk::default(), None));
        };
        if r.is_garbage(pid)? {
            return Ok(PopStep::Walked(Walk::default(), None));
        }
        let place = Place::of(&g, Some(pid));
        let mut deps = Deps::default();
        let registered = g.cfg().meta.is_some();
        let seed = if registered {
            Seed::Policy
        } else {
            Seed::Intent(&c.sub)
        };
        if !registered && c.conflate {
            // The CONFLATING registrar (004:226): only when the pinned
            // partition itself has no cursor yet (the outer first-contact
            // guard). It registers the group and bulk-seeds the queue.
            let held_row = {
                let sh = self.shard(shard_of(pid));
                sh.groups
                    .get(&g.id)
                    .and_then(|gs| gs.parts.get(&pid))
                    .map(|p| p.has_row)
            };
            let has_row = match held_row {
                Some(h) => h,
                None => r.has_cursor(pid, &c.group)?,
            };
            if !has_row {
                let meta = registration_meta(&c.namespace, &c.task, &c.sub, c.conflate, now);
                let v = self.register(&g, meta, None);
                deps.cats.push((g.clone(), v));
                let mut st = lock(&g.st);
                st.bulk_pending = true;
                g.sync_whole(&st);
            }
        } else if let Some(v) = self.cat_pending(&g) {
            deps.cats.push((g.clone(), v));
        }
        // The registrar's queue-wide bulk seed, once the whole queue is held.
        if lock(&g.st).bulk_pending {
            if !self.ensure_full(&g, c, sink, Kind::Pinned, now)? {
                return Ok(PopStep::Taken);
            }
            self.attach_late(r, fr, &g, now)?;
            let (owed, whole) = {
                let mut st = lock(&g.st);
                let owed = std::mem::replace(&mut st.bulk_pending, false);
                (owed, g.sync_whole(&st))
            };
            if whole {
                self.arm_idle_group(&g, now);
            }
            if owed {
                self.bulk_seed(&g, &mut deps);
            }
        }
        if !self.ensure_part(r, fr, &g, pid, seed, now)? {
            return Ok(PopStep::Walked(
                Walk {
                    claims: Vec::new(),
                    deps,
                    ..Walk::default()
                },
                None,
            ));
        }
        let cfg = g.cfg();
        let grace = self.grace();
        let worker: Arc<str> = Arc::from(c.worker.as_str());
        let req = ClaimReq {
            worker: &worker,
            lease_seconds: c.lease_seconds,
            auto_ack: c.auto_ack,
            conflate: c.conflate,
            skip_window: c.skip_window_debounce,
        };
        let mut walk = Walk {
            claims: Vec::new(),
            deps,
            ..Walk::default()
        };
        let mut budget = budget_of(c.budget);
        {
            let mut sh = self.shard(shard_of(pid));
            self.claim_into(
                fr,
                &mut sh,
                g.id,
                pid,
                &cfg,
                &req,
                &mut budget,
                now,
                grace,
                &mut walk,
            )?;
        }
        let mut claimed = walk.claims.len();
        self.claim_cold(
            fr,
            g.id,
            &cfg,
            &req,
            &mut budget,
            1,
            &mut claimed,
            now,
            grace,
            &mut walk,
        )?;
        Ok(PopStep::Walked(walk, Some(place)))
    }

    /// The registrar's queue-wide bulk seed (004:243-296): every part without
    /// a row gets one at its seed.
    fn bulk_seed(&self, g: &Arc<Group>, deps: &mut Deps) {
        for s in self.shards.iter() {
            let mut sh = lock(s);
            let sh = &mut *sh;
            let Some(gs) = sh.groups.get_mut(&g.id) else {
                continue;
            };
            let pids: Vec<Pid> = gs
                .parts
                .iter()
                .filter(|(_, p)| !p.has_row && p.seed_ts.is_none())
                .map(|(pid, _)| *pid)
                .collect();
            for pid in pids {
                let p = gs.parts.get_mut(&pid).expect("listed");
                let v = touch(p, &mut sh.dirty, pid, g.id);
                deps.rows.push((pid, g.id, v));
            }
        }
    }

    /// A discovery pop across every queue of a namespace/task
    /// (`log_pop_discover_*_v1`): the wildcard walk over each matching queue,
    /// sharing the pop's budget and `max_parts`.
    fn pop_discover<R: Reads + ?Sized>(
        &self,
        r: &R,
        fr: &Frames<'_, R>,
        c: &PopCommand,
        now: i64,
        sink: &mut Option<oneshot::Sender<Reply>>,
    ) -> Result<PopStep> {
        let (ns, task) = (&c.namespace, &c.task);
        // The namespace fence (`planner/catalog.rs`): a namespace is
        // discovered in the group it lives in.
        if !ns.is_empty() {
            if let Err(refused) = crate::rsm::planner::catalog::namespace_here_committed(
                r,
                &self.place(),
                &c.tenant,
                ns,
                None,
            )? {
                return Ok(PopStep::Refuse(refused));
            }
        }
        let mut queues: Vec<String> = Vec::new();
        // A filtered group's hidden queue carries its source's namespace and
        // task, and holds links to the source's messages: a discovery pop that
        // read it would hand out the same messages a second time.
        crate::rsm::route::scan_visible(r, &c.tenant, &mut |name, cfg| {
            let ns_ok = ns.is_empty() || cfg.namespace.as_deref() == Some(ns.as_str());
            let task_ok = task.is_empty() || cfg.task.as_deref() == Some(task.as_str());
            if ns_ok && task_ok {
                queues.push(name.to_string());
            }
            true
        })?;
        // Every matching queue's group must be whole before the walk.
        let mut groups: Vec<Arc<Group>> = Vec::with_capacity(queues.len());
        let mut deps = Deps::default();
        for q in &queues {
            let Some(g) = self.group_for(r, &c.tenant, q, &c.group)? else {
                continue;
            };
            if g.cfg().meta.is_none() {
                let meta = registration_meta(&c.namespace, &c.task, &c.sub, c.conflate, now);
                let v = self.register(&g, meta, None);
                deps.cats.push((g.clone(), v));
            } else if let Some(v) = self.cat_pending(&g) {
                deps.cats.push((g.clone(), v));
            }
            groups.push(g);
        }
        for g in &groups {
            if !self.ensure_full(g, c, sink, Kind::Discover, now)? {
                return Ok(PopStep::Taken);
            }
        }
        let mut walk = Walk {
            claims: Vec::new(),
            deps,
            ..Walk::default()
        };
        let mut budget = budget_of(c.budget);
        let mut max_parts = match c.max_parts {
            MAX_PARTS_AUTO => groups.iter().map(|g| width(c, g)).max().unwrap_or(1),
            _ => groups.first().map_or(usize::MAX, |g| width(c, g)),
        };
        for g in &groups {
            if budget <= 0 || max_parts == 0 || walk.bytes_full {
                break;
            }
            self.attach_late(r, fr, g, now)?;
            let before = walk.claims.len();
            self.walk_group(fr, g, c, now, budget, max_parts, &mut walk)?;
            for cl in &walk.claims[before..] {
                budget -= (cl.end_offset as i64 - cl.start_offset as i64 + 1).max(0);
                max_parts = max_parts.saturating_sub(1);
            }
        }
        Ok(PopStep::Walked(walk, None))
    }

    /// Serve one parked waiter again: the waiter back when it found nothing
    /// (it parks again), `None` when it was answered.
    pub(crate) fn retry_waiter(&self, g: &Arc<Group>, w: Waiter, now: i64) -> Option<Waiter> {
        // One incarnation from the claim to its answer ([`Engine::serving`]).
        let _serving = super::state::read(&self.serving);
        if w.sink.is_closed() {
            return None;
        }
        if expired(&w.cmd, now, self.k.margin_us) {
            w.found_nothing(Some(&g.cfg()));
            return None;
        }
        // Not leading any more, or draining to hand the leadership over: a
        // parked pop claims nothing here (a claim answered at the hand-off
        // would be retried elsewhere, its lease left to expire); it never
        // ran, so the next leader runs it.
        if !self.leader.load(std::sync::atomic::Ordering::Acquire)
            || self.now_us()
                < self
                    .drain_until_us
                    .load(std::sync::atomic::Ordering::Acquire)
        {
            let _ = w
                .sink
                .send(crate::rsm::batcher::Reply::Retry { hint: None });
            return None;
        }
        // A pop of one partition does not register its group, which can have
        // begun to filter the queue while the pop waited.
        if let Some(refused) = w.pinned.and_then(|_| filters_its_queue(g)) {
            let _ = w.sink.send(Reply::Refused(refused));
            return None;
        }
        let qlog = self.log_reader();
        let res = self.store.read(|r| {
            let fr = self.frames_deferring(r, &qlog);
            let mut walk = Walk::default();
            if let Some(pid) = w.pinned {
                // Its partition may be one the unloader dropped and an append
                // just queued back ([`super::unload`]): a cold entry since
                // 2.12, its part built here as the pinned pop itself does.
                self.attach_late(r, &fr, g, now)?;
                let seed = if g.cfg().meta.is_some() {
                    Seed::Policy
                } else {
                    Seed::Intent(&w.cmd.sub)
                };
                self.ensure_part(r, &fr, g, pid, seed, now)?;
                let cfg = g.cfg();
                let worker: Arc<str> = Arc::from(w.cmd.worker.as_str());
                let req = ClaimReq {
                    worker: &worker,
                    lease_seconds: w.cmd.lease_seconds,
                    auto_ack: w.cmd.auto_ack,
                    conflate: w.cmd.conflate,
                    skip_window: w.cmd.skip_window_debounce,
                };
                let mut budget = budget_of(w.cmd.budget);
                {
                    let mut sh = self.shard(shard_of(pid));
                    self.claim_into(
                        &fr,
                        &mut sh,
                        g.id,
                        pid,
                        &cfg,
                        &req,
                        &mut budget,
                        now,
                        self.grace(),
                        &mut walk,
                    )?;
                }
                let mut claimed = walk.claims.len();
                self.claim_cold(
                    &fr,
                    g.id,
                    &cfg,
                    &req,
                    &mut budget,
                    1,
                    &mut claimed,
                    now,
                    self.grace(),
                    &mut walk,
                )?;
            } else {
                self.attach_late(r, &fr, g, now)?;
                let max_parts = width(&w.cmd, g);
                self.walk_group(
                    &fr,
                    g,
                    &w.cmd,
                    now,
                    budget_of(w.cmd.budget),
                    max_parts,
                    &mut walk,
                )?;
            }
            Ok(walk)
        });
        let walk = match res {
            Ok(w) => w,
            Err(e) => {
                let _ = w.sink.send(Reply::Refused(Refusal::from_store(e)));
                return None;
            }
        };
        if walk.claims.is_empty() && walk.deps.is_empty() {
            if walk.cold_left {
                // Frames it needs are still to be read from the queue log:
                // asked again rather than parked (nothing would wake it).
                let _ = w.sink.send(Reply::Retry { hint: None });
                return None;
            }
            return Some(w);
        }
        let conflation = walk
            .claims
            .is_empty()
            .then(|| g.cfg().conflates(w.cmd.conflate));
        let reply = Reply::Done {
            outcome: Outcome::Pop(PopOutcome {
                claims: walk.claims,
                conflation,
            }),
            at: None,
        };
        let mut sink = Some(w.sink);
        if let Some(reply) = self.answer(reply, walk.deps.clone(), &mut sink) {
            if let Some(tx) = sink.take() {
                if let Err(reply) = tx.send(reply) {
                    // Nobody receives the claims: hand the leases back.
                    self.release_claims(&walk.deps.claims, &reply);
                }
            }
        }
        None
    }
}

/// What a pop's store-read step decided.
pub(crate) enum PopStep {
    /// The command was held (a load runs): the sink is taken.
    Taken,
    Refuse(Refusal),
    /// The walk ran: its claims, and where a long poll that found nothing
    /// waits.
    Walked(Walk, Option<Place>),
}

/// Where a pop that finds nothing waits.
pub(crate) struct Place {
    pub g: Arc<Group>,
    /// The partition a pop by name waits for.
    pub pinned: Option<Pid>,
    /// [`Group::wake_seq`] before the look: what became claimable after it is
    /// looked at again ([`Engine::park`]).
    pub seq: u64,
}

impl Place {
    /// Taken before the look.
    fn of(g: &Arc<Group>, pinned: Option<Pid>) -> Place {
        Place {
            g: g.clone(),
            pinned,
            seq: g.wake_seq.load(Ordering::SeqCst),
        }
    }
}
