//! Long polls held on the leader, and the engine's clock work.
//!
//! A `wait` pop that finds nothing parks in its group ([`Engine::park`]): in
//! the line of the whole queue, or in the line of the partition it names. When
//! a part of the group becomes claimable (an append, a released or expired
//! lease, a hold running out) the group is queued for the engine's serve
//! thread, which re-runs the line of that partition and the queue's, each from
//! its oldest waiter until one finds nothing; a waiter whose deadline (minus
//! the reply margin) comes is answered empty. The same thread runs the
//! timers (lease expiries, delay and window holds), the transaction
//! reservations' TTL and, when a new leader's pause ends, the commands held
//! through it. [`super::Engine::tick`] runs the same work from the facade's
//! ticker.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::rsm::effect::Pid;
use crate::rsm::planner::PopCommand;

use super::pop::Place;
use super::state::{lock, read, shard_of, Gid, Group, Load, Waiter, SHARDS};
use super::Engine;

/// How often a parked pop without a deadline is looked at again (its caller
/// may have left).
const NO_DEADLINE_RECHECK_US: i64 = 1_000_000;

/// `QUEEN_MAX_PARKED_POPS` (default 50,000): long-poll pops parked on this
/// node at once. Past it a pop that finds nothing is answered empty at once
/// instead of parking: every parked pop holds its command and its answer
/// channel, and nothing else bounded how many clients could park.
pub(crate) fn max_parked_pops() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| crate::config::env_positive("QUEEN_MAX_PARKED_POPS", 50_000))
}

/// How often the parked count is taken again from the groups themselves
/// ([`Waking::parked`]).
const PARKED_RECOUNT_US: i64 = 1_000_000;

/// The most ended idle windows one tick takes from a shard's wheel
/// ([`Engine::run_timers`]). A tick holds the shard's lock while it looks at
/// them, and windows end together by the hundred thousand: a new leader loads
/// a whole queue's parts at once, so their windows end in the same instant.
/// 1,024 is a fraction of a millisecond under the lock (the unloader's old
/// slice); the rest wait for the next tick.
pub(crate) const IDLE_PER_TICK: usize = 1024;

/// The serve thread's queue and the condition it waits on.
#[derive(Default)]
pub(crate) struct Waking {
    pub q: std::sync::Mutex<WakeQ>,
    pub cv: std::sync::Condvar,
    /// Pops parked in this engine's groups ([`max_parked_pops`]): counted at
    /// the park and when a waiter leaves through this file, and taken again
    /// from the groups' own counts every [`PARKED_RECOUNT_US`], since a
    /// dropped group or a step-down also lets waiters go.
    pub parked: AtomicUsize,
    /// When the parked count was last taken from the groups (µs).
    pub parked_recount_at: AtomicI64,
    /// When a pop was last answered empty for the cap (µs; the log line's
    /// pace).
    pub parked_capped_log_at: AtomicI64,
}

impl Waking {
    pub(crate) fn parked_sub(&self, n: usize) {
        if n == 0 {
            return;
        }
        // A saturating decrement: a compare-exchange loop (the counter is
        // only a cap, so a racing increment is fine either way).
        let mut cur = self.parked.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(n);
            match self
                .parked
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
    }
}

/// The serve thread's queue: groups to look at again.
#[derive(Default)]
pub(crate) struct WakeQ {
    pub gids: VecDeque<Gid>,
    pub queued: HashSet<Gid>,
    /// When parked waiters come due: `(the instant their pop expires,
    /// their group, the partition they name)`, one entry per park. A sweep
    /// visits only the lines whose entries came due (an entry whose waiter was
    /// served already finds nothing), never every group that has a waiter: at
    /// 10k queues the old whole-set sweep ran on every wake, held this queue's
    /// lock across a parked x parked scan, and stalled apply's wakes behind it
    /// (2026-09-30: the leader applied 52 entries/s, 1.3 s behind).
    pub due: BinaryHeap<Reverse<(i64, Gid, Option<Pid>)>>,
    pub stop: bool,
    /// Something besides a group needs the thread (the pause, a nudge).
    pub nudged: bool,
}

impl WakeQ {
    pub fn clear(&mut self) {
        self.gids.clear();
        self.queued.clear();
        self.due.clear();
    }
}

/// When a parked pop's group must be swept for it: when it is answered empty,
/// or, for a pop without a deadline, a second on (its caller may leave).
fn due_at(until_us: Option<i64>, now: i64) -> i64 {
    until_us.unwrap_or_else(|| now.saturating_add(NO_DEADLINE_RECHECK_US))
}

impl Engine {
    /// Park a long-poll pop that found nothing at `place`.
    pub(crate) fn park(
        &self,
        place: Place,
        cmd: PopCommand,
        sink: tokio::sync::oneshot::Sender<crate::rsm::batcher::Reply>,
        now: i64,
    ) {
        // Past the node's cap the pop is answered empty now, as if its wait
        // had run out: the client polls again, and nothing more is held.
        let cap = max_parked_pops();
        if self.waking.parked.load(Ordering::Acquire) >= cap {
            let last = self.waking.parked_capped_log_at.load(Ordering::Relaxed);
            if now.saturating_sub(last) >= 10_000_000 {
                self.waking
                    .parked_capped_log_at
                    .store(now, Ordering::Relaxed);
                tracing::warn!(
                    target: "rsm",
                    max_parked_pops = cap,
                    "long-poll pops: the node's parked cap is reached; pops that find nothing \
                     are answered empty at once (QUEEN_MAX_PARKED_POPS)"
                );
            }
            let on = place.g.cfg().conflates(cmd.conflate);
            let _ = sink.send(Engine::empty_pop(on));
            return;
        }
        let Place { g, pinned, seq } = place;
        let until_us = self.waits_until(&cmd);
        let due = due_at(until_us, now);
        let mut w = Some(Waiter {
            cmd,
            pinned,
            sink,
            until_us,
        });
        if self.line(&g, pinned, |q| q.extend(w.take())).is_none() {
            w.expect("not parked").found_nothing(None);
            return;
        }
        self.waking.parked.fetch_add(1, Ordering::AcqRel);
        lock(&self.waking.q).due.push(Reverse((due, g.id, pinned)));
        // Something became claimable after the look that found nothing began:
        // whoever made it so may have found nobody waiting.
        if g.wake_seq.load(Ordering::SeqCst) != seq {
            if let Some(pid) = pinned {
                if let Some(gs) = self.shard(shard_of(pid)).groups.get_mut(&g.id) {
                    gs.woken.push(pid);
                }
            }
            self.wake_group(g.id);
        }
    }

    /// `f` over one line of `g`: the parked pops of the whole queue, or those
    /// of partition `pid` by name ([`super::state::GroupShard::pinned`]). `None`
    /// when `g` is gone: nothing parks there any more.
    fn line<T>(
        &self,
        g: &Arc<Group>,
        pid: Option<Pid>,
        f: impl FnOnce(&mut VecDeque<Waiter>) -> T,
    ) -> Option<T> {
        let Some(pid) = pid else {
            let mut st = lock(&g.st);
            if st.dropped {
                return None;
            }
            let out = f(&mut st.waiters);
            g.waiting.store(st.waiters.len(), Ordering::SeqCst);
            return Some(out);
        };
        let mut sh = self.shard(shard_of(pid));
        let gs = sh.groups.get_mut(&g.id)?;
        let q = gs.pinned.entry(pid).or_default();
        let before = q.len();
        let out = f(q);
        let after = q.len();
        if after == 0 {
            gs.pinned.remove(&pid);
        }
        if gs.pinned.is_empty() {
            gs.woken.clear();
        }
        if after >= before {
            g.pinned.fetch_add(after - before, Ordering::SeqCst);
        } else {
            g.pinned.fetch_sub(before - after, Ordering::SeqCst);
        }
        Some(out)
    }

    /// Queue a group for the serve thread (when it has waiters).
    pub(crate) fn wake_group(&self, gid: Gid) {
        let Some(g) = read(&self.reg).by_id.get(&gid).cloned() else {
            return;
        };
        if g.parked() > 0 {
            let mut w = lock(&self.waking.q);
            if w.queued.insert(gid) {
                w.gids.push_back(gid);
            }
            drop(w);
            self.waking.cv.notify_one();
        }
        self.wake_facade(&g.tenant, &g.queue, &g.name);
    }

    /// Wake the serve thread for work that is not a group's.
    pub(crate) fn nudge(&self) {
        lock(&self.waking.q).nudged = true;
        self.waking.cv.notify_one();
    }

    /// Start the serve thread (once per engine).
    pub(crate) fn start_thread(&self) {
        let mut t = lock(self.thread_slot());
        if t.is_some() {
            return;
        }
        let Some(me) = self.arc() else {
            return;
        };
        let weak = Arc::downgrade(&me);
        drop(me);
        let waking = self.waking.clone();
        *t = std::thread::Builder::new()
            .name("consume-serve".into())
            .spawn(move || serve_loop(weak, waking))
            .ok();
    }

    /// Serve a woken group: the pops that wait by name for a partition that
    /// became claimable (they can take nothing else), then those of the whole
    /// queue.
    pub(crate) fn serve_group(&self, g: &Arc<Group>) {
        if g.pinned.load(Ordering::SeqCst) > 0 {
            for s in self.shards.iter() {
                let woken = match lock(s).groups.get_mut(&g.id) {
                    Some(gs) => std::mem::take(&mut gs.woken),
                    None => continue,
                };
                for pid in woken {
                    self.serve_line(g, Some(pid), None);
                }
            }
        }
        self.serve_line(g, None, None);
    }

    /// Serve one line of a group, its oldest pop first, until one finds
    /// nothing: then there is nothing for those behind it either. `sweep`: the
    /// instant of the sweep that serves it, which looks at the line right
    /// after and answers the waits over by then.
    fn serve_line(&self, g: &Arc<Group>, pid: Option<Pid>, sweep: Option<i64>) {
        loop {
            let seq = g.wake_seq.load(Ordering::SeqCst);
            let Some(Some(w)) = self.line(g, pid, |q| q.pop_front()) else {
                return;
            };
            self.waking.parked_sub(1);
            let mut w = self.retry_waiter(g, w, self.now_us());
            let Some(until_us) = w.as_ref().map(|w| w.until_us) else {
                continue; // answered: the next one
            };
            if self
                .line(g, pid, |q| q.push_front(w.take().expect("one")))
                .is_none()
            {
                w.expect("not parked").found_nothing(None);
                return;
            }
            self.waking.parked.fetch_add(1, Ordering::AcqRel);
            // Its wait may have ended while it was out of the line: another
            // sweep (two threads run them) that came for it then used up its
            // due entry and did not find it. The next one comes again.
            let unseen = |at: &i64| sweep.is_none_or(|by| *at > by) && *at <= self.now_us();
            if let Some(at) = until_us.filter(unseen) {
                lock(&self.waking.q).due.push(Reverse((at, g.id, pid)));
            }
            if g.wake_seq.load(Ordering::SeqCst) == seq {
                return;
            }
        }
    }

    /// When a parked pop is answered empty: its wait is over, or a claim
    /// could no longer be answered in time ([`super::pop::expired`]).
    fn waits_until(&self, cmd: &PopCommand) -> Option<i64> {
        let last = (cmd.deadline_us > 0).then(|| cmd.deadline_us.saturating_sub(self.k.margin_us));
        cmd.wait_until_us.into_iter().chain(last).min()
    }

    /// Answer the waiters whose wait is over (or whose caller left), in the
    /// lines whose due entries came.
    fn sweep_deadlines(&self, now: i64) {
        let mut due: Vec<(Gid, Option<Pid>)> = {
            let mut w = lock(&self.waking.q);
            let mut out = Vec::new();
            while let Some(Reverse((at, gid, pid))) = w.due.peek().copied() {
                if at > now {
                    break;
                }
                w.due.pop();
                out.push((gid, pid));
            }
            out
        };
        if due.is_empty() {
            return;
        }
        due.sort_unstable();
        due.dedup();
        let lines: Vec<(Arc<Group>, Option<Pid>)> = {
            let reg = read(&self.reg);
            due.iter()
                .filter_map(|(gid, pid)| Some((reg.by_id.get(gid)?.clone(), *pid)))
                .collect()
        };
        let mut again = Vec::new();
        for (g, pid) in &lines {
            // An empty answer says that the queue holds nothing for the group.
            // While the group loads nobody knows: a pop whose wait is over
            // stays, up to the last moment its answer can leave. Read before
            // the last look, which so covers what the load brought in.
            let loads = pid.is_none() && lock(&g.st).load == Load::Loading;
            if pid.is_none() {
                self.serve_line(g, None, Some(now));
            }
            let over = self.line(g, *pid, |q| {
                let (mut over, mut keep) = (Vec::new(), VecDeque::with_capacity(q.len()));
                for w in q.drain(..) {
                    let ended = w.until_us.is_some_and(|at| at <= now);
                    let stays = loads && !super::pop::expired(&w.cmd, now, self.k.margin_us);
                    if w.sink.is_closed() || (ended && !stays) {
                        over.push(w);
                        continue;
                    }
                    if ended {
                        again.push(Reverse((now, g.id, *pid)));
                    } else if w.until_us.is_none() {
                        again.push(Reverse((due_at(None, now), g.id, *pid)));
                    }
                    keep.push_back(w);
                }
                *q = keep;
                over
            });
            let over = over.unwrap_or_default();
            self.waking.parked_sub(over.len());
            let cfg = g.cfg();
            for w in over {
                w.found_nothing(Some(&cfg));
            }
        }
        if !again.is_empty() {
            lock(&self.waking.q).due.extend(again);
        }
    }

    /// The timers due: expired leases and ended holds arm their parts. Then the
    /// idle windows ended: a part still quiet goes ([`super::unload::idle_due`]),
    /// at most [`IDLE_PER_TICK`] looks a shard, the rest at the next tick.
    pub(crate) fn run_timers(&self, now: i64) {
        let grace = self.grace();
        let mut woken: Vec<Gid> = Vec::new();
        let mut dropped = 0u64;
        let mut due_idle: Vec<(i64, Gid, Pid)> = Vec::new();
        let full = self.k.idle_unload_us.max(0);
        let win = self.idle_window_now();
        for si in 0..SHARDS {
            let mut sh = self.shard(si);
            let sh = &mut *sh;
            while let Some(std::cmp::Reverse((due, gid, pid))) = sh.timers.peek().copied() {
                if due > now {
                    break;
                }
                sh.timers.pop();
                if let Some(p) = sh
                    .groups
                    .get_mut(&gid)
                    .and_then(|gs| gs.parts.get_mut(&pid))
                {
                    if p.timer_at == due {
                        p.timer_at = 0;
                    }
                }
                // A lease that ran out leaves the worker's index (its fields
                // stay: a redelivery counts the attempt from them).
                let expired_worker = sh
                    .groups
                    .get(&gid)
                    .and_then(|gs| gs.parts.get(&pid))
                    .and_then(|p| {
                        (p.cur.lease.is_some() && !p.cur.leased(now, grace))
                            .then(|| p.cur.worker().map(str::to_string))
                            .flatten()
                    });
                if let Some(w) = expired_worker {
                    sh.unindex_lease(&w, pid, gid);
                }
                if super::pop::arm(sh, gid, pid, now, grace) {
                    woken.push(gid);
                }
            }
            if sh.idle.len() == 0 {
                continue;
            }
            due_idle.clear();
            // Under memory pressure the windows are shorter: the entries due
            // within the difference are looked at now.
            sh.idle.take_due(
                now.saturating_add(full.saturating_sub(win)),
                IDLE_PER_TICK,
                &mut due_idle,
            );
            let mut lost: Vec<Gid> = Vec::new();
            for &(due, gid, pid) in &due_idle {
                if super::unload::idle_due_within(sh, due, gid, pid, now, win) {
                    dropped += 1;
                    if !lost.contains(&gid) {
                        lost.push(gid);
                    }
                }
            }
            for gid in lost {
                if let Some(gs) = sh.groups.get_mut(&gid) {
                    super::unload::give_back(gs);
                }
            }
        }
        self.note_unloaded(dropped, now);
        woken.sort_unstable();
        woken.dedup();
        for gid in woken {
            self.wake_group(gid);
        }
    }

    /// The clock work (timers — leases, holds, idle windows — deadlines,
    /// reservation TTLs, the pause).
    pub(crate) fn tick_inner(&self, now: i64) {
        self.run_timers(now);
        self.sweep_deadlines(now);
        self.recount_parked(now);
        self.expire_txns(now);
        if now >= self.serve_after_us.load(Ordering::Acquire) {
            let held = std::mem::take(&mut *lock(&self.paused));
            for h in held {
                self.run_held(h, now);
            }
        }
    }

    /// Take the parked count again from the groups ([`Waking::parked`]),
    /// once every [`PARKED_RECOUNT_US`], and publish it as a gauge.
    fn recount_parked(&self, now: i64) {
        let at = self.waking.parked_recount_at.load(Ordering::Relaxed);
        if now.saturating_sub(at) < PARKED_RECOUNT_US {
            return;
        }
        self.waking.parked_recount_at.store(now, Ordering::Relaxed);
        let n: usize = read(&self.reg).by_id.values().map(|g| g.parked()).sum();
        self.waking.parked.store(n, Ordering::Release);
        crate::metrics::set_parked_pops(n as u64);
    }

    fn thread_slot(&self) -> &std::sync::Mutex<Option<std::thread::JoinHandle<()>>> {
        &self.thread
    }
}

/// The serve thread: woken groups, and the clock work every checkpoint
/// interval. It holds the engine only while it works: waiting, it keeps a
/// `Weak` (a facade that drops its engine drops its store with it).
fn serve_loop(weak: std::sync::Weak<Engine>, waking: Arc<Waking>) {
    let mut period = Duration::from_millis(5);
    // The clock work runs once a period, not on every wake: wakes come
    // thousands of times a second.
    let mut clock_at = i64::MIN;
    loop {
        let gids: Vec<Gid> = {
            let mut w = lock(&waking.q);
            if w.stop {
                return;
            }
            if w.gids.is_empty() && !w.nudged {
                let (g, _) = waking
                    .cv
                    .wait_timeout(w, period)
                    .unwrap_or_else(|p| p.into_inner());
                w = g;
                if w.stop {
                    return;
                }
            }
            w.nudged = false;
            let out: Vec<Gid> = w.gids.drain(..).collect();
            for gid in &out {
                w.queued.remove(gid);
            }
            out
        };
        let Some(e) = weak.upgrade() else {
            return;
        };
        period = Duration::from_millis(e.k.ckpt_ms.clamp(1, 50));
        if !e.leader.load(Ordering::Acquire) {
            continue;
        }
        // Appends apply queued while their shard was busy: armed first, so
        // the groups they wake are served in this pass.
        e.drain_appends();
        let now = e.now_us();
        if now.saturating_sub(clock_at) >= period.as_micros() as i64 {
            clock_at = now;
            e.tick_inner(now);
        }
        for gid in gids {
            let g = read(&e.reg).by_id.get(&gid).cloned();
            if let Some(g) = g {
                e.serve_group(&g);
            }
        }
    }
}
