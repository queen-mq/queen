//! The apply hooks (every node; only the leader's engine holds anything).
//!
//! * [`Engine::hook_append`]: a partition's tail moved — the groups holding it
//!   arm it, and their parked pops wake; a group whose part the unloader
//!   dropped gets it loaded back ([`super::unload`]).
//! * [`Engine::hook_effect`]: the catalog and cursor effects apply wrote —
//!   a created partition joins the groups that hold its whole queue, a delete
//!   (partition, garbage, queue, tenant, group) drops what it names, a queue
//!   or group upsert refreshes the config a claim reads, a watermark moves the
//!   retention floor, and a cursor row the engine did not write (an admin
//!   write the planner logged) is adopted, so no later checkpoint undoes it.
//!
//! Nothing here reads the store: apply may hold the writer.

use std::sync::atomic::Ordering;
use std::sync::{Arc, MutexGuard};

use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use crate::rsm::effect::{Effect, GarbageScope, Pid};

use super::state::{lock, read, shard_of, write, Gid, Group, GroupCfg, Load, Shard};
use super::Engine;

/// What [`Engine::drop_group_with`] does with the answers waiting on the
/// group's checkpoints.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Waiting {
    /// Released: the group is gone (a delete), nothing of it is left to make
    /// durable.
    Settle,
    /// Ended unanswered, as on a change of leader: its namespace left this
    /// group, and a change no checkpoint committed here never will be.
    Abandon,
}

/// Apply's time in the leader engine's hooks (diagnostics): calls, time in
/// them, the longest, time waking groups and appends queued for the serve
/// thread (their shard was busy), logged every 10 s from the apply thread.
struct HookStats {
    calls: AtomicU64,
    busy_ns: AtomicU64,
    max_ns: AtomicU64,
    wake_ns: AtomicU64,
    deferred: AtomicU64,
    last: std::sync::Mutex<Option<Instant>>,
}

static HOOKS: HookStats = HookStats {
    calls: AtomicU64::new(0),
    busy_ns: AtomicU64::new(0),
    max_ns: AtomicU64::new(0),
    wake_ns: AtomicU64::new(0),
    deferred: AtomicU64::new(0),
    last: std::sync::Mutex::new(None),
};

/// One hook call took `d`.
pub(crate) fn note_hook(d: Duration) {
    let ns = d.as_nanos() as u64;
    HOOKS.calls.fetch_add(1, Ordering::Relaxed);
    HOOKS.busy_ns.fetch_add(ns, Ordering::Relaxed);
    HOOKS.max_ns.fetch_max(ns, Ordering::Relaxed);
    let Ok(mut last) = HOOKS.last.try_lock() else {
        return;
    };
    let now = Instant::now();
    match *last {
        None => *last = Some(now),
        Some(t) if now.duration_since(t) >= Duration::from_secs(10) => {
            *last = Some(now);
            tracing::info!(
                target: "rsm",
                calls = HOOKS.calls.swap(0, Ordering::Relaxed),
                busy_us = HOOKS.busy_ns.swap(0, Ordering::Relaxed) / 1000,
                max_us = HOOKS.max_ns.swap(0, Ordering::Relaxed) / 1000,
                wake_us = HOOKS.wake_ns.swap(0, Ordering::Relaxed) / 1000,
                deferred = HOOKS.deferred.swap(0, Ordering::Relaxed),
                "engine apply hooks (since the last line)"
            );
        }
        Some(_) => {}
    }
}

impl Engine {
    /// A partition's tail moved (apply). Apply never waits for the engine:
    /// when the partition's shard is busy (a pop claiming, a checkpoint being
    /// taken) the append is queued for the shard's next holder
    /// ([`Engine::shard`]), and the serve thread is called to be one. Waiting
    /// there cost the leader's apply 10-15% of its time at 10k queues
    /// (2026-09-30), and apply is the one thread every answer waits behind.
    pub(crate) fn hook_append(&self, pid: Pid, last: i64) {
        if !self.leader.load(Ordering::Acquire) {
            return;
        }
        let si = shard_of(pid);
        let mut sh = match self.shards[si].try_lock() {
            Ok(sh) => sh,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                {
                    let mut queue = lock(&self.appends[si].queue);
                    queue.push((pid, last));
                    self.appends[si].owed.store(true, Ordering::Release);
                }
                HOOKS.deferred.fetch_add(1, Ordering::Relaxed);
                if !self.appends_pending.swap(true, Ordering::AcqRel) {
                    self.nudge();
                }
                return;
            }
        };
        let mut woken: Vec<Gid> = Vec::new();
        self.append_locked(&mut sh, pid, last, self.now_us(), self.grace(), &mut woken);
        drop(sh);
        let t_wake = Instant::now();
        for gid in woken {
            self.wake_group(gid);
        }
        HOOKS
            .wake_ns
            .fetch_add(t_wake.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }

    /// Shard `si`, with every append apply has reported to it: the ones that
    /// met a busy shard go in here first. A pop that finds nothing looks again
    /// once every push answered before it has applied
    /// ([`crate::rsm::facade`]'s intake), and finds their messages here. (Until
    /// 2026-12-23 only the serve thread took the queued ones in: a pop right
    /// behind a push could still answer "empty".) The groups they make
    /// claimable are the serve thread's to wake, which apply has called: a
    /// shard is held here, and waking reads the registry.
    pub(crate) fn shard(&self, si: usize) -> MutexGuard<'_, Shard> {
        let mut sh = lock(&self.shards[si]);
        if self.appends[si].owed.load(Ordering::Acquire) {
            let queued = std::mem::take(&mut *lock(&self.appends[si].queue));
            self.append_queued(&mut sh, queued);
        }
        sh
    }

    /// What was queued for shard `sh`, into it.
    fn append_queued(&self, sh: &mut Shard, queued: Vec<(Pid, i64)>) {
        if queued.is_empty() {
            return;
        }
        let (now, grace) = (self.now_us(), self.grace());
        let mut woken = std::mem::take(&mut sh.woken);
        for (pid, last) in queued {
            self.append_locked(sh, pid, last, now, grace, &mut woken);
        }
        sh.woken = woken;
    }

    /// The serve thread, every pass apply called it for: the shards that were
    /// busy take in what was queued for them, and the groups that made
    /// claimable wake, whoever took it in.
    pub(crate) fn drain_appends(&self) {
        if !self.appends_pending.swap(false, Ordering::AcqRel) {
            return;
        }
        let mut woken: Vec<Gid> = Vec::new();
        for (si, a) in self.appends.iter().enumerate() {
            if !a.owed.load(Ordering::Acquire) {
                continue;
            }
            let mut sh = lock(&self.shards[si]);
            let queued = {
                let mut queue = lock(&a.queue);
                a.owed.store(false, Ordering::Release);
                std::mem::take(&mut *queue)
            };
            self.append_queued(&mut sh, queued);
            woken.append(&mut sh.woken);
        }
        woken.sort_unstable();
        woken.dedup();
        for gid in woken {
            self.wake_group(gid);
        }
    }

    /// One append under its shard's lock: the tail, and the groups that hold
    /// the partition arm it (`woken`: those whose parked pops may now claim).
    /// A watcher without a part (the unloader dropped it, or a light load
    /// left only the watch) gets a cold entry queued here, under the lock
    /// already held: the group's next pop builds the part from its committed
    /// row ([`super::state::GroupShard::cold`]). Until 2.12 such a partition
    /// went on the group's `late` list, which every append scanned whole
    /// (`contains`) on apply's thread and only pops drained: a group nobody
    /// read made each append slower than the one before. Also a part's load
    /// that finds the tail past what the watchers saw ([`Engine::ensure_part`]).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn append_locked(
        &self,
        sh: &mut super::state::Shard,
        pid: Pid,
        last: i64,
        now: i64,
        grace: i64,
        woken: &mut Vec<Gid>,
    ) {
        let Some(pi) = sh.pids.get_mut(&pid) else {
            sh.touch(pid);
            return;
        };
        if last <= pi.tail {
            return;
        }
        let idle_before = pi.tail;
        pi.tail = last;
        pi.last_append_us = now;
        let watchers = pi.watchers.clone();
        for gid in watchers {
            match sh.groups.get_mut(&gid) {
                None => continue,
                // Dropped while idle ([`super::unload`]), or never built (a
                // light load): its group still follows the partition.
                Some(gs) if !gs.parts.contains_key(&pid) => {
                    if !gs.g.dead.load(Ordering::Acquire) && gs.push_cold(pid) {
                        woken.push(gid);
                    }
                    continue;
                }
                Some(_) => {}
            }
            // A delayed or windowed queue holds a partition that had no
            // work: its new frames start the delay and the window. Appends
            // after them find work pending and do not move the hold; the
            // claim then decides by the stored stamps.
            let hold = sh.groups.get(&gid).and_then(|gs| {
                let q = &gs.g.cfg().queue;
                let p = gs.parts.get(&pid)?;
                // A part left in the ready list by a claim of the partition
                // by name is no evidence of pending work
                // ([`super::state::Part::ready_stale`]).
                if (p.queued && !p.ready_stale) || p.cur.committed < idle_before {
                    return None;
                }
                let d = q.delayed_processing.max(0) as i64 * super::SEC_US;
                let w = q.window_buffer.max(0) as i64 * super::SEC_US;
                (d > 0 || w > 0).then_some(now + d.max(w))
            });
            if let Some(at) = hold {
                if let Some(p) = sh
                    .groups
                    .get_mut(&gid)
                    .and_then(|gs| gs.parts.get_mut(&pid))
                {
                    p.ready_at = p.ready_at.max(at);
                }
            }
            if super::pop::arm(sh, gid, pid, now, grace) {
                woken.push(gid);
            }
        }
    }

    pub(crate) fn hook_effect(&self, e: &Effect) {
        if !self.leader.load(Ordering::Acquire) {
            return;
        }
        match e {
            Effect::PartitionCreate {
                pid, tenant, queue, ..
            } => {
                let groups = read(&self.reg).of_queue(tenant, queue);
                for g in groups {
                    {
                        let mut st = lock(&g.st);
                        if st.load == Load::Partial {
                            continue;
                        }
                        st.late.push(*pid);
                    }
                    g.bump();
                    self.wake_group(g.id);
                }
            }
            Effect::PartitionDelete { pid } => self.drop_pid(*pid, None),
            Effect::GarbageAdd { pids, scope, .. } | Effect::DeleteChunk { pids, scope, .. } => {
                match scope {
                    GarbageScope::Group { group } => self.drop_pids(pids, Some(group)),
                    _ => self.drop_pids(pids, None),
                }
            }
            Effect::QueueDelete { tenant, queue } => {
                let groups = read(&self.reg).of_queue(tenant, queue);
                for g in groups {
                    self.drop_group(&g);
                }
            }
            Effect::TenantPurge { tenant } => {
                let groups: Vec<Arc<Group>> = read(&self.reg)
                    .by_id
                    .values()
                    .filter(|g| g.tenant == *tenant)
                    .cloned()
                    .collect();
                for g in groups {
                    self.drop_group(&g);
                }
            }
            Effect::GroupDelete {
                tenant,
                queue,
                group,
            } => {
                let g = read(&self.reg).get(tenant, queue, group);
                if let Some(g) = g {
                    self.drop_group(&g);
                }
            }
            Effect::QueueUpsert { tenant, queue, cfg } => {
                for g in read(&self.reg).of_queue(tenant, queue) {
                    let old = g.cfg();
                    if old.queue != *cfg {
                        g.set_cfg(GroupCfg {
                            queue: cfg.clone(),
                            meta: old.meta.clone(),
                        });
                    }
                }
            }
            Effect::GroupUpsert {
                tenant,
                queue,
                group,
                meta,
            } => {
                let g = read(&self.reg).get(tenant, queue, group);
                if let Some(g) = g {
                    let old = g.cfg();
                    if old.meta.as_ref() != Some(meta) {
                        g.set_cfg(GroupCfg {
                            queue: old.queue.clone(),
                            meta: Some(meta.clone()),
                        });
                    }
                }
            }
            Effect::Watermark {
                pid,
                log_start,
                txns_start,
                rows,
            } => {
                let mut sh = self.shard(shard_of(*pid));
                if let Some(pi) = sh.pids.get_mut(pid) {
                    pi.log_start = *log_start;
                    pi.txns_start = *txns_start;
                    // A version-1 watermark moves the rows with the hash
                    // lists (apply's rule).
                    pi.rows_start = match rows {
                        Some(m) => m.rows_start,
                        None => pi.rows_start.max(*txns_start),
                    };
                }
            }
            Effect::CursorSet { pid, group, row } => {
                let term = self.term_start_us.load(Ordering::Acquire);
                let now = self.now_us();
                let grace = self.grace();
                let mut woken = None;
                {
                    let mut guard = self.shard(shard_of(*pid));
                    let sh = &mut *guard;
                    sh.touch(*pid);
                    let Some(gid) = sh.pids.get(pid).and_then(|pi| {
                        pi.watchers
                            .iter()
                            .copied()
                            .find(|gid| sh.groups.get(gid).is_some_and(|gs| gs.g.name == *group))
                    }) else {
                        return;
                    };
                    let Some(gs) = sh.groups.get_mut(&gid) else {
                        return;
                    };
                    if !gs.parts.contains_key(pid) {
                        // A watch without a part (idle, or a cold entry): a
                        // row of an earlier term may move the cursor back, and
                        // nothing else would look at the partition before its
                        // next append. The part is built from THIS row, as the
                        // adoption below rebuilds one that exists: apply
                        // reports the effect before its store commit, so a pop
                        // that built the part from the store now could read
                        // the row before it (2.12).
                        // (A part a step pinned is its step's: reserved by
                        // it, or built from its finish's row, [`super::steps`].)
                        let pin = self.pin_build(*pid, group);
                        let mut cur = match &pin {
                            super::steps::PinBuild::Finished(r) => {
                                super::state::Cur::from_row(r, term)
                            }
                            _ => super::state::Cur::from_row(row, term),
                        };
                        if let Some(l) = cur.lease.as_mut() {
                            // As below: this node's clock, no delivered set.
                            l.foreign = false;
                        }
                        if cur.lease.as_ref().is_some_and(|l| l.worker.is_empty()) {
                            cur.lease = None;
                        }
                        let mut part = super::state::Part::new(cur, true);
                        if let super::steps::PinBuild::Reserved(step) = pin {
                            part.reserved = Some(step);
                        }
                        // Adopted, durable: never "untouched" for a stopped load.
                        part.ver = 1;
                        part.durable_ver = 1;
                        if gs.cold.remove(pid) {
                            // The cold entry's slot stays, stale ([`Engine::ensure_part`]).
                            part.queued = true;
                            part.ready_stale = true;
                        }
                        let worker = part.cur.lease.as_ref().map(|l| l.worker.clone());
                        gs.parts.insert(*pid, Box::new(part));
                        self.unload.loaded.fetch_add(1, Ordering::Relaxed);
                        if let Some(w) = worker {
                            sh.index_lease(&w, *pid, gid);
                        }
                        let woke = super::pop::arm(sh, gid, *pid, now, grace);
                        drop(guard);
                        if woke {
                            self.wake_group(gid);
                        }
                        return;
                    }
                    let p = gs.parts.get_mut(pid).expect("present");
                    // Ours (a checkpoint or a transaction in flight, or the
                    // state we hold already): nothing to adopt. Also a change
                    // of ours no checkpoint carried yet (2.12, found by the
                    // concurrency stress): it is newer than any row of an
                    // earlier term, and adopting over it lost it and left
                    // the answers waiting on it unanswered for good (the
                    // adopted part looked durable, so no checkpoint took it).
                    if p.in_flight()
                        || p.dirty
                        || !p.waiters.is_empty()
                        || p.reserved.is_some()
                        || p.cur.row() == *row
                    {
                        return;
                    }
                    let old_worker = p.cur.worker().map(str::to_string);
                    p.cur = super::state::Cur::from_row(row, term);
                    if let Some(l) = p.cur.lease.as_mut() {
                        // Timed by this node's clock through a foreign writer:
                        // no grace needed, but no delivered set either.
                        l.foreign = false;
                    }
                    p.has_row = true;
                    p.seed_ts = None;
                    p.ready_at = 0;
                    p.retry_at = 0;
                    p.ver += 1;
                    p.durable_ver = p.ver;
                    let new_worker = p.cur.worker().map(str::to_string);
                    if let Some(w) = old_worker {
                        sh.unindex_lease(&w, *pid, gid);
                    }
                    if let Some(w) = new_worker {
                        let w: Arc<str> = Arc::from(w.as_str());
                        sh.index_lease(&w, *pid, gid);
                    }
                    if super::pop::arm(sh, gid, *pid, now, grace) {
                        woken = Some(gid);
                    }
                }
                if let Some(gid) = woken {
                    self.wake_group(gid);
                }
            }
            Effect::CursorDelete { pid, group } => {
                let mut guard = self.shard(shard_of(*pid));
                let sh = &mut *guard;
                sh.touch(*pid);
                let found = {
                    let Some(gid) = sh.pids.get(pid).and_then(|pi| {
                        pi.watchers
                            .iter()
                            .copied()
                            .find(|gid| sh.groups.get(gid).is_some_and(|gs| gs.g.name == *group))
                    }) else {
                        return;
                    };
                    let Some(gs) = sh.groups.get_mut(&gid) else {
                        return;
                    };
                    let ours = gs
                        .parts
                        .get(pid)
                        .is_some_and(|p| p.in_flight() || p.reserved.is_some() || !p.has_row);
                    if ours {
                        return;
                    }
                    // Somebody deleted the row (a group delete): the part
                    // goes; a whole-queue group takes the partition back as a
                    // first contact on its next pop.
                    let g = gs.g.clone();
                    (g, remove_part(sh, gid, *pid))
                };
                drop(guard);
                let (g, settled) = found;
                for a in settled {
                    self.settle(a, 1);
                }
                let mut st = lock(&g.st);
                if st.load != Load::Partial {
                    st.late.push(*pid);
                }
            }
            // A step's finished mark (`planner/cross.rs`): its reservation
            // resolves and its pins go ([`super::steps`]). Clients cannot
            // write this namespace.
            Effect::KvPut { ns, key, value, .. } if ns == crate::namespaces::CROSS_KV_NS => {
                let step = key
                    .strip_prefix("f/")
                    .and_then(crate::frames::uuid_string_to_bytes);
                if let Some(step) = step {
                    let commit = serde_json::from_slice::<serde_json::Value>(value)
                        .ok()
                        .and_then(|v| v.get("commit").and_then(serde_json::Value::as_bool))
                        .unwrap_or(false);
                    self.step_finished(step, commit);
                }
            }
            // Told by `Engine::hook_append`.
            Effect::Append { .. } => {}
            // A namespace that changes hands: apply makes the engine forget it
            // at its flag (`Engine::forget_namespace`), and its rows come while
            // nothing serves it here, before its first pop loads them.
            Effect::FlagSet { .. } | Effect::ImportRows { .. } => {}
            // Nothing the engine holds a copy of.
            Effect::Noop
            | Effect::DlqInsert { .. }
            | Effect::DlqDelete { .. }
            | Effect::KvPut { .. }
            | Effect::KvDelete { .. }
            | Effect::TimerUpsert { .. }
            | Effect::TimerDelete { .. }
            | Effect::TimerBackoff { .. }
            | Effect::StreamsQueryUpsert { .. }
            | Effect::StreamsStatePut { .. }
            | Effect::StreamsStateDelete { .. }
            | Effect::TraceAppend { .. }
            | Effect::TraceExpire { .. }
            | Effect::QuotaSet { .. }
            | Effect::EphemeralConfigSet { .. }
            | Effect::EphemeralConfigDelete { .. }
            | Effect::RequestIdsExpire { .. }
            | Effect::ClusterVersionSet { .. }
            | Effect::MembershipNote { .. }
            | Effect::TraceRecord { .. }
            | Effect::TraceTrim { .. }
            | Effect::CountersRaise { .. }
            | Effect::MoveUnindex { .. }
            | Effect::MoveDrop { .. } => {}
        }
    }

    /// Forget a partition (for every group, or only `group`'s part of it).
    pub(crate) fn drop_pid(&self, pid: Pid, group: Option<&str>) {
        let settled = {
            let mut sh = self.shard(shard_of(pid));
            let sh = &mut *sh;
            sh.touch(pid);
            let Some(pi) = sh.pids.get(&pid) else {
                return;
            };
            let gids: Vec<Gid> = pi
                .watchers
                .iter()
                .copied()
                .filter(|gid| {
                    group.is_none_or(|n| sh.groups.get(gid).is_some_and(|gs| gs.g.name == n))
                })
                .collect();
            let mut settled = Vec::new();
            for gid in gids {
                settled.extend(remove_part(sh, gid, pid));
            }
            if group.is_none() {
                sh.pids.remove(&pid);
            }
            settled
        };
        for a in settled {
            self.settle(a, 1);
        }
    }

    /// [`Self::drop_pid`] for many pids at once (a queue, tenant or group
    /// delete names every partition): one lock per shard, and each group's
    /// ready list filtered once for all of them. One `retain` per pid was
    /// quadratic in the partitions of a group, on the apply thread.
    pub(crate) fn drop_pids(&self, pids: &[Pid], group: Option<&str>) {
        if pids.len() <= 1 {
            for pid in pids {
                self.drop_pid(*pid, group);
            }
            return;
        }
        let mut by_shard: std::collections::HashMap<usize, Vec<Pid>> =
            std::collections::HashMap::new();
        for pid in pids {
            by_shard.entry(shard_of(*pid)).or_default().push(*pid);
        }
        let mut settled = Vec::new();
        for (s, list) in by_shard {
            let mut sh = self.shard(s);
            let sh = &mut *sh;
            let mut unready: std::collections::HashMap<Gid, std::collections::HashSet<Pid>> =
                std::collections::HashMap::new();
            for pid in list {
                sh.touch(pid);
                let Some(pi) = sh.pids.get(&pid) else {
                    continue;
                };
                let gids: Vec<Gid> = pi
                    .watchers
                    .iter()
                    .copied()
                    .filter(|gid| {
                        group.is_none_or(|n| sh.groups.get(gid).is_some_and(|gs| gs.g.name == n))
                    })
                    .collect();
                for gid in gids {
                    settled.extend(remove_part_with(sh, gid, pid, Some(&mut unready)));
                }
                if group.is_none() {
                    sh.pids.remove(&pid);
                }
            }
            for (gid, gone) in unready {
                if let Some(gs) = sh.groups.get_mut(&gid) {
                    filter_ready(gs, &gone);
                }
            }
        }
        for a in settled {
            self.settle(a, 1);
        }
    }

    /// Forget a group that is gone (deleted): its parts, its waiters
    /// (answered empty), what it holds; the answers waiting on its
    /// checkpoints are released.
    pub(crate) fn drop_group(&self, g: &Arc<Group>) {
        self.drop_group_with(g, Waiting::Settle);
    }

    /// Forget a group, ending the answers waiting on its checkpoints as
    /// `waiting` says.
    pub(crate) fn drop_group_with(&self, g: &Arc<Group>, waiting: Waiting) {
        g.dead.store(true, Ordering::Release);
        write(&self.reg).remove(g.id);
        let (mut waiters, held, cat_waiters) = {
            let mut st = lock(&g.st);
            st.dropped = true;
            g.sync_whole(&st);
            (
                std::mem::take(&mut st.waiters),
                std::mem::take(&mut st.held),
                std::mem::take(&mut st.cat_waiters),
            )
        };
        g.waiting.store(0, Ordering::Release);
        if !held.is_empty() {
            // Re-run against whatever takes the name next — on the serve
            // thread: this may be apply's.
            lock(&self.paused).extend(held);
            self.nudge();
        }
        let mut settled: Vec<u64> = cat_waiters.into_iter().map(|(a, _)| a).collect();
        for s in self.shards.iter() {
            let mut sh = lock(s);
            let sh = &mut *sh;
            let Some(gs) = sh.groups.remove(&g.id) else {
                continue;
            };
            waiters.extend(gs.pinned.into_values().flatten());
            for (pid, p) in gs.parts {
                settled.extend(p.waiters.iter().map(|(a, _)| *a));
                if let Some(w) = p.cur.worker() {
                    let w = w.to_string();
                    sh.unindex_lease(&w, pid, g.id);
                }
                if let Some(pi) = sh.pids.get_mut(&pid) {
                    pi.watchers.retain(|x| *x != g.id);
                    if pi.watchers.is_empty() {
                        sh.pids.remove(&pid);
                    }
                }
            }
        }
        for w in waiters {
            let _ = w.sink.send(Engine::empty_pop());
        }
        match waiting {
            Waiting::Settle => {
                for a in settled {
                    self.settle(a, 1);
                }
            }
            Waiting::Abandon => {
                settled.sort_unstable();
                settled.dedup();
                for a in settled {
                    self.abandon(a);
                }
            }
        }
        // Its due entries find no group and go.
    }
}

/// Remove one part from its shard: the answers that waited on it (settled:
/// nothing of it can become durable any more).
fn remove_part(sh: &mut super::state::Shard, gid: Gid, pid: Pid) -> Vec<u64> {
    remove_part_with(sh, gid, pid, None)
}

/// Take every slot of the `gone` pids out of the group shard's ready list and
/// count them all out of `ready_n` (2.12): every slot counts once in it, so
/// the count stays exact when a pid had two slots (a ghost or stale slot left
/// in place, [`super::state::GroupShard::forget_cold`], and a new one).
pub(super) fn filter_ready(
    gs: &mut super::state::GroupShard,
    gone: &std::collections::HashSet<Pid>,
) {
    let before = gs.ready.len();
    gs.ready.retain(|x| !gone.contains(x));
    for _ in gs.ready.len()..before {
        gs.g.unready();
    }
}

/// [`remove_part`], with the ready-list filtering deferred into `unready` when
/// the caller removes many parts and filters each list once ([`Engine::drop_pids`]).
fn remove_part_with(
    sh: &mut super::state::Shard,
    gid: Gid,
    pid: Pid,
    mut unready: Option<&mut std::collections::HashMap<Gid, std::collections::HashSet<Pid>>>,
) -> Vec<u64> {
    let mut settled = Vec::new();
    if let Some(gs) = sh.groups.get_mut(&gid) {
        // A cold entry: filtered out with the others by a bulk caller, else
        // left as a ghost slot the walk drops (no search of the list).
        if gs.forget_cold(pid) {
            if let Some(m) = unready.as_deref_mut() {
                m.entry(gid).or_default().insert(pid);
            }
        }
        if let Some(p) = gs.parts.remove(&pid) {
            settled.extend(p.waiters.iter().map(|(a, _)| *a));
            if p.queued {
                match unready.as_deref_mut() {
                    Some(m) => {
                        m.entry(gid).or_default().insert(pid);
                    }
                    None => {
                        let gone: std::collections::HashSet<Pid> = [pid].into();
                        filter_ready(gs, &gone);
                    }
                }
            }
            if let Some(w) = p.cur.worker() {
                let w = w.to_string();
                sh.unindex_lease(&w, pid, gid);
            }
        }
    }
    if let Some(pi) = sh.pids.get_mut(&pid) {
        pi.watchers.retain(|x| *x != gid);
    }
    settled
}
