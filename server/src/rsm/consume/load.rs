//! Loading groups and their parts from COMMITTED state: the queue config, the
//! group row (its subscription), the partition heads and the cursor rows the
//! checkpoints wrote — leases included, which stay LIVE (a leased batch is not
//! redelivered before its expiry; one another node's clock timed gets the skew
//! grace). The delivered set of a live lease is rebuilt from the partition's
//! stored hashes. Nothing here reads the `pending` rings.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::rsm::effect::{Effect, GroupMeta, Pid, QueueConfig, SubscriptionMode};
use crate::rsm::planner::SubIntent;
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::store::rows::{cursor_decode, partition_ref_decode, PartitionHead};
use crate::rsm::store::{keys, Keyspace, Reads, Store, StoreError, TypedReads};

use super::frames::Frames;
use super::state::{
    lock, read, shard_of, write, Cur, Group, GroupCfg, GroupShard, Load, Part, PidInfo,
};
use super::Engine;

type Result<T> = std::result::Result<T, StoreError>;

/// A group's stored policy built for a first-contact registration from a
/// pop-carried intent: `now`/`new` → `new` at the registration instant; an
/// explicit instant → `timestamp`; otherwise `all`.
pub(crate) fn registration_meta(
    namespace: &str,
    task: &str,
    intent: &SubIntent,
    conflation: bool,
    now_us: i64,
) -> GroupMeta {
    let (mode, ts) = if let Some(ts) = intent.from_us {
        (SubscriptionMode::Timestamp, ts)
    } else if intent.now || intent.mode == "new" {
        (SubscriptionMode::New, now_us)
    } else {
        (SubscriptionMode::All, i64::MIN)
    };
    GroupMeta {
        id: crate::util::uuidv7_bytes(),
        partition_name: String::new(),
        namespace: namespace.to_string(),
        task: task.to_string(),
        mode,
        subscription_timestamp_us: ts,
        conflation,
        seeded: false,
        registered_at_us: now_us,
    }
}

/// How a part's first contact seeds (no cursor row yet).
#[derive(Clone, Copy, Debug)]
pub(crate) enum Seed<'a> {
    /// The group's stored policy (or the floor when it has none).
    Policy,
    /// A pop-carried intent (a plain pinned pop of an unregistered group).
    Intent(&'a SubIntent),
}

impl Engine {
    pub(crate) fn frames<'a, R: Reads + ?Sized>(
        &self,
        r: &'a R,
        qlog: &'a Option<QLogReader>,
    ) -> Frames<'a, R> {
        Frames::new(r, qlog.as_ref(), self.mode())
    }

    /// [`Engine::frames`] for a pop: a walk under the consume shard lock does
    /// not read the queue log, it notes what it needs
    /// ([`super::frames::Frames::defer_cold`]).
    pub(crate) fn frames_deferring<'a, R: Reads + ?Sized>(
        &self,
        r: &'a R,
        qlog: &'a Option<QLogReader>,
    ) -> Frames<'a, R> {
        let mut fr = Frames::new(r, qlog.as_ref(), self.mode());
        fr.defer_cold = true;
        fr
    }

    /// The group the engine holds for `(tenant, queue, name)`, created from the
    /// committed queue config and group row on first contact. `None` when the
    /// queue does not exist.
    pub(crate) fn group_for<R: Reads + ?Sized>(
        &self,
        r: &R,
        tenant: &str,
        queue: &str,
        name: &str,
    ) -> Result<Option<Arc<Group>>> {
        if let Some(g) = read(&self.reg).get(tenant, queue, name) {
            return Ok(Some(g));
        }
        let Some(qcfg) = r.queue(tenant, queue)? else {
            return Ok(None);
        };
        let meta = r.group(tenant, queue, name)?.map(|g| g.meta);
        Ok(Some(self.intern(
            tenant,
            queue,
            name,
            GroupCfg { queue: qcfg, meta },
            Load::Partial,
        )))
    }

    /// Insert a group unless another thread did first.
    pub(crate) fn intern(
        &self,
        tenant: &str,
        queue: &str,
        name: &str,
        cfg: GroupCfg,
        load: Load,
    ) -> Arc<Group> {
        let mut reg = write(&self.reg);
        if let Some(g) = reg.get(tenant, queue, name) {
            return g;
        }
        reg.next = reg.next.wrapping_add(1);
        let g = Arc::new(Group::new(reg.next, tenant, queue, name, cfg, load));
        reg.insert(g.clone());
        g
    }

    /// Register the group (its first contact) with `meta`: the `GroupUpsert`
    /// (and the implicit `QueueUpsert` of a pop that created its queue) is owed
    /// to the next checkpoint. Returns the catalog version answers wait on.
    pub(crate) fn register(
        &self,
        g: &Arc<Group>,
        meta: GroupMeta,
        create: Option<QueueConfig>,
    ) -> u64 {
        let mut cfg = (*g.cfg()).clone();
        cfg.meta = Some(meta.clone());
        if let Some(q) = &create {
            cfg.queue = q.clone();
        }
        g.set_cfg(cfg);
        let ver = {
            let mut st = lock(&g.st);
            if let Some(q) = create {
                st.cat.push(Effect::QueueUpsert {
                    tenant: g.tenant.clone(),
                    queue: g.queue.clone(),
                    cfg: q,
                });
            }
            st.cat.push(Effect::GroupUpsert {
                tenant: g.tenant.clone(),
                queue: g.queue.clone(),
                group: g.name.clone(),
                meta,
            });
            st.cat_ver += 1;
            let first = !st.cat_dirty;
            st.cat_dirty = true;
            if first {
                lock(&self.cat_dirty).push(g.clone());
            }
            st.cat_ver
        };
        // The parts a plain pinned pop seeded from its intent, with nothing
        // delivered: the group's policy seeds them now (the planner's first
        // contact had left no cursor for them either) — a whole-queue group
        // takes them back on its next pop.
        let mut dropped: Vec<Pid> = Vec::new();
        for s in self.shards.iter() {
            let mut sh = lock(s);
            let sh = &mut *sh;
            if let Some(gs) = sh.groups.get_mut(&g.id) {
                let drop: Vec<Pid> = gs
                    .parts
                    .iter()
                    .filter(|(_, p)| !p.has_row && p.cur.lease.is_none() && p.reserved.is_none())
                    .map(|(pid, _)| *pid)
                    .collect();
                let mut gone: std::collections::HashSet<Pid> = std::collections::HashSet::new();
                for pid in drop {
                    gs.parts.remove(&pid);
                    gone.insert(pid);
                    if let Some(pi) = sh.pids.get_mut(&pid) {
                        pi.watchers.retain(|x| *x != g.id);
                    }
                    dropped.push(pid);
                }
                // Every slot of them, each counted out of `ready_n` (a pid
                // may hold a stale or ghost slot and a new one: one unready a
                // part left `ready_n` too high for good, 2.12).
                if !gone.is_empty() {
                    super::hooks::filter_ready(gs, &gone);
                }
            }
        }
        if !dropped.is_empty() {
            let mut st = lock(&g.st);
            if st.load != Load::Partial {
                st.late.extend(dropped);
            }
        }
        ver
    }

    /// Make sure the engine holds `(pid, group)`: read its partition head and
    /// cursor row and insert it. `false` when the partition is not one of the
    /// group's queue (or is gone). `seed` says how a first contact seeds.
    pub(crate) fn ensure_part<R: Reads + ?Sized>(
        &self,
        r: &R,
        fr: &Frames<'_, R>,
        g: &Arc<Group>,
        pid: Pid,
        seed: Seed<'_>,
        now_us: i64,
    ) -> Result<bool> {
        let si = shard_of(pid);
        {
            let sh = self.shard(si);
            if sh
                .groups
                .get(&g.id)
                .is_some_and(|gs| gs.parts.contains_key(&pid))
            {
                return Ok(true);
            }
        }
        if r.is_garbage(pid)? {
            return Ok(false);
        }
        let Some(head) = r.partition_with(pid, |p| {
            (p.tenant == g.tenant && p.queue == g.queue).then_some(p.head)
        })?
        else {
            return Ok(false);
        };
        let Some(head) = head else {
            return Ok(false);
        };
        let foreign_before = self.term_start_us.load(Ordering::Acquire);
        let cfg = g.cfg();
        let (mut cur, mut has_row, mut seed_ts) = match r.cursor(pid, &g.name)? {
            Some(row) => (Cur::from_row(&row, foreign_before), true, None),
            None => {
                let (c, ts) = self.seed(
                    fr,
                    pid,
                    head.log_start,
                    head.last_offset,
                    &cfg,
                    seed,
                    now_us,
                )?;
                (Cur::fresh(c, now_us), false, ts)
            }
        };
        // A lease carried by the row: rebuild what the ack needs from the
        // stored hashes of the leased run.
        if let Some(l) = cur.lease.as_mut() {
            if !l.worker.is_empty() {
                if l.conflated {
                    if l.delivered.is_empty() {
                        l.delivered = fr
                            .hashes(pid, l.batch_end, l.batch_end)?
                            .into_iter()
                            .map(|(_, h)| h)
                            .collect();
                    }
                } else {
                    let lo = ((cur.committed + 1).max(head.log_start as i64)).max(0) as u64;
                    let hs = fr.hashes(pid, lo, l.batch_end)?;
                    if contiguous(&hs, lo, l.batch_end) {
                        l.frames_lo = lo;
                        l.frames = hs.iter().map(|(_, h)| *h).collect();
                    }
                    if l.delivered.is_empty() {
                        let mut seen = std::collections::HashSet::new();
                        l.delivered = hs
                            .iter()
                            .map(|(_, h)| *h)
                            .filter(|h| seen.insert(*h))
                            .collect();
                    }
                }
            }
        }
        let mut guard = self.shard(si);
        let sh = &mut *guard;
        if g.dead.load(Ordering::Acquire) {
            return Ok(false);
        }
        if sh
            .groups
            .get(&g.id)
            .is_some_and(|gs| gs.parts.contains_key(&pid))
        {
            return Ok(true);
        }
        // A part a step across namespaces pinned under an earlier leader
        // ([`super::steps`]), decided under this lock, which the step's
        // finished mark takes too: built reserved by its step, or — the step
        // finished before it was built, its entry perhaps not committed in the
        // store this read saw — from the row its finish wrote.
        let mut pinned_by = None;
        match self.pin_build(pid, &g.name) {
            super::steps::PinBuild::Free => {}
            super::steps::PinBuild::Reserved(step) => pinned_by = Some(step),
            super::steps::PinBuild::Finished(row) => {
                cur = Cur::from_row(&row, foreign_before);
                if let Some(l) = cur.lease.as_mut() {
                    l.foreign = false;
                }
                has_row = true;
                seed_ts = None;
            }
        }
        // The tail as it is NOW (under the shard lock an append's hook takes):
        // an append applied since the read above is in it, a later one finds
        // this part watching.
        let now_head = r.partition_head(pid)?.unwrap_or(head);
        let grace = self.grace();
        // That append's own hook may not have run yet (apply writes the row
        // first): the parts already watching wait for it, and it would find
        // the tail raised here and arm none of them. Arm them now, as it would
        // have (2026-10-05: a new partition's first message stuck for the
        // groups that loaded it a moment before another group did).
        let mut woken = Vec::new();
        self.know_pid(sh, g, pid, &now_head, now_us, grace, &mut woken);
        if let Some(l) = cur.lease.as_ref() {
            if !l.worker.is_empty() {
                sh.index_lease(&l.worker.clone(), pid, g.id);
            }
        }
        // (A lease-less leftover of a batch end is never a hold.)
        if cur.lease.as_ref().is_some_and(|l| l.worker.is_empty()) {
            cur.lease = None;
        }
        let mut part = Part::new(cur, has_row);
        part.seed_ts = seed_ts;
        part.reserved = pinned_by;
        let gs = sh
            .groups
            .entry(g.id)
            .or_insert_with(|| GroupShard::new(g.clone()));
        // Built from a cold entry (by a walk at the front of the list, or a
        // pinned pop, an ack, a seek, a transaction anywhere in it): the part
        // keeps the entry's slot, as a part a claim by name left in the list
        // ([`Part::ready_stale`]): `arm` wakes the group if it is claimable,
        // and the walk takes the slot out when it reaches it. Its place is
        // never searched for (the list may hold millions of ids).
        if gs.cold.remove(&pid) {
            part.queued = true;
            part.ready_stale = true;
        }
        gs.parts.insert(pid, Box::new(part));
        self.unload.loaded.fetch_add(1, Ordering::Relaxed);
        super::pop::arm(sh, g.id, pid, now_us, grace);
        drop(guard);
        for gid in woken {
            self.wake_group(gid);
        }
        Ok(true)
    }

    /// Make the shard know `pid` as `now_head` (read under its lock) says, with
    /// `g` among its watchers. An append applied since the watchers last saw
    /// the tail has its hook run here first: that append's own hook may not
    /// have run yet (apply writes the row first), and it would find the tail
    /// raised here and arm none of them (2026-10-05: a new partition's first
    /// message stuck for the groups that loaded it a moment before another
    /// group did). This group's part is the one being loaded, so the hook
    /// skips it.
    #[allow(clippy::too_many_arguments)]
    fn know_pid(
        &self,
        sh: &mut super::state::Shard,
        g: &Arc<Group>,
        pid: Pid,
        now_head: &crate::rsm::store::rows::PartitionHead,
        now_us: i64,
        grace: i64,
        woken: &mut Vec<super::state::Gid>,
    ) {
        if sh
            .pids
            .get(&pid)
            .is_some_and(|pi| now_head.last_offset > pi.tail)
        {
            // Not yet a watcher of `pid`, or a watcher without a part (whose
            // cold entry, if the append queues one, is what it needs anyway).
            self.append_locked(sh, pid, now_head.last_offset, now_us, grace, woken);
        }
        let pi = sh.pids.entry(pid).or_insert_with(|| PidInfo {
            tail: now_head.last_offset,
            log_start: now_head.log_start,
            txns_start: now_head.txns_start,
            rows_start: now_head.rows_start.max(now_head.txns_start),
            last_append_us: 0,
            watchers: Default::default(),
        });
        pi.tail = pi.tail.max(now_head.last_offset);
        pi.log_start = pi.log_start.max(now_head.log_start);
        pi.txns_start = pi.txns_start.max(now_head.txns_start);
        pi.rows_start = pi.rows_start.max(now_head.rows_start).max(pi.txns_start);
        if !pi.watchers.contains(&g.id) {
            pi.watchers.push(g.id);
        }
    }

    /// A group load's look at one partition (2.12, the light load): build its
    /// part only when a timer must act on it, else leave the state the idle
    /// unloader would leave ([`super::unload`]).
    ///
    /// * Nothing to deliver and no lease: no part, only the group among the
    ///   partition's watchers (its next append queues it, below).
    /// * Something to deliver and no lease: a cold entry in the ready list
    ///   ([`GroupShard::cold`]): an id, its part built when a pop reaches it.
    /// * A lease in the cursor row (live or run out: its expiry is a timer,
    ///   and its redelivery counts the attempt), or a seed at an instant still
    ///   to come: the part, as [`Engine::ensure_part`] builds it.
    ///
    /// Never guessed towards idle: a partition wrongly called idle would hide
    /// its messages until its next append. The judgment reads what
    /// [`Engine::ensure_part`] reads first, the partition head and the cursor
    /// row; with no row, the group's seed: `all` seeds at the floor (idle only
    /// when the partition is empty), `new` / a timestamp seed after the last
    /// message older than the instant (idle only when the newest message is
    /// older than it). An append between the read and the shard lock makes an
    /// idle partition a cold one.
    pub(crate) fn load_light<R: Reads + ?Sized>(
        &self,
        r: &R,
        fr: &Frames<'_, R>,
        g: &Arc<Group>,
        pid: Pid,
        now_us: i64,
    ) -> Result<Light> {
        let si = shard_of(pid);
        {
            let sh = self.shard(si);
            if sh
                .groups
                .get(&g.id)
                .is_some_and(|gs| gs.parts.contains_key(&pid) || gs.cold.contains(&pid))
            {
                return Ok(Light::Had);
            }
        }
        if r.is_garbage(pid)? {
            return Ok(Light::Skip);
        }
        let Some(head) = r.partition_with(pid, |p| {
            (p.tenant == g.tenant && p.queue == g.queue).then_some(p.head)
        })?
        else {
            return Ok(Light::Skip);
        };
        let Some(head) = head else {
            return Ok(Light::Skip);
        };
        let cur = r
            .cursor(pid, &g.name)?
            .map(|row| (row.committed, row.batch_end.is_some()));
        let cold = light_state(&head, cur, g.cfg().seed_instant(), now_us);
        let Some(mut cold) = cold else {
            self.ensure_part(r, fr, g, pid, Seed::Policy, now_us)?;
            return Ok(Light::Built);
        };
        let mut guard = self.shard(si);
        let sh = &mut *guard;
        if g.dead.load(Ordering::Acquire) {
            return Ok(Light::Skip);
        }
        if sh
            .groups
            .get(&g.id)
            .is_some_and(|gs| gs.parts.contains_key(&pid) || gs.cold.contains(&pid))
        {
            return Ok(Light::Had);
        }
        let now_head = r.partition_head(pid)?.unwrap_or(head);
        if now_head.last_offset > head.last_offset {
            cold = true;
        }
        let grace = self.grace();
        let mut woken = Vec::new();
        self.know_pid(sh, g, pid, &now_head, now_us, grace, &mut woken);
        let gs = sh
            .groups
            .entry(g.id)
            .or_insert_with(|| GroupShard::new(g.clone()));
        if cold {
            gs.push_cold(pid);
        }
        drop(guard);
        for gid in woken {
            self.wake_group(gid);
        }
        Ok(if cold { Light::Cold } else { Light::Idle })
    }

    /// Take back what a stopped load added for `g` (L1): the cold entries,
    /// every part whose cursor row says all of it (as it was read, or its
    /// last change durable: one a pop finished meanwhile goes too, or a load
    /// that never fits would leave more of them behind each time), and the
    /// group's watch on partitions where it holds no part any more, but for
    /// one a pop waits on by name: only its next append wakes that pop. The
    /// group is left as a partial one holds it: the parts something still
    /// happens in.
    pub(crate) fn unload_load(&self, g: &Arc<Group>) {
        for si in 0..super::state::SHARDS {
            let mut guard = self.shard(si);
            let sh = &mut *guard;
            let Some(gs) = sh.groups.get_mut(&g.id) else {
                continue;
            };
            gs.cold = Default::default();
            let mut leases = Vec::new();
            gs.parts.retain(|pid, p| {
                let untouched = p.ver == 0
                    && !p.dirty
                    && !p.delete_row
                    && p.reserved.is_none()
                    && p.waiters.is_empty()
                    && p.dlq.is_empty()
                    && p.dlq_sent.is_empty()
                    && p.retry_at == 0;
                if !untouched && !(p.retry_at == 0 && super::unload::in_its_row(p)) {
                    return true;
                }
                if let Some(w) = p.cur.worker() {
                    leases.push((w.to_string(), *pid));
                }
                false
            });
            super::unload::give_back(gs);
            let before = gs.ready.len();
            let parts = &gs.parts;
            gs.ready
                .retain(|pid| parts.get(pid).is_some_and(|p| p.queued));
            for _ in gs.ready.len()..before {
                gs.g.unready();
            }
            gs.ready.shrink_to(gs.ready.len() * 2);
            for (w, pid) in leases {
                sh.unindex_lease(&w, pid, g.id);
            }
            let Some(gs) = sh.groups.get(&g.id) else {
                continue;
            };
            sh.pids.retain(|pid, pi| {
                if gs.parts.contains_key(pid)
                    || gs.pinned.contains_key(pid)
                    || !pi.watchers.contains(&g.id)
                {
                    return true;
                }
                pi.watchers.retain(|x| *x != g.id);
                !pi.watchers.is_empty()
            });
            if sh.pids.capacity() > (sh.pids.len() * 4).max(64) {
                let room = sh.pids.len() * 2;
                sh.pids.shrink_to(room);
            }
        }
    }

    /// The committed seed of a first contact and, when it is not stable yet
    /// (a subscription instant in the future), that instant.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn seed<R: Reads + ?Sized>(
        &self,
        fr: &Frames<'_, R>,
        pid: Pid,
        log_start: u64,
        tail: i64,
        cfg: &GroupCfg,
        seed: Seed<'_>,
        now_us: i64,
    ) -> Result<(i64, Option<i64>)> {
        let floor = log_start as i64 - 1;
        let ts = match (seed, &cfg.meta) {
            (Seed::Intent(intent), None) => {
                if let Some(ts) = intent.from_us {
                    Some(ts)
                } else if intent.now || intent.mode == "new" {
                    return Ok((tail, None));
                } else {
                    // No stored policy and no instant: the planner's
                    // `seed_from_intent(..).unwrap_or(-1)` (a partition whose
                    // frames retention took is then sealed by the claim).
                    return Ok((-1, None));
                }
            }
            _ => cfg.seed_instant(),
        };
        let Some(ts) = ts else {
            return Ok((floor.max(-1), None));
        };
        let s = fr.seed_from_ts(pid, log_start, tail, ts)?;
        let s = s.max(floor).max(-1);
        Ok((s, (ts > now_us).then_some(ts)))
    }

    /// Enumerate the whole queue for the group (its first wildcard contact on
    /// this leader). Runs off the tokio workers, in chunks, holding the engine
    /// only while a chunk loads (a facade that drops its engine is not kept
    /// waiting on a big queue); the commands it held run when it ends.
    ///
    /// 2.12: a light load ([`Engine::load_light`]): only partitions a timer
    /// must act on get a part; the others are a watch or a cold entry. A
    /// group that owes the conflating registrar's bulk seed (it writes a row
    /// for every part) still loads every partition as a part.
    ///
    /// The memory check (L1): before the load and after every chunk, the
    /// headroom to the guard's hard level ([`Engine::headroom`]) must hold
    /// what the rest of the load may add plus the reserve
    /// ([`Engine::load_reserve`]); else the load stops, what it added is taken
    /// back ([`Engine::unload_load`]), the group is partial again, and every
    /// command it held is refused `overloaded` (`429` + `Retry-After`): only
    /// this group is refused, and its next pop tries again. The headroom is
    /// the guard's last reading (up to a tick old): what the load added since
    /// that reading is counted against it.
    ///
    /// 2026-12-23: the partitions are read a chunk at a time, in one walk of
    /// each table ([`look`]), by several threads, and no row is read with a
    /// shard held ([`Engine::load_chunk`]). Read one by one on one thread,
    /// four reads each, 100 million partitions took 400 s.
    pub(crate) fn load_full_weak(weak: &std::sync::Weak<Engine>, g: &Arc<Group>, gen: u64) {
        let started = std::time::Instant::now();
        let full = lock(&g.st).bulk_pending;
        let Some(me) = weak.upgrade() else {
            return;
        };
        // The parts it held before: their idle looks start with the load.
        if g.whole.load(Ordering::Acquire) {
            me.arm_idle_group(g, me.now_us());
        }
        // Another group that holds the whole queue: the engine knows its
        // partitions already.
        let known = read(&me.reg)
            .of_queue(&g.tenant, &g.queue)
            .iter()
            .any(|o| o.id != g.id && lock(&o.st).load == Load::Full);
        let per = match (full, known) {
            (true, _) => FULL_ENTRY_BYTES,
            (false, false) => LIGHT_ENTRY_BYTES,
            (false, true) => LIGHT_ENTRY_BYTES - PIDINFO_BYTES,
        };
        let now = me.now_us();
        let lately = lock(&g.counted)
            .filter(|(at, _)| now.saturating_sub(*at) < COUNT_AGAIN_US)
            .map(|(_, n)| n)
            .filter(|n| {
                me.headroom()
                    .is_some_and(|h| h < (n * per).saturating_add(me.load_reserve()))
            });
        drop(me);
        let mut total = lately.unwrap_or(0);
        let mut short = lately.is_some();
        let mut res = Ok(());
        let tally = LoadTally::default();
        if !short {
            let n = AtomicU64::new(0);
            res = over_queue(weak, g, gen, &|_, pids| {
                n.fetch_add(pids.len() as u64, Ordering::Relaxed);
                Ok(true)
            });
            total = n.into_inner();
            let Some(me) = weak.upgrade() else {
                return;
            };
            if res.is_ok() {
                *lock(&g.counted) = Some((me.now_us(), total));
            }
            let no = me.load_no.fetch_add(1, Ordering::Relaxed);
            for si in 0..super::state::SHARDS {
                me.shard(si).loads.push(no);
            }
            drop(me);
            let mem = std::sync::Mutex::new(LoadMem {
                left: total,
                ..LoadMem::default()
            });
            let stopped = std::sync::atomic::AtomicBool::new(false);
            if res.is_ok() {
                res = over_queue(weak, g, gen, &|me, pids| {
                    for chunk in pids.chunks(LOAD_CHUNK) {
                        if stopped.load(Ordering::Acquire) || me.gen.load(Ordering::Acquire) != gen
                        {
                            return Ok(false);
                        }
                        if !lock(&mem).fits(me, per) {
                            stopped.store(true, Ordering::Release);
                            return Ok(false);
                        }
                        let cost = me.load_chunk(g, chunk, full, &tally)?;
                        lock(&mem).loaded(chunk.len() as u64, cost);
                        // Long polls parked on the group mid-load claim what
                        // this chunk queued ([`Engine::ensure_full`]).
                        if g.waiting.load(Ordering::Acquire) > 0 {
                            g.bump();
                            me.wake_group(g.id);
                        }
                    }
                    Ok(true)
                });
            }
            short = stopped.into_inner();
            let Some(me) = weak.upgrade() else {
                return;
            };
            for si in 0..super::state::SHARDS {
                let mut sh = me.shard(si);
                sh.loads.retain(|x| *x != no);
                if sh.loads.is_empty() {
                    sh.touched = Default::default();
                }
            }
        }
        let Some(me) = weak.upgrade() else {
            return;
        };
        if let Err(e) = &res {
            tracing::warn!(target: "rsm", error = %e, tenant = %g.tenant, queue = %g.queue,
                group = %g.name, "consume: group load failed; its commands are refused");
        }
        let (built, cold, idle) = tally.counts();
        if short && me.gen.load(Ordering::Acquire) == gen {
            me.unload_load(g);
            tracing::warn!(target: "rsm", tenant = %g.tenant, queue = %g.queue, group = %g.name,
                partitions = total, loaded = built + cold + idle,
                headroom = me.headroom().unwrap_or(0), reserve = me.load_reserve(),
                "consume: group load stopped short of memory; its pops are refused (429) until it fits");
        } else if started.elapsed() >= std::time::Duration::from_secs(1) {
            tracing::info!(target: "rsm", tenant = %g.tenant, queue = %g.queue, group = %g.name,
                partitions = total, built, with_work = cold, idle,
                ms = started.elapsed().as_millis() as u64, "consume: group loaded");
        }
        let (mut held, whole, parked) = {
            let mut st = lock(&g.st);
            st.load = if res.is_ok() && !short {
                Load::Full
            } else {
                Load::Partial
            };
            let whole = g.sync_whole(&st);
            // A stopped load: the long polls parked on the whole group
            // mid-load ([`Engine::ensure_full`]) are refused with the held
            // commands (a pinned one keeps its wait).
            let mut parked = std::collections::VecDeque::new();
            if short {
                parked = std::mem::take(&mut st.waiters);
                g.waiting.store(0, Ordering::SeqCst);
            }
            (std::mem::take(&mut st.held), whole, parked)
        };
        me.waking.parked_sub(parked.len());
        let parked: Vec<_> = parked.into_iter().map(|w| w.sink).collect();
        if me.gen.load(Ordering::Acquire) != gen {
            for h in held {
                let _ = h
                    .sink
                    .send(crate::rsm::batcher::Reply::Retry { hint: None });
            }
            return;
        }
        if short {
            me.loads_refused.fetch_add(1, Ordering::Relaxed);
            me.load_refusals
                .fetch_add((held.len() + parked.len()) as u64, Ordering::Relaxed);
            let refusal = crate::rsm::planner::Refusal::overloaded(
                "this node is short of memory to load the consumer group; nothing was claimed, \
                 try again later",
            );
            for h in held {
                let _ = h
                    .sink
                    .send(crate::rsm::batcher::Reply::Refused(refusal.clone()));
            }
            for sink in parked {
                let _ = sink.send(crate::rsm::batcher::Reply::Refused(refusal.clone()));
            }
            return;
        }
        let now = me.now_us();
        // The parts the load brought in were found holding nothing while the
        // group was not whole yet: their idle looks start now.
        if whole {
            me.arm_idle_group(g, now);
        }
        for h in held.drain(..) {
            me.run_held(h, now);
        }
        // The long polls parked mid-load look at the whole queue now, one
        // that is just parking too.
        g.bump();
        me.wake_group(g.id);
    }

    /// One chunk of a load (`pids` ascending): what [`Engine::load_light`]
    /// does for each partition, its rows read for the whole chunk first and
    /// each shard locked once for its share. Something may have happened to a
    /// partition between the two. What the shard holds of a partition says so
    /// itself: its tail, its part, its cold entry. A partition the shard did
    /// not hold is noted while a load runs ([`super::state::Shard::touch`]),
    /// and looked at alone, as is one that needs its part. The bytes added.
    fn load_chunk(
        &self,
        g: &Arc<Group>,
        pids: &[Pid],
        full: bool,
        tally: &LoadTally,
    ) -> Result<u64> {
        let now = self.now_us();
        let grace = self.grace();
        let qlog = self.log_reader();
        self.store.read(|r| {
            let fr = self.frames(r, &qlog);
            if full {
                for pid in pids {
                    self.ensure_part(r, &fr, g, *pid, Seed::Policy, now)?;
                }
                tally.add(pids.len() as u64, 0, 0);
                return Ok(pids.len() as u64 * FULL_ENTRY_BYTES);
            }
            let seed = g.cfg().seed_instant();
            let rows = look(r, g, pids)?;
            #[cfg(test)]
            if let Some(f) = lock(&self.at_look).take() {
                f();
            }
            let mut alone: Vec<Pid> = Vec::new();
            let mut by_shard: Vec<Vec<(&PartitionHead, Pid, bool)>> =
                vec![Vec::new(); super::state::SHARDS];
            for (pid, seen) in pids.iter().zip(&rows) {
                let Some(head) = &seen.head else {
                    continue;
                };
                match light_state(head, seen.cur, seed, now) {
                    Some(cold) => by_shard[shard_of(*pid)].push((head, *pid, cold)),
                    None => alone.push(*pid),
                }
            }
            let (mut built, mut cold_n, mut idle_n) = (0u64, 0u64, 0u64);
            let mut cost = 0u64;
            let mut woken = Vec::new();
            // The threads of a load begin at different shards.
            let from = (pids[0] as usize / LOAD_CHUNK) % super::state::SHARDS;
            for si in (from..super::state::SHARDS).chain(0..from) {
                if by_shard[si].is_empty() {
                    continue;
                }
                let mut guard = self.shard(si);
                let sh = &mut *guard;
                if g.dead.load(Ordering::Acquire) {
                    return Ok(0);
                }
                sh.groups
                    .entry(g.id)
                    .or_insert_with(|| GroupShard::new(g.clone()));
                for (head, pid, cold) in &by_shard[si] {
                    if sh.touched.contains(pid) {
                        alone.push(*pid);
                        continue;
                    }
                    if sh.groups[&g.id].parts.contains_key(pid)
                        || sh.groups[&g.id].cold.contains(pid)
                    {
                        continue;
                    }
                    let knew = sh.pids.len();
                    self.know_pid(sh, g, *pid, head, now, grace, &mut woken);
                    if sh.pids.len() > knew {
                        cost += PIDINFO_BYTES;
                    }
                    // An append the rows were read before is work.
                    let cold = *cold
                        || sh
                            .pids
                            .get(pid)
                            .is_some_and(|pi| pi.tail > head.last_offset);
                    if cold {
                        if let Some(gs) = sh.groups.get_mut(&g.id) {
                            gs.push_cold(*pid);
                        }
                        cost += LIGHT_ENTRY_BYTES - PIDINFO_BYTES;
                        cold_n += 1;
                    } else {
                        idle_n += 1;
                    }
                }
            }
            woken.sort_unstable();
            woken.dedup();
            for gid in woken {
                self.wake_group(gid);
            }
            for pid in alone {
                match self.load_light(r, &fr, g, pid, now)? {
                    Light::Built => {
                        cost += FULL_ENTRY_BYTES;
                        built += 1;
                    }
                    Light::Cold => {
                        cost += LIGHT_ENTRY_BYTES;
                        cold_n += 1;
                    }
                    Light::Idle => {
                        cost += PIDINFO_BYTES;
                        idle_n += 1;
                    }
                    Light::Had | Light::Skip => {}
                }
            }
            tally.add(built, cold_n, idle_n);
            Ok(cost)
        })
    }

    /// Attach the partitions created since the group's load (and the parts a
    /// row delete dropped): each becomes a part seeded by the group's policy.
    pub(crate) fn attach_late<R: Reads + ?Sized>(
        &self,
        r: &R,
        fr: &Frames<'_, R>,
        g: &Arc<Group>,
        now_us: i64,
    ) -> Result<()> {
        let late = {
            let mut st = lock(&g.st);
            if st.late.is_empty() || st.load != Load::Full {
                return Ok(());
            }
            std::mem::take(&mut st.late)
        };
        for pid in late {
            self.ensure_part(r, fr, g, pid, Seed::Policy, now_us)?;
        }
        Ok(())
    }

    /// Start a group's full load on a blocking thread (the command that needed
    /// it is held in the group until the load ends), or queue it behind the
    /// loads running when `QUEEN_CONSUME_LOADS_MAX` of them already do: a load
    /// thread that ends takes the next one waiting.
    pub(crate) fn spawn_load(&self, g: Arc<Group>) {
        let Some(me) = self.arc() else {
            return;
        };
        {
            let mut q = lock(&self.load_wait);
            if self.loading.load(Ordering::Acquire) >= self.k.loads_max {
                q.push_back(g);
                return;
            }
            self.loading.fetch_add(1, Ordering::AcqRel);
        }
        // Weak: a load must not keep the engine (and its store) alive past
        // its facade.
        let weak = Arc::downgrade(&me);
        drop(me);
        let job = move || {
            let mut g = g;
            loop {
                let gen = match weak.upgrade() {
                    Some(me) => me.gen.load(Ordering::Acquire),
                    None => return,
                };
                if !g.dead.load(Ordering::Acquire) {
                    Engine::load_full_weak(&weak, &g, gen);
                }
                let Some(me) = weak.upgrade() else {
                    return;
                };
                let mut q = lock(&me.load_wait);
                match q.pop_front() {
                    Some(next) => g = next,
                    None => {
                        me.loading.fetch_sub(1, Ordering::AcqRel);
                        return;
                    }
                }
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(h) => {
                h.spawn_blocking(job);
            }
            Err(_) => {
                std::thread::Builder::new()
                    .name("consume-load".into())
                    .spawn(job)
                    .expect("spawn the consume load thread");
            }
        }
    }
}

/// Partitions read, checked against the memory and placed at a time.
const LOAD_CHUNK: usize = 1024;

/// The pids a load's thread takes at a time: those from the queue's next
/// partition on, whatever the distance to it.
pub(super) const LOAD_RANGE: u64 = 16 * LOAD_CHUNK as u64;

/// A refused load's count of the queue's partitions serves this long.
const COUNT_AGAIN_US: i64 = 60 * super::SEC_US;

/// Threads of one load: a third of the node's cores, eight at most (the
/// leader serves everybody else meanwhile).
fn load_threads() -> usize {
    std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .div_ceil(3)
        .min(8)
}

/// What [`over_queue`] runs on some of the queue's pids: whether to go on.
type OnPids<'a> = &'a (dyn Fn(&Arc<Engine>, &[Pid]) -> Result<bool> + Sync);

/// `f` over the pids of `g`'s queue, ascending within a call and every one in
/// one call, on [`load_threads`] threads when they are more than one range
/// holds. The engine is held for a call only. Ends early, `Ok`, when the
/// engine is gone or of another term, or when `f` says `false`.
fn over_queue(weak: &std::sync::Weak<Engine>, g: &Group, gen: u64, f: OnPids<'_>) -> Result<()> {
    // Where the next range is looked for; `None`: past the last partition.
    let next = std::sync::Mutex::new(Some(0u64));
    let failed = std::sync::Mutex::new(None);
    let first = |me: &Engine, from: Pid| -> Result<Option<Pid>> {
        me.store.read(|r| {
            let mut at = None;
            r.scan_queue_partitions(&g.tenant, &g.queue, Some(from), 1, &mut |pid| {
                at = Some(pid);
                false
            })?;
            Ok(at)
        })
    };
    // One range: `false` when there is no more to do.
    let step = || -> Result<bool> {
        let Some(me) = weak.upgrade() else {
            return Ok(false);
        };
        if me.gen.load(Ordering::Acquire) != gen {
            return Ok(false);
        }
        let from = {
            let mut next = lock(&next);
            let Some(at) = *next else {
                return Ok(false);
            };
            let from = first(&me, at)?;
            *next = from.and_then(|p| p.checked_add(LOAD_RANGE));
            from
        };
        let Some(from) = from else {
            return Ok(false);
        };
        let mut pids = Vec::new();
        me.store.read(|r| {
            r.scan_queue_partitions(
                &g.tenant,
                &g.queue,
                Some(from),
                LOAD_RANGE as usize,
                &mut |pid| {
                    let inside = pid - from < LOAD_RANGE;
                    if inside {
                        pids.push(pid);
                    }
                    inside
                },
            )
        })?;
        Ok(pids.is_empty() || f(&me, &pids)?)
    };
    let work = || loop {
        if crate::rsm::facade::warm::is_shutting_down() {
            *lock(&next) = None;
            return;
        }
        let more = match step() {
            Ok(more) => more,
            Err(e) => {
                lock(&failed).get_or_insert(e);
                false
            }
        };
        if !more {
            *lock(&next) = None;
        }
        if lock(&next).is_none() {
            return;
        }
    };
    let (store, many) = match weak.upgrade() {
        Some(me) => {
            let many = match first(&me, 0)?.and_then(|p| p.checked_add(LOAD_RANGE)) {
                Some(at) => first(&me, at)?.is_some(),
                None => false,
            };
            (me.store.clone(), many)
        }
        None => return Ok(()),
    };
    let _seq = store.sequential_hint();
    let threads = if many { load_threads() } else { 1 };
    std::thread::scope(|s| {
        for _ in 1..threads {
            s.spawn(work);
        }
        work();
    });
    drop(_seq);
    match failed.into_inner().unwrap_or_else(|p| p.into_inner()) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// The memory check of one load, shared by its threads.
#[derive(Default)]
struct LoadMem {
    /// The guard's last reading, and what the load added since.
    seen: Option<u64>,
    added: u64,
    /// Partitions still to load.
    left: u64,
}

impl LoadMem {
    fn fits(&mut self, me: &Engine, per: u64) -> bool {
        let Some(h) = me.headroom() else {
            return true;
        };
        if self.seen != Some(h) {
            self.seen = Some(h);
            self.added = 0;
        }
        h.saturating_sub(self.added)
            >= self
                .left
                .saturating_mul(per)
                .saturating_add(me.load_reserve())
    }

    fn loaded(&mut self, partitions: u64, bytes: u64) {
        self.left = self.left.saturating_sub(partitions);
        self.added = self.added.saturating_add(bytes);
    }
}

/// What a load did, for its log line: parts built, cold entries, watches.
#[derive(Default)]
struct LoadTally([AtomicU64; 3]);

impl LoadTally {
    fn add(&self, built: u64, cold: u64, idle: u64) {
        for (a, n) in self.0.iter().zip([built, cold, idle]) {
            a.fetch_add(n, Ordering::Relaxed);
        }
    }

    fn counts(&self) -> (u64, u64, u64) {
        let [a, b, c] = &self.0;
        (
            a.load(Ordering::Relaxed),
            b.load(Ordering::Relaxed),
            c.load(Ordering::Relaxed),
        )
    }
}

/// What the rows say of one partition for one group.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Seen {
    /// `None`: not a partition of the group's queue, or being deleted.
    pub head: Option<PartitionHead>,
    /// The group's cursor row: its position, and whether it carries a batch.
    pub cur: Option<(i64, bool)>,
}

/// What a walk of [`look`] does with a row: the place of its pid, its key and
/// its value; `false` when it does not decode.
type OnRow<'a> = &'a mut dyn FnMut(usize, &[u8], &[u8]) -> bool;

/// The rows of `pids` (ascending) for `g`: one walk of each table when they
/// lie close together, a read each when they do not.
pub(crate) fn look<R: Reads + ?Sized>(r: &R, g: &Group, pids: &[Pid]) -> Result<Vec<Seen>> {
    let mut out = vec![Seen::default(); pids.len()];
    let (Some(first), Some(last)) = (pids.first(), pids.last()) else {
        return Ok(out);
    };
    let span = last - first;
    if span / 8 > pids.len() as u64 {
        return pids.iter().map(|pid| look_one(r, g, *pid)).collect();
    }
    let from = keys::pid_key(*first);
    let corrupt = |ks| StoreError::corrupt(ks, "a row a group load walks");
    // `f` on the rows of `ks` whose pid is one of `pids`, by its place there;
    // where the walk ended when its limit did.
    let walk = |ks: Keyspace, limit: usize, f: OnRow<'_>| -> Result<Option<usize>> {
        let (mut i, mut ok, mut ended) = (0usize, true, false);
        let n = r.scan_raw(ks, &from, &[], limit, &mut |k, v| {
            let Some(at) = keys::pid_of(k) else {
                ok = false;
                return false;
            };
            while i < pids.len() && pids[i] < at {
                i += 1;
            }
            if i == pids.len() {
                ended = true;
                return false;
            }
            if pids[i] == at {
                ok = f(i, k, v);
            }
            ok
        })?;
        if !ok {
            return Err(corrupt(ks));
        }
        Ok((n >= limit && !ended).then_some(i))
    };
    let each = usize::try_from(span)
        .unwrap_or(usize::MAX)
        .saturating_add(1);
    walk(Keyspace::Partitions, each, &mut |i, _, v| {
        let Ok(p) = partition_ref_decode(v) else {
            return false;
        };
        if p.tenant == g.tenant && p.queue == g.queue {
            out[i].head = Some(p.head);
        }
        true
    })?;
    walk(Keyspace::Garbage, each, &mut |i, _, _| {
        out[i].head = None;
        true
    })?;
    // A partition has a cursor row per group: past a few of them each, the
    // rest is read one by one.
    let ours = keys::cursors(0, &g.name);
    let stopped = walk(
        Keyspace::Cursors,
        pids.len() * CURSORS_WALKED,
        &mut |i, k, v| {
            if k[8..] == ours[8..] {
                let Ok(c) = cursor_decode(v) else {
                    return false;
                };
                out[i].cur = Some((c.committed, c.batch_end.is_some()));
            }
            true
        },
    )?;
    if let Some(i) = stopped {
        for (pid, seen) in pids[i..].iter().zip(&mut out[i..]) {
            seen.cur = cursor_seen(r, g, *pid)?;
        }
    }
    Ok(out)
}

/// Cursor rows a load's walk reads per partition, on average, at most.
const CURSORS_WALKED: usize = 16;

fn cursor_seen<R: Reads + ?Sized>(r: &R, g: &Group, pid: Pid) -> Result<Option<(i64, bool)>> {
    Ok(r.cursor(pid, &g.name)?
        .map(|c| (c.committed, c.batch_end.is_some())))
}

/// [`look`] at one partition.
pub(crate) fn look_one<R: Reads + ?Sized>(r: &R, g: &Group, pid: Pid) -> Result<Seen> {
    let mut out = Seen {
        head: None,
        cur: cursor_seen(r, g, pid)?,
    };
    if !r.is_garbage(pid)? {
        out.head = r
            .partition_with(pid, |p| {
                (p.tenant == g.tenant && p.queue == g.queue).then_some(p.head)
            })?
            .flatten();
    }
    Ok(out)
}

/// Whether a partition has work for a group whose cursor row says `cur` (its
/// position, and whether it carries a batch), or that has no row and starts at
/// `seed` ([`Engine::load_light`]). `None`: only its part can tell.
fn light_state(
    head: &PartitionHead,
    cur: Option<(i64, bool)>,
    seed: Option<i64>,
    now_us: i64,
) -> Option<bool> {
    let empty = head.last_offset < head.log_start as i64;
    match cur {
        Some((_, true)) => None,
        Some((committed, false)) => Some(committed < head.last_offset),
        None => match seed {
            None => Some(!empty),
            Some(ts) if ts > now_us => None,
            // A stamp of 0 says nothing: maybe work.
            Some(ts) => {
                Some(!(empty || (head.last_created_at_us > 0 && head.last_created_at_us < ts)))
            }
        },
    }
}

/// What [`Engine::load_light`] did with a partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Light {
    /// The group held it already (a part or a cold entry).
    Had,
    /// Not the queue's, or gone.
    Skip,
    /// A part (a lease, or a seed still to come).
    Built,
    /// Work to deliver: a cold entry.
    Cold,
    /// Nothing to deliver: a watch only.
    Idle,
}

/// What a load may add per partition, for its memory check: a part with its
/// table slot and wheel entry plus the partition's shared info (~510-590 B
/// and ~148 B measured, 2026-11-30); a cold entry (a ready slot and a set
/// slot) plus the info; the info alone.
const FULL_ENTRY_BYTES: u64 = 768;
const LIGHT_ENTRY_BYTES: u64 = 200;
const PIDINFO_BYTES: u64 = 160;

/// Whether `(off, hash)` pairs cover `lo..=hi` without a gap.
pub(crate) fn contiguous(hs: &[(u64, [u8; 16])], lo: u64, hi: u64) -> bool {
    if hi < lo {
        return hs.is_empty();
    }
    hs.len() as u64 == hi - lo + 1 && hs.first().is_some_and(|(o, _)| *o == lo)
}
