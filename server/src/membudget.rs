//! The memory plan and the byte budgets (2.12).
//!
//! Until 2.12 every bounded consumer of memory sized itself: the push
//! admission budget was "at least 128 MiB", the dedup front "at least 4 GiB",
//! a pop answer "up to 64 MiB, each". None of them looked at the node's
//! memory, and nothing bounded what they held TOGETHER: 40 pops of 60 MB at
//! once killed a 6 GiB node, and a 2 GiB node had a 4 GiB cap on one cache
//! (2026-11-30).
//!
//! # The plan
//!
//! The memory the node may use ([`plan_limit_bytes`]: the cgroup's limit,
//! else `QUEEN_MEMORY_LIMIT_BYTES`, else the machine's RAM) is divided here,
//! and every budget takes its size from this file:
//!
//! | Consumer | Default share | Setting |
//! |---|---|---|
//! | answers being built or sent (pops, fetch, feed, pages, Kafka fetch) and what a dashboard read holds | 12% (32 MiB to 4 GiB) | `QUEEN_ANSWER_BUDGET_MB` |
//! | commands in the write pipeline (push admission) | at most 12% | `QUEEN_RAFT_ADMIT_MAX_MB` |
//! | the leader's dedup front | at most 25% | `QUEEN_RAFT_DEDUP_FRONT_MB` |
//! | the stored rows kept as caches of LMDB (partitions, cursors, KV, timers…) | 30% (at least 64 MiB) | `QUEEN_STORE_CACHE_MB` |
//!
//! What is not in the table (the other stored rows every node keeps in RAM, the
//! leader's consumer state) is watched by the memory guard
//! ([`crate::memguard`]): work that would add to it asks
//! [`crate::memguard::headroom_bytes`] first.
//!
//! # The room above the hard level
//!
//! At its hard level the guard refuses what grows the stored state. Three
//! things still grow there, and they must fit in the memory above that level
//! (20% of the limit by default) or the node can be pushed past its limit by
//! work it accepts: answers being built or sent (half of the room, see "A
//! budget follows the free memory"), connections (a quarter of the room by
//! default: [`default_max_connections`]), and the Kafka facade's request
//! frames. [`PlanAtHard`] adds them up; the boot logs the sum and warns when
//! it does not fit ([`log_plan`]).
//!
//! # A byte budget
//!
//! [`ByteBudget`] is a count of bytes shared by everything that holds memory
//! of one kind. A holder takes a [`Permit`] BEFORE it allocates, and the
//! permit gives the bytes back when it is dropped. Waiters are served in
//! arrival order. A request larger than the whole budget is clamped to it: it
//! runs alone, as a command larger than the admission budget does.
//!
//! [`charged`] ties a permit to the bytes of an answer: the permit is
//! released when the last reference to those bytes goes, which for an HTTP/1
//! answer is right after the kernel took its last byte (hyper drops a chunk
//! once it is written).
//!
//! # A budget follows the free memory
//!
//! A budget's size is right while memory is free. Near the limit it was the
//! killer: the answers budget is 12% of the node's memory, and the memory
//! guard's hard level left 10% free, so 32 pops of 60 MB at once on a node at
//! its hard level took it past the limit in one second (2026-12-01). So the
//! memory guard tells every budget, at each of its ticks, how much it may
//! hand out now ([`follow_memory`], [`room_for`]): at most
//! `QUEEN_ANSWER_BUDGET_FREE_PCT` (50) percent of what is free under the
//! limit, never more than its size. While more than twice the budget is free
//! nothing changes. Below that the budget takes the difference out of
//! circulation ([`ByteBudget::set_room`]): what is free at once, the rest as
//! holders give it back, before anyone waiting gets it. Bytes already held
//! are never taken from their holder.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;

use crate::config::env_u64;

const MIB: u64 = 1 << 20;

/// The memory the plan divides when nothing says what the node has.
const FALLBACK_LIMIT_BYTES: u64 = 4 << 30;

/// What an open connection costs this node between two requests: its buffers
/// and its task (measured 2026-12-01 on 5,000 connections: 16.0 kB each). A
/// pop WAITING on it holds about 30 kB more (its request's state), which is
/// why a pop does not wait at the hard level; so above that level a
/// connection is counted at this.
pub const CONN_IDLE_BYTES: u64 = 16_000;

/// The most connections the main port serves when `QUEEN_MAX_CONNECTIONS`
/// does not say.
const MAX_CONNECTIONS_CEIL: u64 = 20_000;

/// The least a budget may hand out however short memory is: two pop pieces
/// (`QUEEN_POP_PIECE_BYTES`, 4 MiB each), so that answers keep leaving one
/// after the other instead of stopping. Past this point the node is a few
/// megabytes from its limit and no budget can save it.
const ROOM_FLOOR_BYTES: u64 = 8 * MIB;

/// The memory this node may use: the cgroup's limit, else
/// `QUEEN_MEMORY_LIMIT_BYTES` (the memory guard's own order), else the
/// machine's RAM. Read once.
pub fn plan_limit_bytes() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        crate::memguard::memory_limit()
            .or_else(crate::syscollect::memory_limit_bytes)
            .filter(|n| *n > 0)
            .unwrap_or(FALLBACK_LIMIT_BYTES)
    })
}

/// `pct` percent of `limit`, never under `floor` nor over `ceil` (`floor`
/// wins when the two cross).
pub fn share_of(limit: u64, pct: u64, floor: u64, ceil: u64) -> u64 {
    (limit / 100).saturating_mul(pct).min(ceil).max(floor)
}

/// `pct` percent of the plan's memory ([`share_of`]).
pub fn share(pct: u64, floor: u64, ceil: u64) -> u64 {
    share_of(plan_limit_bytes(), pct, floor, ceil)
}

/// The answers budget ([`answers`]): `QUEEN_ANSWER_BUDGET_MB`, else 12% of
/// the plan's memory, 32 MiB to 4 GiB.
pub fn answers_cap_bytes() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        env_u64("QUEEN_ANSWER_BUDGET_MB")
            .filter(|mb| *mb > 0)
            .map(|mb| mb.saturating_mul(MIB))
            .unwrap_or_else(|| share(12, 32 * MIB, 4096 * MIB))
    })
}

/// The most the push admission budget may default to: 12% of the plan's
/// memory, never under 16 MiB. `wanted` is what the pipeline's own arithmetic
/// asks for (`rsm/admit.rs`); an explicit `QUEEN_RAFT_ADMIT_MAX_MB` is not
/// passed through here.
pub fn push_admission_cap_bytes(wanted: u64) -> u64 {
    wanted.min(share(12, 16 * MIB, u64::MAX))
}

/// The most the leader's dedup front may default to: 25% of the plan's
/// memory, never under 32 MiB (`rsm/dedup.rs`).
pub fn dedup_front_cap_bytes() -> u64 {
    share(25, 32 * MIB, u64::MAX)
}

/// Phase 5: what the stored keyspaces kept as caches of LMDB may hold in RAM,
/// every store of the node together (one per namespace group,
/// [`crate::rsm::store::Keyspace::cacheable`]): `QUEEN_STORE_CACHE_MB` (0: no
/// limit), else 30% of the plan's memory, never under 64 MiB. A store whose
/// cached rows on disk are more than half of it opens without loading them.
pub fn store_cache_cap_bytes() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| match env_u64("QUEEN_STORE_CACHE_MB") {
        Some(mb) => mb.saturating_mul(MIB),
        None => share(30, 64 * MIB, u64::MAX),
    })
}

// ---------------------------------------------------------------------------
// A byte budget
// ---------------------------------------------------------------------------

/// Permits are counted in units of this many bytes, so that a `u32` of them
/// covers 4 TiB.
const UNIT: u64 = 1024;

/// The budget stayed full for the whole wait: the caller refuses (`429` +
/// `Retry-After`) or waits again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Full;

struct Inner {
    name: &'static str,
    sem: Arc<Semaphore>,
    cap_units: u32,
    /// Units the memory guard wants out of circulation ([`ByteBudget::set_room`]):
    /// the budget's size minus what it may hand out now. 0: all of it.
    want_out: AtomicU32,
    /// Units that ARE out of circulation: taken from the semaphore and held
    /// by nobody. Below `want_out` while holders still have the rest; they pay
    /// it as they release ([`Inner::settle`], [`Inner::pay`]).
    out: AtomicU32,
    waiting: AtomicU64,
    waited: AtomicU64,
    refused: AtomicU64,
}

impl Inner {
    /// Units the guard is still owed.
    fn owed(&self) -> u32 {
        self.want_out
            .load(Ordering::Relaxed)
            .saturating_sub(self.out.load(Ordering::Relaxed))
    }

    /// Book `n` more units as out of circulation, never past `want_out`.
    /// Returns how many were booked: the caller has, or takes, exactly those
    /// from the semaphore.
    fn book(&self, n: u32) -> u32 {
        let mut out = self.out.load(Ordering::Relaxed);
        loop {
            let take = self
                .want_out
                .load(Ordering::Relaxed)
                .saturating_sub(out)
                .min(n);
            if take == 0 {
                return 0;
            }
            match self.out.compare_exchange_weak(
                out,
                out + take,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return take,
                Err(now) => out = now,
            }
        }
    }

    /// Pay the guard from what is free now, before anyone else takes it.
    /// One atomic read when nothing is owed, which is every call while memory
    /// is free.
    fn settle(&self) {
        while self.owed() > 0 {
            let free = self.sem.available_permits().min(u32::MAX as usize) as u32;
            let take = self.book(free);
            if take == 0 {
                return;
            }
            match self.sem.try_acquire_many(take) {
                Ok(p) => p.forget(),
                // Another holder took them first: unbook, it is owed still.
                Err(_) => {
                    self.out.fetch_sub(take, Ordering::Relaxed);
                    return;
                }
            }
        }
    }

    /// A waiter was just granted `units`: the guard is paid from them first.
    /// Returns how many of them the guard took (the waiter no longer has
    /// those).
    fn pay(&self, units: u32) -> u32 {
        if self.owed() == 0 {
            return 0;
        }
        self.book(units)
    }

    /// The units the budget may hand out now.
    fn room_units(&self) -> u32 {
        self.cap_units
            .saturating_sub(self.want_out.load(Ordering::Relaxed))
            .max(1)
    }
}

/// A count of bytes shared by every holder of one kind of memory. Cheap to
/// clone (one `Arc`).
#[derive(Clone)]
pub struct ByteBudget(Arc<Inner>);

/// What a budget holds and has done, for the gauges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BudgetStats {
    pub cap_bytes: u64,
    /// What the budget may hand out now: its size, or less while memory is
    /// short ([`ByteBudget::set_room`]).
    pub room_bytes: u64,
    pub held_bytes: u64,
    pub waiting: u64,
    pub waited_total: u64,
    pub refused_total: u64,
}

impl ByteBudget {
    pub fn new(name: &'static str, cap_bytes: u64) -> ByteBudget {
        let cap_units = (cap_bytes / UNIT).clamp(1, u64::from(u32::MAX >> 4)) as u32;
        ByteBudget(Arc::new(Inner {
            name,
            sem: Arc::new(Semaphore::new(cap_units as usize)),
            cap_units,
            want_out: AtomicU32::new(0),
            out: AtomicU32::new(0),
            waiting: AtomicU64::new(0),
            waited: AtomicU64::new(0),
            refused: AtomicU64::new(0),
        }))
    }

    pub fn name(&self) -> &'static str {
        self.0.name
    }

    pub fn cap_bytes(&self) -> u64 {
        u64::from(self.0.cap_units) * UNIT
    }

    /// The units `bytes` take: rounded up, at least one, and never more than
    /// the budget may hand out now (a holder larger than that runs alone).
    fn units_for(&self, bytes: usize) -> u32 {
        (bytes as u64)
            .div_ceil(UNIT)
            .clamp(1, u64::from(self.0.room_units())) as u32
    }

    fn permit(&self, units: u32) -> Permit {
        Permit {
            inner: self.0.clone(),
            units,
        }
    }

    /// The memory guard's word on how many bytes this budget may hand out in
    /// all, from now on: its size while memory is free, less while it is
    /// short ([`room_for`]). The difference leaves circulation: what is free
    /// goes at once, the rest as holders release it, before any waiter is
    /// served. Bytes a holder already has stay with it. Called at every tick
    /// of the guard, so a call that could not finish (a holder released in
    /// between) is finished by the next one.
    pub fn set_room(&self, room_bytes: u64) {
        let cap = self.0.cap_units;
        let room = (room_bytes / UNIT).clamp(1, u64::from(cap)) as u32;
        let want = cap - room;
        self.0.want_out.store(want, Ordering::Relaxed);
        let out = self.0.out.load(Ordering::Relaxed);
        if out > want {
            // Memory eased: give the difference back to the holders.
            if self
                .0
                .out
                .compare_exchange(out, want, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                self.0.sem.add_permits((out - want) as usize);
            }
        } else {
            self.0.settle();
        }
    }

    /// Room for `bytes` now, or `None`: never waits. With waiters queued it
    /// answers `None` even when some bytes are free (they are the waiters').
    pub fn try_acquire(&self, bytes: usize) -> Option<Permit> {
        self.0.settle();
        let units = self.units_for(bytes);
        match self.0.sem.try_acquire_many(units) {
            Ok(p) => {
                p.forget();
                Some(self.permit(units))
            }
            Err(_) => None,
        }
    }

    /// Room for `bytes`, waiting up to `wait` in arrival order.
    pub async fn acquire(&self, bytes: usize, wait: Duration) -> Result<Permit, Full> {
        if let Some(p) = self.try_acquire(bytes) {
            return Ok(p);
        }
        if wait.is_zero() {
            self.0.refused.fetch_add(1, Ordering::Relaxed);
            return Err(Full);
        }
        let deadline = tokio::time::Instant::now() + wait;
        self.0.waiting.fetch_add(1, Ordering::Relaxed);
        let got = loop {
            // Asked again at every turn: the room may have changed while
            // this holder waited, and one larger than the room runs alone.
            let units = self.units_for(bytes);
            match tokio::time::timeout_at(deadline, self.0.sem.acquire_many(units)).await {
                Ok(Ok(p)) => {
                    p.forget();
                    // Memory is short and the guard is owed bytes: they come
                    // before this holder, which gives back what is left of
                    // its grant and takes its place in the queue again.
                    let paid = self.0.pay(units);
                    if paid == 0 {
                        break Ok(self.permit(units));
                    }
                    if paid < units {
                        self.0.sem.add_permits((units - paid) as usize);
                    }
                }
                _ => break Err(Full),
            }
        };
        self.0.waiting.fetch_sub(1, Ordering::Relaxed);
        match &got {
            Ok(_) => self.0.waited.fetch_add(1, Ordering::Relaxed),
            Err(_) => self.0.refused.fetch_add(1, Ordering::Relaxed),
        };
        got
    }

    /// [`ByteBudget::acquire`] for a thread that may block (the blocking
    /// pool, a thread of its own): NEVER call it on an async worker thread.
    /// Inside a runtime the wait is queued with the async waiters, in arrival
    /// order; without one it polls.
    pub fn acquire_blocking(&self, bytes: usize, wait: Duration) -> Result<Permit, Full> {
        if let Some(p) = self.try_acquire(bytes) {
            return Ok(p);
        }
        if wait.is_zero() {
            self.0.refused.fetch_add(1, Ordering::Relaxed);
            return Err(Full);
        }
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let me = self.clone();
                rt.spawn(async move {
                    // A permit nobody receives is dropped here, and released.
                    let _ = tx.send(me.acquire(bytes, wait).await);
                });
                match rx.recv_timeout(wait + Duration::from_millis(250)) {
                    Ok(got) => got,
                    Err(_) => {
                        self.0.refused.fetch_add(1, Ordering::Relaxed);
                        Err(Full)
                    }
                }
            }
            Err(_) => {
                let deadline = Instant::now() + wait;
                self.0.waiting.fetch_add(1, Ordering::Relaxed);
                let mut nap = Duration::from_micros(200);
                let got = loop {
                    if let Some(p) = self.try_acquire(bytes) {
                        break Ok(p);
                    }
                    if Instant::now() >= deadline {
                        break Err(Full);
                    }
                    std::thread::sleep(nap);
                    nap = (nap * 2).min(Duration::from_millis(5));
                };
                self.0.waiting.fetch_sub(1, Ordering::Relaxed);
                match &got {
                    Ok(_) => self.0.waited.fetch_add(1, Ordering::Relaxed),
                    Err(_) => self.0.refused.fetch_add(1, Ordering::Relaxed),
                };
                got
            }
        }
    }

    /// Count a refusal of a holder that asked for free room only and gave up
    /// (`answer_permit::spare_within`): it never stood in this budget's queue.
    pub fn note_refused(&self) {
        self.0.refused.fetch_add(1, Ordering::Relaxed);
    }

    pub fn stats(&self) -> BudgetStats {
        let free = self
            .0
            .sem
            .available_permits()
            .min(self.0.cap_units as usize) as u64;
        // What the guard took out is held by nobody.
        let out = u64::from(self.0.out.load(Ordering::Relaxed));
        BudgetStats {
            cap_bytes: self.cap_bytes(),
            room_bytes: u64::from(self.0.room_units()) * UNIT,
            held_bytes: (u64::from(self.0.cap_units) - free).saturating_sub(out) * UNIT,
            waiting: self.0.waiting.load(Ordering::Relaxed),
            waited_total: self.0.waited.load(Ordering::Relaxed),
            refused_total: self.0.refused.load(Ordering::Relaxed),
        }
    }
}

/// Bytes of a [`ByteBudget`], given back when this is dropped.
pub struct Permit {
    inner: Arc<Inner>,
    units: u32,
}

impl Permit {
    /// The bytes this permit holds (a multiple of 1 KiB).
    pub fn bytes(&self) -> u64 {
        u64::from(self.units) * UNIT
    }

    /// Keep room for `bytes` only and give the rest back now: a holder
    /// reserves its worst case before it reads, and shrinks to what it read.
    /// Never grows.
    pub fn shrink_to(&mut self, bytes: usize) {
        let keep = (bytes as u64).div_ceil(UNIT).min(u64::from(self.units)) as u32;
        if keep < self.units {
            self.inner.sem.add_permits((self.units - keep) as usize);
            self.units = keep;
        }
    }

    /// Take `more` bytes on top, if they are free now. `false` (and nothing
    /// taken) otherwise.
    pub fn try_grow(&mut self, more: usize) -> bool {
        let Ok(units) = u32::try_from((more as u64).div_ceil(UNIT)) else {
            return false;
        };
        if units == 0 {
            return true;
        }
        self.inner.settle();
        match self.inner.sem.try_acquire_many(units) {
            Ok(p) => {
                p.forget();
                self.units += units;
                true
            }
            Err(_) => false,
        }
    }

    /// Fold `other` (of the same budget) into this permit.
    pub fn absorb(&mut self, other: Permit) {
        debug_assert!(
            Arc::ptr_eq(&self.inner, &other.inner),
            "permits of two budgets"
        );
        self.units += other.units;
        std::mem::forget(other);
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.units > 0 {
            self.inner.sem.add_permits(self.units as usize);
        }
    }
}

impl std::fmt::Debug for Permit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Permit({} B)", self.bytes())
    }
}

/// A buffer and the permit that pays for it.
struct Charged<T> {
    buf: T,
    _permit: Permit,
}

impl<T: AsRef<[u8]>> AsRef<[u8]> for Charged<T> {
    fn as_ref(&self) -> &[u8] {
        self.buf.as_ref()
    }
}

/// `buf` as `Bytes` that hold `permit` until their last reference is dropped
/// (no copy). Hand them to hyper as a body chunk and the budget gets the
/// bytes back when the chunk has been written to the socket, or when the
/// connection goes.
pub fn charged<T>(buf: T, permit: Permit) -> bytes::Bytes
where
    T: AsRef<[u8]> + Send + 'static,
{
    bytes::Bytes::from_owner(Charged {
        buf,
        _permit: permit,
    })
}

// ---------------------------------------------------------------------------
// The node's budgets
// ---------------------------------------------------------------------------

/// The answers budget: the bytes of every large answer this node is building
/// or sending (a pop's pieces, a fetch, a feed page, a message or trace page,
/// a Kafka fetch), and all that a dashboard read holds from its first question
/// to its last byte ([`crate::rsm::dashboard::gather`]). Sized by
/// [`answers_cap_bytes`].
pub fn answers() -> &'static ByteBudget {
    static B: OnceLock<ByteBudget> = OnceLock::new();
    B.get_or_init(|| ByteBudget::new("answers", answers_cap_bytes()))
}

/// Every budget of the node, for the gauges.
pub fn all() -> [&'static ByteBudget; 1] {
    [answers()]
}

/// `QUEEN_ANSWER_BUDGET_FREE_PCT` (default 50, 1 to 100; 0: off): the share
/// of the memory still free under the limit that the answers budget may hand
/// out ([`room_for`]). Lower is safer near the limit and refuses large pops
/// sooner (`429`); 0 gives the budget its whole size whatever the memory, as
/// 2.12 did before this. Nothing changes while more than
/// `100 / pct` times the budget is free.
pub fn free_pct() -> u64 {
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| {
        env_u64("QUEEN_ANSWER_BUDGET_FREE_PCT")
            .unwrap_or(50)
            .min(100)
    })
}

/// How many bytes a budget of `cap` bytes may hand out when it holds `held`,
/// the process uses `rss` and may use `limit`: `pct` percent of what would be
/// free if the budget held nothing (its own holders must not make it
/// shrink), never more than `cap`, never less than [`ROOM_FLOOR_BYTES`] (or
/// `cap`, for a budget smaller than that). `pct` 0, or no limit: `cap`.
pub fn room_for(cap: u64, held: u64, rss: u64, limit: u64, pct: u64) -> u64 {
    if pct == 0 || limit == 0 {
        return cap;
    }
    let free = limit.saturating_sub(rss.saturating_sub(held));
    let share = (u128::from(free) * u128::from(pct.min(100)) / 100) as u64;
    share.clamp(ROOM_FLOOR_BYTES.min(cap), cap)
}

/// The memory guard's tick: every budget's room for the memory there is now
/// ([`room_for`], [`ByteBudget::set_room`]).
pub fn follow_memory(rss: u64, limit: u64) {
    let pct = free_pct();
    for b in all() {
        let st = b.stats();
        b.set_room(room_for(st.cap_bytes, st.held_bytes, rss, limit, pct));
    }
}

/// The memory above the guard's hard level: `limit` minus `hard_pct` percent
/// of it.
pub fn room_above_hard(limit: u64, hard_pct: u64) -> u64 {
    limit - ((u128::from(limit) * u128::from(hard_pct.min(100)) / 100) as u64)
}

/// The connections the main port serves at once when `QUEEN_MAX_CONNECTIONS`
/// does not say: as many as a quarter of the room above the hard level
/// holds at [`CONN_IDLE_BYTES`] each, between 1,000 and 20,000. A node of
/// 6 GiB or more gets the 20,000 it always had; a 2 GiB node 6,710.
pub fn default_max_connections() -> usize {
    max_connections_for(plan_limit_bytes(), crate::memguard::hard_pct())
}

fn max_connections_for(limit: u64, hard_pct: u64) -> usize {
    (room_above_hard(limit, hard_pct) / 4 / CONN_IDLE_BYTES).clamp(1_000, MAX_CONNECTIONS_CEIL)
        as usize
}

/// What may still grow once the node is at the guard's hard level, against
/// the memory above that level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlanAtHard {
    /// The memory above the hard level ([`room_above_hard`]).
    pub room_bytes: u64,
    /// What the answers budget may hand out there ([`room_for`]).
    pub answers_bytes: u64,
    /// Every connection the port may serve, idle ([`CONN_IDLE_BYTES`]).
    pub connections_bytes: u64,
    /// The Kafka facade's request frames in flight (0: the facade is off).
    pub kafka_frames_bytes: u64,
}

impl PlanAtHard {
    pub fn of(
        limit: u64,
        hard_pct: u64,
        answers_cap: u64,
        free_pct: u64,
        max_connections: u64,
        kafka_frames_bytes: u64,
    ) -> PlanAtHard {
        let room = room_above_hard(limit, hard_pct);
        PlanAtHard {
            room_bytes: room,
            answers_bytes: room_for(answers_cap, 0, limit - room, limit, free_pct),
            connections_bytes: max_connections.saturating_mul(CONN_IDLE_BYTES),
            kafka_frames_bytes,
        }
    }

    pub fn needs_bytes(&self) -> u64 {
        self.answers_bytes
            .saturating_add(self.connections_bytes)
            .saturating_add(self.kafka_frames_bytes)
    }

    pub fn fits(&self) -> bool {
        self.needs_bytes() <= self.room_bytes
    }
}

/// 1 when what may still grow at the hard level fits above it, 0 when not
/// (`queen_memory_plan_fits`); set by [`log_plan`].
static PLAN_FITS: AtomicU64 = AtomicU64::new(1);

/// Whether the boot found that the plan fits ([`PlanAtHard::fits`]).
pub fn plan_fits() -> bool {
    PLAN_FITS.load(Ordering::Relaxed) == 1
}

/// The plan, at boot: one line with every size, and a warning when what may
/// still grow at the guard's hard level does not fit above it. `max_connections`
/// is the main port's cap; `kafka_frames_bytes` the Kafka facade's
/// `QUEEN_KAFKA_INFLIGHT_BYTES`, 0 when the facade is off.
pub fn log_plan(max_connections: usize, kafka_frames_bytes: u64) {
    let limit = plan_limit_bytes();
    let hard_pct = crate::memguard::hard_pct();
    let at_hard = PlanAtHard::of(
        limit,
        hard_pct,
        answers_cap_bytes(),
        free_pct(),
        max_connections as u64,
        kafka_frames_bytes,
    );
    PLAN_FITS.store(u64::from(at_hard.fits()), Ordering::Relaxed);
    tracing::info!(
        target: "boot",
        plan_limit_bytes = limit,
        answers_budget_bytes = answers_cap_bytes(),
        dedup_front_default_cap_bytes = dedup_front_cap_bytes(),
        push_admission_most_bytes = push_admission_cap_bytes(u64::MAX),
        hard_pct,
        room_above_hard_bytes = at_hard.room_bytes,
        at_hard_answers_bytes = at_hard.answers_bytes,
        at_hard_connections_bytes = at_hard.connections_bytes,
        at_hard_kafka_frames_bytes = at_hard.kafka_frames_bytes,
        max_connections,
        fits = at_hard.fits(),
        "memory plan"
    );
    if !at_hard.fits() {
        tracing::warn!(
            target: "boot",
            room_above_hard_bytes = at_hard.room_bytes,
            needs_bytes = at_hard.needs_bytes(),
            over_by_bytes = at_hard.needs_bytes() - at_hard.room_bytes,
            "memory plan: what this node still accepts at the memory guard's hard level \
             (answers being sent, {max_connections} connections, Kafka request frames) does \
             not fit in the memory above that level, so accepted work can take the node past \
             its limit. Give it more memory, or lower QUEEN_MAX_CONNECTIONS, \
             QUEEN_KAFKA_INFLIGHT_BYTES, QUEEN_ANSWER_BUDGET_FREE_PCT or QUEEN_MEMGUARD_HARD_PCT"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_share_is_a_percentage_within_its_bounds() {
        let gib = 1u64 << 30;
        assert_eq!(
            share_of(6 * gib, 12, 32 * MIB, 4096 * MIB),
            6 * gib / 100 * 12
        );
        // A small node gets the floor, a huge one the ceiling.
        assert_eq!(share_of(128 * MIB, 12, 32 * MIB, 4096 * MIB), 32 * MIB);
        assert_eq!(share_of(512 * gib, 12, 32 * MIB, 4096 * MIB), 4096 * MIB);
        // 25% of a 2 GiB node is 512 MiB, not the 4 GiB of 2.11.
        assert!(share_of(2 * gib, 25, 32 * MIB, u64::MAX) <= 512 * MIB);
    }

    #[test]
    fn a_permit_gives_its_bytes_back() {
        let b = ByteBudget::new("t", 64 * 1024);
        let p = b.try_acquire(40 * 1024).expect("room");
        assert_eq!(b.stats().held_bytes, 40 * 1024);
        assert!(b.try_acquire(40 * 1024).is_none(), "24 KiB left");
        drop(p);
        assert_eq!(b.stats().held_bytes, 0);
        assert!(b.try_acquire(40 * 1024).is_some());
    }

    #[test]
    fn shrinking_gives_the_rest_back_at_once() {
        let b = ByteBudget::new("t", 64 * 1024);
        let mut p = b.try_acquire(64 * 1024).expect("room");
        assert!(b.try_acquire(1).is_none());
        p.shrink_to(10 * 1024);
        assert_eq!(p.bytes(), 10 * 1024);
        assert_eq!(b.stats().held_bytes, 10 * 1024);
        p.shrink_to(20 * 1024);
        assert_eq!(p.bytes(), 10 * 1024, "it never grows");
        assert!(p.try_grow(4 * 1024));
        assert_eq!(b.stats().held_bytes, 14 * 1024);
        assert!(!p.try_grow(64 * 1024));
        drop(p);
        assert_eq!(b.stats().held_bytes, 0);
    }

    #[test]
    fn a_holder_larger_than_the_budget_runs_alone() {
        let b = ByteBudget::new("t", 64 * 1024);
        let big = b.try_acquire(10 << 20).expect("clamped to the budget");
        assert_eq!(big.bytes(), 64 * 1024);
        assert!(b.try_acquire(1).is_none());
        drop(big);
        assert!(b.try_acquire(1).is_some());
    }

    #[test]
    fn the_room_is_a_share_of_what_is_free() {
        let gib = 1u64 << 30;
        let (limit, cap) = (6 * gib, 6 * gib / 100 * 12);
        // Plenty free: the whole budget, as before.
        assert_eq!(room_for(cap, 0, 2 * gib, limit, 50), cap);
        // At 90% of the limit: half of the 10% left, where the budget alone
        // (12%) would take the node past its limit.
        let rss = limit / 100 * 90;
        let room = room_for(cap, 0, rss, limit, 50);
        assert_eq!(room, (limit - rss) / 2);
        assert!(rss + room < limit && rss + cap > limit);
        // Its own holders do not shrink it: with the room in use it is the same.
        assert_eq!(room_for(cap, room, rss + room, limit, 50), room);
        // The floor when nothing is free, and never more than a small budget.
        assert_eq!(room_for(cap, 0, limit, limit, 50), ROOM_FLOOR_BYTES);
        assert_eq!(room_for(cap, 0, 2 * limit, limit, 50), ROOM_FLOOR_BYTES);
        assert_eq!(room_for(4 * MIB, 0, limit, limit, 50), 4 * MIB);
        // Off, or no limit known: the whole budget.
        assert_eq!(room_for(cap, 0, rss, limit, 0), cap);
        assert_eq!(room_for(cap, 0, rss, 0, 50), cap);
    }

    #[test]
    fn the_default_plan_fits_above_the_hard_level() {
        let gib = 1u64 << 30;
        // Every node size, with the defaults (hard 80, answers 12%, half of
        // the free memory, connections by default) and the Kafka facade off.
        for limit in [gib / 2, gib, 2 * gib, 4 * gib, 6 * gib, 16 * gib, 64 * gib] {
            let conns = max_connections_for(limit, 80) as u64;
            let cap = share_of(limit, 12, 32 * MIB, 4096 * MIB);
            let plan = PlanAtHard::of(limit, 80, cap, 50, conns, 0);
            assert!(plan.fits(), "{} MiB: {plan:?}", limit / MIB);
        }
        // 6 GiB and more keep the 20,000 connections of 2.11; less memory, fewer.
        assert_eq!(max_connections_for(6 * gib, 80), 20_000);
        assert_eq!(max_connections_for(64 * gib, 80), 20_000);
        assert_eq!(max_connections_for(2 * gib, 80), 6_710);
        assert_eq!(max_connections_for(gib / 4, 80), 1_000);
        // 2.11's plan did not fit: hard at 90, the whole answers budget, and
        // 20,000 connections on 6 GiB.
        let cap = share_of(6 * gib, 12, 32 * MIB, 4096 * MIB);
        let old = PlanAtHard::of(6 * gib, 90, cap, 0, 20_000, 0);
        assert!(!old.fits(), "{old:?}");
        assert_eq!(old.answers_bytes, cap);
        // And an operator's own numbers are checked, not trusted.
        let own = PlanAtHard::of(2 * gib, 80, 245 * MIB, 50, 20_000, 256 * MIB);
        assert!(!own.fits());
        assert!(own.needs_bytes() - own.room_bytes > 300 * MIB);
    }

    #[test]
    fn a_smaller_room_takes_what_is_free_then_what_comes_back() {
        let b = ByteBudget::new("t", 100 * 1024);
        let held = b.try_acquire(80 * 1024).expect("room");
        // Memory got short: 40 KiB may be handed out in all.
        b.set_room(40 * 1024);
        let st = b.stats();
        assert_eq!(st.room_bytes, 40 * 1024);
        assert_eq!(st.held_bytes, 80 * 1024, "a holder keeps what it has");
        assert!(
            b.try_acquire(1024).is_none(),
            "the free 20 KiB left circulation"
        );
        // The holder lets go: the guard takes its 40 first, 40 are left.
        drop(held);
        let p1 = b.try_acquire(30 * 1024).expect("within the room");
        assert_eq!(b.stats().held_bytes, 30 * 1024);
        assert!(b.try_acquire(11 * 1024).is_none(), "10 KiB left of 40");
        let p2 = b.try_acquire(10 * 1024).expect("the last 10");
        drop((p1, p2));
        assert_eq!(b.stats().held_bytes, 0);
        // Memory eased: the whole budget again.
        b.set_room(100 * 1024);
        assert_eq!(b.stats().room_bytes, 100 * 1024);
        assert_eq!(
            b.try_acquire(100 * 1024).expect("all of it").bytes(),
            100 * 1024
        );
    }

    #[test]
    fn a_holder_larger_than_the_room_runs_alone() {
        let b = ByteBudget::new("t", 100 * 1024);
        b.set_room(16 * 1024);
        let mut big = b.try_acquire(64 * 1024).expect("clamped to the room");
        assert_eq!(big.bytes(), 16 * 1024);
        assert!(b.try_acquire(1).is_none());
        assert!(!big.try_grow(1024), "growing is bound by the room too");
        drop(big);
        assert!(b.try_acquire(1).is_some());
    }

    #[tokio::test]
    async fn a_waiter_is_served_after_the_guard_is_paid() {
        let b = ByteBudget::new("t", 100 * 1024);
        let held = b.try_acquire(100 * 1024).unwrap();
        let b2 = b.clone();
        let waiter =
            tokio::spawn(async move { b2.acquire(30 * 1024, Duration::from_secs(5)).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(b.stats().waiting, 1);
        // Memory got short while it waited: 40 KiB in all, nothing free yet.
        b.set_room(40 * 1024);
        drop(held);
        let got = waiter.await.unwrap().expect("30 of the 40");
        assert_eq!(got.bytes(), 30 * 1024);
        assert_eq!(b.stats().held_bytes, 30 * 1024);
        assert!(
            b.try_acquire(11 * 1024).is_none(),
            "the guard has 60, the waiter 30"
        );
        assert!(b.try_acquire(10 * 1024).is_some());
    }

    #[tokio::test]
    async fn a_waiter_larger_than_the_room_is_refused_after_its_wait_while_others_hold_it() {
        let b = ByteBudget::new("t", 100 * 1024);
        b.set_room(40 * 1024);
        let held = b.try_acquire(40 * 1024).unwrap();
        // It asks for 60, is clamped to the room (40), and the room is taken.
        assert_eq!(
            b.acquire(60 * 1024, Duration::from_millis(40)).await.err(),
            Some(Full)
        );
        drop(held);
        // Alone, it runs.
        assert_eq!(
            b.acquire(60 * 1024, Duration::from_millis(40))
                .await
                .expect("alone")
                .bytes(),
            40 * 1024
        );
    }

    #[test]
    fn absorbed_permits_are_released_together() {
        let b = ByteBudget::new("t", 64 * 1024);
        let mut p = b.try_acquire(8 * 1024).unwrap();
        p.absorb(b.try_acquire(8 * 1024).unwrap());
        assert_eq!(p.bytes(), 16 * 1024);
        drop(p);
        assert_eq!(b.stats().held_bytes, 0);
    }

    #[tokio::test]
    async fn a_full_budget_makes_the_next_holder_wait_then_refuses() {
        let b = ByteBudget::new("t", 64 * 1024);
        let held = b.try_acquire(64 * 1024).unwrap();
        // Refused after the wait.
        let t0 = Instant::now();
        assert_eq!(
            b.acquire(1024, Duration::from_millis(40)).await.err(),
            Some(Full)
        );
        assert!(t0.elapsed() >= Duration::from_millis(35));
        assert_eq!(b.stats().refused_total, 1);
        // Served once the holder lets go.
        let b2 = b.clone();
        let waiter =
            tokio::spawn(async move { b2.acquire(32 * 1024, Duration::from_secs(5)).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(b.stats().waiting, 1);
        drop(held);
        let got = waiter.await.unwrap().expect("room after the release");
        assert_eq!(got.bytes(), 32 * 1024);
        assert_eq!(b.stats().waited_total, 1);
        assert_eq!(b.stats().waiting, 0);
    }

    #[tokio::test]
    async fn waiters_are_served_in_arrival_order() {
        let b = ByteBudget::new("t", 64 * 1024);
        let held = b.try_acquire(64 * 1024).unwrap();
        let (b1, b2) = (b.clone(), b.clone());
        // The first waiter wants most of the budget, the second a little.
        let first =
            tokio::spawn(async move { b1.acquire(60 * 1024, Duration::from_secs(5)).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let second = tokio::spawn(async move { b2.acquire(1024, Duration::from_secs(5)).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        // A late try does not jump the queue either.
        assert!(b.try_acquire(1024).is_none());
        drop(held);
        let p1 = first.await.unwrap().expect("first");
        let p2 = second.await.unwrap().expect("second fits beside it");
        assert_eq!(p1.bytes() + p2.bytes(), 61 * 1024);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_blocking_thread_waits_in_the_same_queue() {
        let b = ByteBudget::new("t", 64 * 1024);
        let held = b.try_acquire(64 * 1024).unwrap();
        let b2 = b.clone();
        let blocked = tokio::task::spawn_blocking(move || {
            b2.acquire_blocking(16 * 1024, Duration::from_secs(5))
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!blocked.is_finished());
        drop(held);
        assert_eq!(blocked.await.unwrap().expect("room").bytes(), 16 * 1024);
        // And it gives up after its wait.
        let _all = b.try_acquire(64 * 1024).unwrap();
        let b3 = b.clone();
        let refused = tokio::task::spawn_blocking(move || {
            b3.acquire_blocking(1024, Duration::from_millis(30))
        });
        assert_eq!(refused.await.unwrap().err(), Some(Full));
    }

    #[test]
    fn a_thread_without_a_runtime_polls() {
        let b = ByteBudget::new("t", 64 * 1024);
        let held = b.try_acquire(64 * 1024).unwrap();
        let b2 = b.clone();
        let t = std::thread::spawn(move || b2.acquire_blocking(1024, Duration::from_secs(5)));
        std::thread::sleep(Duration::from_millis(20));
        drop(held);
        assert!(t.join().unwrap().is_ok());
        let _all = b.try_acquire(64 * 1024).unwrap();
        assert_eq!(
            b.acquire_blocking(1024, Duration::from_millis(10)).err(),
            Some(Full)
        );
    }

    #[test]
    fn charged_bytes_hold_their_permit_until_the_last_reference_goes() {
        let b = ByteBudget::new("t", 64 * 1024);
        let permit = b.try_acquire(8 * 1024).unwrap();
        let bytes = charged(vec![7u8; 8 * 1024], permit);
        assert_eq!(bytes.len(), 8 * 1024);
        assert_eq!(bytes[0], 7);
        let half = bytes.slice(..4096);
        drop(bytes);
        assert_eq!(b.stats().held_bytes, 8 * 1024, "a slice still holds it");
        drop(half);
        assert_eq!(b.stats().held_bytes, 0);
        // A String works the same (a pop's JSON).
        let s = charged(String::from("{}"), b.try_acquire(2).unwrap());
        assert_eq!(&s[..], b"{}");
        drop(s);
        assert_eq!(b.stats().held_bytes, 0);
    }
}
