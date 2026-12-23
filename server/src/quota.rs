//! THE OCCUPANCY GATE — PLAN_KV_TIMERS.md §9.3, §9.4, §9.5, and rungs 1 and 6 of
//! the degradation ladder of §12.1.
//!
//! ---------------------------------------------------------------------------
//! WHY THERE IS NO EXACT COUNTER, which is the first thing a reader will ask
//!
//! An exact quota needs a per-tenant counter that every write of that tenant
//! updates. That counter is ONE ROW PER TENANT that every KV write must lock,
//! and it would live in the OUTERMOST of the six lock spaces (§2.1), held for
//! the whole duration of a bundle. It would serialise every write of a tenant on
//! a single row, in front of the message path. It is not merely expensive: it is
//! the exact anti-pattern the lock order exists to forbid (§2.4 D7), and the
//! wire header names it as a prohibition.
//!
//! So the quota is soft. What §9.3 corrects — and what this module implements —
//! is HOW soft.
//!
//! ---------------------------------------------------------------------------
//! THE CORRECTION, and the order-of-magnitude error it repairs
//!
//! Two design documents bounded the overrun at "write rate × 30 s", 30 s being
//! how often a broker RE-READS the measurement. But the measurement is WRITTEN
//! by the rollup, every 300 s, and no reader can be fresher than its writer. The
//! true bound of a measure-only gate is
//!
//! ```text
//! rate x (rollup period + refresh period + rollup duration)
//! ```
//!
//! which for a free tenant at 20 writes/s against a 1000-timer quota is 6600
//! rows of overrun on a 1000-row cap — 660%, sustained, never answering a single
//! 403. That does not describe a soft limit; it describes no limit.
//!
//! **THE ENFORCER IS THE LOCAL IN-PROCESS DELTA. THE MEASUREMENT ONLY RELEASES.**
//!
//!   * every broker holds the measurement it last read PLUS its own count of
//!     what it has admitted since, and refuses at `quota − measure` without
//!     waiting for a newer measurement. The block is therefore immediate for the
//!     writer that overruns, and the residual is bounded by FAN-OUT — a number
//!     the operator sizes — instead of by rate and time, which the tenant
//!     chooses. `src/tests_unit/quota_overshoot.rs` is the proof, and it runs;
//!   * the RELEASE looks only at the true measurement, with the hysteresis of
//!     `proxy/src/registry.rs:441-449`: block above the cap, release only under
//!     `release_percent` of it. Fast block, slow release. The other way round is
//!     a tenant that oscillates in and out of the block on every refresh. That
//!     is for a tenant that a measurement found full. A block that the delta
//!     alone made ends with the next measurement that finds room (`Block`);
//!   * the write path pays ONE HASHMAP LOOKUP. That is the property that makes
//!     this legal at all.
//!
//! ---------------------------------------------------------------------------
//! THE DELTA IS A MAJORANT, NEVER A RECONCILIATION
//!
//! The gate charges what a call COULD write, before the call says what it did:
//! a `put` over an existing key adds no row, and the answer does not report
//! that per op. Overestimating blocks a little early; underestimating
//! blocks late. Only the second is unsafe, so the delta is deliberately an upper
//! bound and the next refresh — not an adjustment — is what corrects it. A call
//! that was charged and then FAILED is refunded, because an outage that
//! inflated every delta would turn a cell fault (503, "not your fault") into a
//! plan verdict (403, "yours"), and §12 says a stale or failed rollup must block
//! nothing.
//!
//! ---------------------------------------------------------------------------
//! WHO MEASURES, AND WHEN
//!
//! Every broker does, for itself: it counts the tenant's rows in the store
//! ([`crate::rsm::facade::Rsm::kv_usage`], called by `handlers/kv_control.rs`).
//! The store keeps no count per tenant, so a count walks the rows, and it stops
//! once it is past the limits. That is why only a tenant with a limit on rows,
//! bytes or timers is ever counted, and only when the answer matters:
//!
//!   * it writes through this broker, and its last count is older than
//!     `QUEEN_KV_QUOTA_COUNT_S` (10 s): what the other brokers let in since,
//!     and what expired or was deleted, shows then;
//!   * its delta took half of the room the last count left, or is why a call is
//!     refused. The delta takes a `put` over an existing key for a new row, so
//!     a tenant that writes the same ten keys all day looks full and is not;
//!   * its limits changed;
//!   * every `QUEEN_KV_QUOTA_COUNT_S`, when it is refused, or wrote here since
//!     its last count, or was above `QUEEN_KV_QUOTA_HOT_PERCENT` of a limit
//!     then. Rows expire with no call to say so, and the first call after that
//!     must not be refused for them.
//!
//! A count takes out of the delta what it covers: the calls that had answered
//! when it began. A call that still runs stays charged ([`Running`]), as the
//! count may have missed its rows. So a cell of one broker lets nothing in over
//! the limit, also while it counts. There are two exceptions. What a tenant has
//! when it gets its first limit is not known until the first count ends. And a
//! write whose caller timed out or went away can land after the count that
//! covered it: the next count sees it.
//!
//! Until 2026-12-23 the measure was taken when the process started and never
//! again. Three brokers let 3,000 rows in under a limit of 1,000. And after
//! 1,000 writes through one broker, all of them to one key, it refused every
//! further one until it was restarted.
//!
//! ---------------------------------------------------------------------------
//! WHAT IS NEVER BLOCKED, and why each one would be self-defeating
//!
//!   * **reads** (§9.5): use case number one is the idempotency marker, where a
//!     refused read makes the caller repeat an external side effect; and a
//!     tenant who cannot read cannot find out what to free;
//!   * **deletes** (§9.5): the only way out of a full tenant. Structurally, not
//!     as a special case: a call that adds no rows and no bytes cannot take
//!     anyone over, so the occupancy test does not even run for it;
//!   * **timer cancels** (§9.6): the fire never switches itself off, so a tenant
//!     that cannot cancel keeps producing messages it cannot stop until the
//!     horizon or an operator. Blocking it produces the opposite of its purpose.
//!     A cancel is not rate limited either, for the same reason.
//!
//! ---------------------------------------------------------------------------
//! THE UNVALIDATED TENANT (§9.4), which is what shapes the defaults
//!
//! `server/src/tenant.rs:16-19` is explicit: with the header on, the tenant is
//! opaque and validated against nothing. A client that rotates the header every
//! request would otherwise get a fresh bucket (no rate limit), a missing quota
//! row (unlimited), a fresh key space, and a permanent entry in every per-tenant
//! map. Hence:
//!
//!   1. with `require_grant` (derived from the tenancy flag), the ABSENCE of a
//!      `queen.kv_quota` row is a DENIAL and not a permission;
//!   2. the live map is SIZE-CAPPED and the cap **denies** rather than evicts —
//!      eviction would recycle the map forever and hand every rotated id a fresh
//!      budget. A tenant that HAS a quota row is exempt: it is bounded by the
//!      control plane, and the attack is an invented id, not a configured one;
//!   3. the rollup does not create rows for a tenant with neither quota nor
//!      queues (that half lives in `026_kv_sweeper.sql`).
//!
//! The house precedent for (2) is `handlers/mod.rs`, which never caches ownership
//! NEGATIVES precisely so a forged pid cannot grow a map.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

/// Which resource ran out. The three have different remedies, so the client is
/// told which one rather than a single "quota exceeded".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resource {
    KvRows,
    KvBytes,
    Timers,
}

/// What can have a limit, in the order of every `[_; 3]` in this file.
const RESOURCES: [Resource; 3] = [Resource::KvRows, Resource::KvBytes, Resource::Timers];

/// The closed verdict set of §9.5. One enum, so the HTTP routes and the
/// transaction wire cannot answer differently for the same decision.
///
/// > **429 means retry later and it will work. 403 means retry all you like, it
/// > will not, until something changes. 503 means it is not your fault, it is
/// > the cell.**
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Allow,
    /// HTTP 403. Never 429: a `Retry-After` on a row quota is a lie — no delay
    /// resolves it — and it would make the client retry in a loop exactly when
    /// the tenant is already over. Never 507 either: that is WebDAV, no client
    /// treats it specially, and the proxy already answers 403 for the same
    /// concept, so a third status would be a second dialect of "out of space" to
    /// keep aligned across seven clients forever.
    OverQuota(Resource),
    /// HTTP 403. Not on the plan, or (with tenancy on) no quota row at all.
    NotGranted,
    /// 429, carrying the seconds to advertise in `Retry-After`.
    RateLimited(u32),
    /// HTTP 503. The per-tenant table is full (§9.4 point 2) — a cell condition, not
    /// the tenant's doing, so it gets the cell's status and not a 403.
    NoRoom,
}

impl Verdict {
    /// `(status, error code)`, or `None` when the call may proceed. The single
    /// mapping point named by `src/tests_unit/quota_gate.rs`.
    pub fn http(self) -> Option<(u16, &'static str)> {
        match self {
            Verdict::Allow => None,
            Verdict::OverQuota(Resource::KvRows) | Verdict::OverQuota(Resource::KvBytes) => {
                Some((403, "kv_quota_exceeded"))
            }
            Verdict::OverQuota(Resource::Timers) => Some((403, "timers_quota_exceeded")),
            Verdict::NotGranted => Some((403, "feature_gated")),
            Verdict::RateLimited(_) => Some((429, "rate_limited")),
            Verdict::NoRoom => Some((503, "kv_unavailable")),
        }
    }

    /// Seconds for `Retry-After`, and only where one is honest: a 403 that
    /// carried one would be telling the client that waiting helps.
    pub fn retry_after(self) -> Option<u32> {
        match self {
            Verdict::RateLimited(s) => Some(s.max(1)),
            Verdict::NoRoom => Some(1),
            _ => None,
        }
    }
}

/// One tenant's configured limits, from `queen.kv_quota`.
///
/// `None` is UNLIMITED, the same convention as the proxy's plan columns — and it
/// is only reachable when `require_grant` is off, i.e. when tenancy is off and
/// the operator is the customer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Limits {
    pub enabled: bool,
    pub max_rows: Option<i64>,
    pub max_bytes: Option<i64>,
    pub max_timers: Option<i64>,
    pub max_timer_horizon_s: Option<i64>,
    pub max_reads_per_sec: Option<u32>,
    pub max_writes_per_sec: Option<u32>,
}

impl Limits {
    /// The limits on what the tenant holds: rows, bytes, timers. None for a
    /// tenant that may not write at all.
    fn caps(&self) -> [Option<i64>; 3] {
        if !self.enabled {
            return [None; 3];
        }
        [self.max_rows, self.max_bytes, self.max_timers]
    }

    /// Is anything the tenant holds limited? Only then are its rows counted.
    fn capped(&self) -> bool {
        self.caps() != [None; 3]
    }
}

/// What one tenant holds, as a count of its rows in the store found it. Above a
/// limit it says "at least this much": the count stopped there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Measure {
    pub kv_rows: i64,
    pub kv_bytes: i64,
    pub timer_rows: i64,
    pub computed_at_ms: i64,
}

impl Measure {
    /// Rows, bytes, timers, in the order of [`Limits::caps`].
    fn held(&self) -> [i64; 3] {
        [self.kv_rows, self.kv_bytes, self.timer_rows]
    }
}

/// One row of a refresh: what the control plane says, and what the rollup saw.
#[derive(Clone, Debug)]
pub struct TenantRow {
    pub tenant: String,
    pub limits: Option<Limits>,
    pub measure: Measure,
}

/// Everything the gate is tuned by. Built from `Config` in production; `Default`
/// exists for the unit tests and is deliberately permissive, so a test that does
/// not set a knob is not silently exercising a limit.
#[derive(Clone, Copy, Debug)]
pub struct Knobs {
    /// Cap on the live per-tenant map. Denies, never evicts (§9.4 point 2).
    pub cap: usize,
    /// With tenancy on, no row means no. Derived from `QUEEN_TENANCY_HEADER`, so
    /// a self-hosted operator never has to discover why they must configure
    /// something (§9.4 point 1).
    pub require_grant: bool,
    /// Release band, as a percentage of the cap. 90, the same number and the
    /// same reasoning as `STORAGE_RELEASE_PERCENT` in the proxy.
    pub release_percent: i64,
    /// Cell-default rates, overridden downward or upward by a quota row.
    pub read_rate: u32,
    pub read_burst: u32,
    pub write_rate: u32,
    pub write_burst: u32,
    /// KV writes inside a transaction (`once()` gates, `kv` riders): their own
    /// bucket. A gate per step is the documented pattern, and the KV routes'
    /// rate would cap every app that follows it. A tenant's
    /// `max_writes_per_sec` applies to the routes only.
    pub txn_write_rate: u32,
    pub txn_write_burst: u32,
    /// The watermark above which a tenant makes the cell "hot" (§9.3): it is
    /// counted every `count_every` also while it writes nothing. 0.8, because
    /// with a soft quota 80% is already late (§14.3 point 5).
    pub hot_ratio: f64,
    /// `QUEEN_KV_QUOTA_COUNT_S`: how old a tenant's count may be when it writes
    /// here, and how often [`Quotas::ask_counts`] is called.
    pub count_every: Duration,
}

impl Default for Knobs {
    fn default() -> Self {
        Knobs {
            cap: 10_000,
            require_grant: false,
            release_percent: 90,
            // Effectively no rate limit: a unit test that has not asked for one
            // must not trip over it.
            read_rate: u32::MAX,
            read_burst: u32::MAX,
            write_rate: u32::MAX,
            write_burst: u32::MAX,
            txn_write_rate: u32::MAX,
            txn_write_burst: u32::MAX,
            hot_ratio: 0.8,
            count_every: Duration::from_secs(10),
        }
    }
}

#[cfg(test)]
pub(crate) type TestKnobs = Knobs;

/// One tenant's limits, and what it held when this process started: what its
/// entry in `live` is made of. What the counts found since is there.
#[derive(Clone, Copy, Debug, Default)]
struct Snap {
    limits: Option<Limits>,
    measure: Measure,
}

impl Snap {
    fn caps(&self) -> [Option<i64>; 3] {
        self.limits.map_or([None; 3], |l| l.caps())
    }
}

/// Which write bucket a charge spends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lane {
    /// The KV and timer routes.
    Route,
    /// KV writes inside a transaction.
    Txn,
}

/// A token bucket. Each carries its OWN last-refill instant: sharing one would
/// make an idle read budget stop accruing while writes flow, which is the
/// opposite of what separate budgets are for.
#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last_ms: i64,
}

impl Bucket {
    fn new(burst: u32) -> Self {
        Bucket {
            tokens: burst as f64,
            last_ms: crate::util::now_epoch_ms(),
        }
    }

    /// Spend one token, refilling first. `Retry-After` is never zero: it reads as
    /// "immediately" and produces a spin against a cell that just said no.
    fn take(&mut self, rate: u32, burst: u32) -> Verdict {
        let now = crate::util::now_epoch_ms();
        let dt = (now - self.last_ms).max(0) as f64 / 1000.0;
        self.last_ms = now;
        self.tokens = (self.tokens + dt * rate as f64).min(burst as f64);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            return Verdict::Allow;
        }
        let need = 1.0 - self.tokens;
        let secs = if rate == 0 { 1.0 } else { need / rate as f64 };
        Verdict::RateLimited(secs.ceil().max(1.0) as u32)
    }
}

/// Is a tenant refused more of a resource, and what says that it is full?
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Block {
    No,
    /// No count has said so. The calls let in since the last one reach the limit
    /// by what they were charged, and a `put` over an existing key is charged as
    /// a new row: there may be room all the same.
    Assumed,
    /// A count found the limit reached.
    Counted,
}

impl Block {
    /// What a count that found `held` leaves of it, under the limit `max`.
    ///
    /// Block above the cap, release only under the band — `decide_over_storage`
    /// (`proxy/src/registry.rs:441-449`), including its clause that a subject
    /// already over on the FIRST pass blocks immediately, because nothing is
    /// remembered across a restart and the band may only ever delay the RELEASE.
    ///
    /// The band is for a tenant that was full. A block that was only assumed ends
    /// with the first count that finds room: a tenant with 950 rows of 1,000 that
    /// writes over them all day never is full, and never gets under the band.
    /// Until 2026-12-23 the band held every block, and refused it for good.
    fn after(self, held: i64, max: Option<i64>, release_percent: i64) -> Block {
        let Some(max) = max else { return Block::No };
        let full = match self {
            Block::No => held > max,
            Block::Assumed => held >= max,
            // i128 so the percentage is exact for any i64 cap, with no overflow
            // and no float rounding at the boundary this exists to stabilise.
            Block::Counted => held as i128 > max as i128 * release_percent as i128 / 100,
        };
        if full {
            Block::Counted
        } else {
            Block::No
        }
    }
}

/// What a tenant's calls that have not answered yet were charged. Its entry in
/// `live` and each of those calls share it.
#[derive(Debug, Default)]
struct Open([AtomicI64; 3]);

/// What the calls of one tenant are checked against, all of it under one lock:
/// a charge sees a count that ended with all it changed, or nothing of it.
#[derive(Debug)]
struct Live {
    /// The limits on what it holds, as the snapshot has them.
    caps: [Option<i64>; 3],
    /// What the last count found. Before the first one it is what the process
    /// started with, which can be behind and is this node's own group's alone.
    held: [i64; 3],
    /// When that count ended. `None`: there was none, and the first write asks
    /// for one.
    counted_at: Option<Instant>,
    /// What the calls let in since then were charged.
    delta: [i64; 3],
    /// The part of the delta whose calls have not answered yet: a count that
    /// begins now can miss their rows.
    open: Arc<Open>,
    block: [Block; 3],
    /// Since when a count is waited for. `None`: none is.
    due: Option<Instant>,
    /// A count is under way, or rests before the next one may begin.
    counting: bool,
    read: Bucket,
    write: Bucket,
    txn_write: Bucket,
}

impl Live {
    /// The entry of a tenant with the snapshot row `s`, if it has one.
    fn new(k: &Knobs, s: Option<&Snap>) -> Self {
        let s = s.copied().unwrap_or_default();
        Live {
            caps: s.caps(),
            held: s.measure.held(),
            counted_at: None,
            delta: [0; 3],
            open: Arc::default(),
            block: [Block::No; 3],
            due: None,
            counting: false,
            read: Bucket::new(k.read_burst),
            write: Bucket::new(k.write_burst),
            txn_write: Bucket::new(k.txn_write_burst),
        }
    }

    /// Begin anew from `held`. The calls and the count that run now belong to
    /// what was before: `open` is a new one, so nothing that they do when they
    /// end touches the calls of after.
    fn restart(&mut self, held: [i64; 3]) {
        self.held = held;
        self.counted_at = None;
        self.delta = [0; 3];
        self.open = Arc::default();
        self.due = None;
        self.counting = false;
    }

    fn blocked(&self) -> bool {
        self.block != [Block::No; 3]
    }

    /// The part of a delta that a count which begins now covers: what the calls
    /// that have answered were charged.
    fn settled(&self, i: usize) -> i64 {
        // Release in the drop, Acquire here: a call that is seen as ended wrote
        // before the count reads, and one that is not seen yet stays charged.
        (self.delta[i] - self.open.0[i].load(Ordering::Acquire)).max(0)
    }

    /// Charge a call that is let in now with `add`.
    fn let_in(&mut self, add: [i64; 3]) -> Running {
        if add == [0; 3] {
            return Running::default();
        }
        for (i, n) in add.into_iter().enumerate().filter(|(_, n)| *n > 0) {
            self.delta[i] += n;
            // Relaxed: it is read with `live` locked, as this is done.
            self.open.0[i].fetch_add(n, Ordering::Relaxed);
        }
        Running {
            open: Some(self.open.clone()),
            charged: add,
        }
    }

    /// Decide the blocks again. It consults the measurement alone: the delta is
    /// this broker's own and says nothing about whether the tenant as a whole
    /// has come back under. What has no limit blocks nothing.
    fn decide(&mut self, release_percent: i64) {
        self.block = std::array::from_fn(|i| {
            self.block[i].after(self.held[i], self.caps[i], release_percent)
        });
    }
}

pub struct Quotas {
    /// The limits of each tenant that has a limits row. Read on every gated call,
    /// before `live` is locked. Written with `live` locked, so an entry there is
    /// never behind it. Never lock `live` while holding this.
    snapshot: RwLock<HashMap<String, Snap>>,
    /// Every tenant that called, and every one that is counted.
    live: Mutex<HashMap<String, Live>>,
    k: Knobs,
    /// The tenants a count was asked for and has not begun, each once.
    asked: Mutex<Vec<String>>,
    /// Rung when `asked` gets one more.
    wake: tokio::sync::Notify,
}

/// One count of a tenant's rows, begun by [`Quotas::start_counts`].
#[derive(Debug)]
pub struct Count {
    pub tenant: String,
    /// The tenant's limits on rows, bytes and timers: a count may stop once it
    /// is past all of them.
    pub caps: [Option<i64>; 3],
    /// What the calls that had answered when the count began were charged.
    covers: [i64; 3],
    /// From the entry it began for ([`Count::is_of`]).
    open: Arc<Open>,
}

impl Count {
    /// Did it begin for `e`? Not when the tenant was deleted and made again
    /// since: it says nothing then of the calls that `e` has charged.
    fn is_of(&self, e: &Live) -> bool {
        Arc::ptr_eq(&self.open, &e.open)
    }
}

/// A call that was let in. Keep it until the call has answered and its refund,
/// if any, is made. Until then no count takes the charge out of the delta: it
/// may have read the store before the call wrote there.
///
/// The end of a call takes no lock and looks up no tenant: it is in the path of
/// every KV write.
#[must_use = "the call is taken as answered once this is dropped"]
#[derive(Debug, Default)]
pub struct Running {
    /// `None` for a call that adds nothing.
    open: Option<Arc<Open>>,
    charged: [i64; 3],
}

impl Drop for Running {
    fn drop(&mut self) {
        let Some(open) = &self.open else { return };
        for (open, n) in open.0.iter().zip(self.charged) {
            if n > 0 {
                open.fetch_sub(n, Ordering::Release);
            }
        }
    }
}

/// What `GET /api/v1/system/kv-timers` shows of this node's gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GateStatus {
    /// Tenants with a limits row.
    pub tenants: usize,
    /// Those of them at or above the watermark, by their last count.
    pub hot: usize,
    /// How long the oldest count that is due has been waited for, 0 when none
    /// is: a value that keeps growing means that the counts fail. `None`: no
    /// tenant has a limit on what it holds, so none is ever counted.
    pub waited_ms: Option<i64>,
}

impl Quotas {
    pub fn new(k: Knobs) -> Arc<Quotas> {
        Arc::new(Quotas {
            snapshot: RwLock::new(HashMap::new()),
            live: Mutex::new(HashMap::new()),
            k,
            asked: Mutex::new(Vec::new()),
            wake: tokio::sync::Notify::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn for_test(k: Knobs) -> Quotas {
        Quotas {
            snapshot: RwLock::new(HashMap::new()),
            live: Mutex::new(HashMap::new()),
            k,
            asked: Mutex::new(Vec::new()),
            wake: tokio::sync::Notify::new(),
        }
    }

    // -----------------------------------------------------------------------
    // The refresh: the limits and the measurement of every tenant at once, when
    // the process starts. After that `set_limits` brings the limits, and a
    // count brings one tenant's measurement.
    // -----------------------------------------------------------------------

    /// Adopt a measurement.
    ///
    /// TWO RULES DECIDE WHEN A DELTA IS CLEARED, and both are load-bearing —
    /// each one is a way to hand a tenant an unlimited budget by accident.
    ///
    /// 1. **Only for tenants the snapshot contains.** A tenant the rollup has
    ///    not reached yet — brand new, or past the top-N cap — has a measurement
    ///    of zero, so its delta is the ONLY record that it has written anything.
    ///    Clearing it would give exactly the tenants the gate cannot see a fresh
    ///    budget every refresh.
    /// 2. **Only when the measurement is genuinely NEW.** The refresh runs ten
    ///    times per rollup: the measurement it reads is usually the same one it
    ///    read last time. The delta means "written since THAT measurement", so
    ///    clearing it against an unchanged measurement re-grants the whole
    ///    headroom every 30 s and turns the enforcer back into the rate-and-time
    ///    bound §9.3 exists to remove — silently, and only under multi-broker
    ///    load. `quota_overshoot.rs` case 2 is what catches it.
    ///
    /// "New" is measurement inequality, which `computed_at` alone would nearly
    /// give (the rollup stamps it with its own `p_now`) but not quite: a cell
    /// whose rollup has stopped keeps a frozen `computed_at`, and that is
    /// precisely when the delta must keep accumulating.
    pub fn refresh(&self, rows: Vec<TenantRow>) {
        let mut next: HashMap<String, Snap> = HashMap::with_capacity(rows.len());
        for r in rows {
            let s = Snap {
                limits: r.limits,
                measure: r.measure,
            };
            next.insert(r.tenant, s);
        }
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let mut snapshot = self.snapshot.write().unwrap_or_else(|p| p.into_inner());
        for (tenant, e) in live.iter_mut() {
            let s = next.get(tenant).copied();
            let prev = snapshot.get(tenant).map(|s| s.measure);
            if let Some(s) = s.filter(|s| prev != Some(s.measure)) {
                e.restart(s.measure.held());
            }
            // One without a row any more has no limits.
            e.caps = s.unwrap_or_default().caps();
            e.decide(self.k.release_percent);
        }
        *snapshot = next;
    }

    /// Update one durable RSM grant without replacing every other tenant's
    /// snapshot.  The admin endpoint calls this only after its replicated
    /// `QuotaSet` has applied; boot uses the ordinary wholesale refresh.
    pub fn upsert_limits(&self, tenant: &str, limits: Limits) {
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let mut snapshot = self.snapshot.write().unwrap_or_else(|p| p.into_inner());
        self.adopt(&mut live, &mut snapshot, tenant, limits);
    }

    /// The limits as the replicated rows say them now: `now` is every tenant
    /// that has a row. A tenant whose row is gone was deleted, and is forgotten
    /// as by [`Quotas::remove_tenant`].
    ///
    /// Every broker calls this each second with the rows of its own store
    /// (`handlers/kv_control.rs`), so a limit set through one of them holds on
    /// all. Until 2026-12-23 the others read the rows when they started and not
    /// again. Nearly always nothing changed, and this only reads the map.
    pub fn set_limits(&self, now: Vec<(String, Limits)>) {
        {
            let known = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
            let same =
                |(t, l): &(String, Limits)| known.get(t).is_some_and(|s| s.limits == Some(*l));
            if known.len() == now.len() && now.iter().all(same) {
                return;
            }
        }
        let now: HashMap<String, Limits> = now.into_iter().collect();
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let mut snapshot = self.snapshot.write().unwrap_or_else(|p| p.into_inner());
        snapshot.retain(|tenant, _| {
            let stays = now.contains_key(tenant);
            if !stays {
                live.remove(tenant);
            }
            stays
        });
        for (tenant, limits) in &now {
            self.adopt(&mut live, &mut snapshot, tenant, *limits);
        }
    }

    /// `tenant`'s limits are `l` from now on. When a limit on what it holds
    /// changed, its block is decided again and the tenant's rows are counted
    /// right away. Until 2026-12-23 a tenant that was full stayed refused after
    /// its limit was raised.
    fn adopt(
        &self,
        live: &mut HashMap<String, Live>,
        snapshot: &mut HashMap<String, Snap>,
        tenant: &str,
        l: Limits,
    ) {
        let s = snapshot.entry(tenant.to_string()).or_default();
        let before = *s;
        s.limits = Some(l);
        let (was, caps) = (before.caps(), l.caps());
        if caps == was {
            return;
        }
        if !l.capped() && !live.contains_key(tenant) {
            return;
        }
        let e = live
            .entry(tenant.to_string())
            .or_insert_with(|| Live::new(&self.k, Some(&before)));
        e.caps = caps;
        for i in (0..3).filter(|&i| caps[i] != was[i]) {
            // What had no limit was never counted: its delta is everything
            // written here since the process started, and says nothing. It begins
            // with the calls that run now, and the count that follows says the
            // rest.
            if was[i].is_none() {
                e.held[i] = 0;
                e.delta[i] -= e.settled(i);
            }
            e.block[i] = match (was[i], caps[i]) {
                // The count stopped at the old limit, and says nothing of what is
                // above it: the tenant stays refused until the next one.
                (Some(old), Some(max)) if e.held[i] > old && e.held[i] <= max => Block::Assumed,
                // The band was the old limit's. Under the new one the last count
                // decides alone, so a raise of a few percent helps at once too.
                _ => Block::No.after(e.held[i], caps[i], self.k.release_percent),
            };
        }
        if l.capped() {
            self.ask(tenant, e);
        }
    }

    pub fn remove_tenant(&self, tenant: &str) {
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let mut snapshot = self.snapshot.write().unwrap_or_else(|p| p.into_inner());
        snapshot.remove(tenant);
        live.remove(tenant);
    }

    // -----------------------------------------------------------------------
    // The counts: "WHO MEASURES, AND WHEN" at the top of this file.
    // -----------------------------------------------------------------------

    /// Ask for a count of `tenant`'s rows, unless one is waited for already.
    fn ask(&self, tenant: &str, e: &mut Live) {
        if e.due.is_some() {
            return;
        }
        e.due = Some(Instant::now());
        // One that is over rests first: `count_ended` puts the tenant in line.
        if !e.counting {
            self.line_up(tenant);
        }
    }

    fn line_up(&self, tenant: &str) {
        self.asked
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(tenant.to_string());
        self.wake.notify_one();
    }

    /// The slow clock, once every [`Quotas::count_every`]: ask for a count of
    /// each tenant that is refused, wrote here since its last count, or was
    /// above the watermark then. It reads the limits and nothing else when no
    /// tenant has one on what it holds.
    pub fn ask_counts(&self) {
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let snapshot = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        for (tenant, s) in snapshot.iter() {
            if s.limits.filter(Limits::capped).is_none() {
                continue;
            }
            // One that has not called yet has what the process started with.
            if !live.contains_key(tenant) && self.is_hot(s.caps(), s.measure.held()) {
                live.insert(tenant.clone(), Live::new(&self.k, Some(s)));
            }
            if let Some(e) = live.get_mut(tenant) {
                let wrote = (0..3).any(|i| e.settled(i) > 0);
                if wrote || e.blocked() || self.is_hot(e.caps, e.held) {
                    self.ask(tenant, e);
                }
            }
        }
    }

    /// How often [`Quotas::ask_counts`] is to be called.
    pub fn count_every(&self) -> Duration {
        self.k.count_every
    }

    /// Returns once a count was asked for since it last returned.
    pub async fn count_asked(&self) {
        self.wake.notified().await;
    }

    /// The counts that were asked for: each has begun, and is under way until
    /// [`Quotas::count_ended`].
    pub fn start_counts(&self) -> Vec<Count> {
        let asked = std::mem::take(&mut *self.asked.lock().unwrap_or_else(|p| p.into_inner()));
        if asked.is_empty() {
            return Vec::new();
        }
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let mut out = Vec::with_capacity(asked.len());
        for tenant in asked {
            // Deleted since, or in line twice as it was deleted and made again.
            let Some(e) = live.get_mut(&tenant).filter(|e| !e.counting) else {
                continue;
            };
            if e.caps == [None; 3] {
                // Its limit went away since.
                e.due = None;
                continue;
            }
            e.counting = true;
            out.push(Count {
                caps: e.caps,
                covers: std::array::from_fn(|i| e.settled(i)),
                open: e.open.clone(),
                tenant,
            });
        }
        out
    }

    /// Count `c` found `m`: what it covers leaves the delta, and the blocks are
    /// decided again. When the limits changed while it ran, it stopped at the
    /// old ones and says nothing about the new: another one follows.
    pub fn counted(&self, c: &Count, m: Measure) {
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let Some(e) = live.get_mut(&c.tenant).filter(|e| c.is_of(e)) else {
            return;
        };
        if e.caps != c.caps {
            return;
        }
        e.held = m.held();
        e.counted_at = Some(Instant::now());
        for (delta, covered) in e.delta.iter_mut().zip(c.covers) {
            *delta = (*delta - covered).max(0);
        }
        e.decide(self.k.release_percent);
        e.due = None;
    }

    /// Count `c` is over, and so is the rest after it: the next one of its
    /// tenant may begin. It does at once when one is due, and after a count that
    /// failed one is.
    pub fn count_ended(&self, c: Count) {
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(e) = live.get_mut(&c.tenant).filter(|e| c.is_of(e)) {
            e.counting = false;
            if e.due.is_some() {
                self.line_up(&c.tenant);
            }
        }
    }

    /// How long a count of `tenant`'s rows has been waited for: zero when none
    /// is.
    pub fn waited(&self, tenant: &str) -> Duration {
        let live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        live.get(tenant)
            .and_then(|e| e.due)
            .map_or(Duration::ZERO, |due| due.elapsed())
    }

    /// Is any tenant at or above the watermark (§9.3)?
    pub fn hot(&self) -> bool {
        self.status().hot > 0
    }

    /// Is a tenant that holds `held` at or above the watermark on any capped
    /// resource? An unlimited resource has no ratio: 0, never a division by zero
    /// and never a fake 1.0 (the same rule `kv_usage_step_v1` applies to the
    /// gauges).
    fn is_hot(&self, caps: [Option<i64>; 3], held: [i64; 3]) -> bool {
        caps.into_iter().zip(held).any(|(max, v)| match max {
            Some(m) if m > 0 => v as f64 / m as f64 >= self.k.hot_ratio,
            _ => false,
        })
    }

    /// What `GET /api/v1/system/kv-timers` shows of this gate.
    pub fn status(&self) -> GateStatus {
        let live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        let snapshot = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        let hot = snapshot
            .iter()
            .filter(|(tenant, s)| match live.get(*tenant) {
                Some(e) => self.is_hot(e.caps, e.held),
                None => self.is_hot(s.caps(), s.measure.held()),
            });
        let counts = snapshot
            .values()
            .filter_map(|s| s.limits)
            .any(|l| l.capped());
        let oldest = live.values().filter_map(|e| e.due).min();
        let waited = oldest.map_or(Duration::ZERO, |due| due.elapsed());
        GateStatus {
            tenants: snapshot.len(),
            hot: hot.count(),
            waited_ms: counts.then_some(waited.as_millis() as i64),
        }
    }

    // -----------------------------------------------------------------------
    // The gates.
    // -----------------------------------------------------------------------

    /// A read. No grant check and no occupancy check — §9.5 makes reads
    /// unconditional — but it does take a token, because rung 1 of the ladder is
    /// "the customer over their own rate slows down first, and knows it is
    /// theirs" and a read storm is the commonest way to get there.
    pub fn check_kv_read(&self, tenant: &str) -> Verdict {
        self.with_live(tenant, |k, snap, e| {
            let (rate, burst) = read_rate(k, snap);
            e.read.take(rate, burst)
        })
    }

    /// A KV write, charged at its upper bound. `add_rows`/`add_bytes` are what
    /// the call could ADD; a call that adds neither is a delete or an in-place
    /// update and is never refused on occupancy.
    pub fn begin_kv_write(
        &self,
        tenant: &str,
        add_rows: i64,
        add_bytes: i64,
    ) -> Result<Running, Verdict> {
        self.charge(tenant, [add_rows, add_bytes, 0], Lane::Route)
    }

    /// The KV writes of one transaction: the same grant and occupancy as
    /// [`Quotas::begin_kv_write`], the transaction bucket's rate.
    pub fn begin_kv_txn_write(
        &self,
        tenant: &str,
        add_rows: i64,
        add_bytes: i64,
    ) -> Result<Running, Verdict> {
        self.charge(tenant, [add_rows, add_bytes, 0], Lane::Txn)
    }

    /// A timer schedule, `n` timers. A reschedule counts as a schedule: it is the
    /// same upsert and, at schedule time, indistinguishable (§9.7).
    pub fn begin_timers(&self, tenant: &str, n: i64) -> Result<Running, Verdict> {
        self.charge(tenant, [0, 0, n], Lane::Route)
    }

    /// §9.6 — never blocked, by anything, ever. Not by quota, not by a grant, not
    /// by a rate. The fire does not stop, so the stop button must not either.
    pub fn check_timers_cancel(&self, _tenant: &str) -> Verdict {
        Verdict::Allow
    }

    /// The horizon in force for this tenant: the cell's, narrowed by the plan's
    /// if the plan's is narrower. A tenant row may only ever tighten it — a plan
    /// limit that the cell default could silently widen would be no limit
    /// (§9.2).
    pub fn horizon_ms(&self, tenant: &str, cell_ms: i64) -> i64 {
        let snap = match self.snapshot.read() {
            Ok(g) => g.get(tenant).copied(),
            Err(p) => p.into_inner().get(tenant).copied(),
        };
        match snap
            .and_then(|s| s.limits)
            .and_then(|l| l.max_timer_horizon_s)
        {
            Some(s) if s > 0 => cell_ms.min(s.saturating_mul(1000)),
            _ => cell_ms,
        }
    }

    /// Give back a charge whose call did not commit. Saturating at zero: a
    /// refund that could take a delta negative would be a credit the tenant
    /// could bank against a later burst.
    pub fn refund(&self, tenant: &str, rows: i64, bytes: i64, timers: i64) {
        let back = [rows, bytes, timers];
        if back == [0; 3] {
            return;
        }
        let mut live = match self.live.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(e) = live.get_mut(tenant) {
            for (delta, n) in e.delta.iter_mut().zip(back) {
                *delta = (*delta - n).max(0);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Internals.
    // -----------------------------------------------------------------------

    /// `add`: rows, bytes, timers. Every write of every tenant comes through
    /// here, one at a time once `live` is locked. So nothing is done under that
    /// lock that can be done before it, and the end of the call does not take it
    /// a second time ([`Running`]).
    fn charge(&self, tenant: &str, add: [i64; 3], lane: Lane) -> Result<Running, Verdict> {
        // Rung 3, before anything else is spent: no grant, no answer.
        let snap = match self.snapshot.read() {
            Ok(g) => g.get(tenant).copied(),
            Err(p) => p.into_inner().get(tenant).copied(),
        };
        match snap.map(|s| s.limits) {
            None if self.k.require_grant => return Err(Verdict::NotGranted),
            Some(Some(l)) if !l.enabled => return Err(Verdict::NotGranted),
            _ => {}
        }
        let now = Instant::now();

        let mut live = match self.live.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(e) = self.entry(&mut live, tenant) else {
            return Err(Verdict::NoRoom);
        };

        // Rung 1: the bucket, before the occupancy test, because a client over
        // its rate must hear 429 ("slow down") and not 403 ("you are full").
        let v = match lane {
            Lane::Route => {
                let (rate, burst) = write_rate(&self.k, &snap);
                e.write.take(rate, burst)
            }
            Lane::Txn => e
                .txn_write
                .take(self.k.txn_write_rate, self.k.txn_write_burst),
        };
        if v != Verdict::Allow {
            return Err(v);
        }

        // Rung 6: occupancy, and it is ONLY ever the blocking half.
        //
        // THE RELEASE IS NOT HERE, and that separation is the whole of "blocco
        // veloce, rilascio lento" (§9.3). A charge sees no new measurement, so it
        // has nothing new to release ON: consulting the stale measurement here
        // would clear the block on the very next call — the measurement still
        // says zero, because the writes that filled the tenant are in the delta —
        // and the gate would then oscillate, admitting one more write per call
        // for ever. That failure passes every static reading of the code and
        // shows up only as a quota that leaks; `quota_overshoot.rs` case 2 is
        // what pins it. The release lives in `counted`, against the true
        // measurement (`Block::after`). All a charge does for it is ask for the
        // count.
        //
        // A call that adds nothing cannot take anyone over, so deletes and
        // in-place updates never reach this test at all (§9.5).
        let add = add.map(|n| n.max(0));
        let was_blocked = e.blocked();
        let full =
            (0..3).find(|&i| over(&mut e.block[i], add[i], e.held[i], e.delta[i], e.caps[i]));
        let old = e
            .counted_at
            .is_none_or(|at| now.saturating_duration_since(at) >= self.k.count_every);
        let just_blocked = full.is_some() && !was_blocked;
        if count_helps(e, add, old || just_blocked) {
            self.ask(tenant, e);
        }
        match full {
            Some(i) => Err(Verdict::OverQuota(RESOURCES[i])),
            None => Ok(e.let_in(add)),
        }
    }

    /// `tenant`'s entry, made with its first call. `None`: there is no room for
    /// one more.
    fn entry<'a>(&self, live: &'a mut HashMap<String, Live>, tenant: &str) -> Option<&'a mut Live> {
        if !live.contains_key(tenant) {
            // Read with `live` locked: a limit that changes now finds the entry.
            let snapshot = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
            let known = snapshot.get(tenant);
            // Rung 2 of §9.4: the cap denies. A tenant the control plane knows
            // about is exempt — the map is bounded for it by whoever wrote the
            // row, and the attack this defends against is an INVENTED id, not a
            // configured one.
            if known.is_none() && live.len() >= self.k.cap {
                return None;
            }
            live.insert(tenant.to_string(), Live::new(&self.k, known));
        }
        live.get_mut(tenant)
    }

    /// Shared preamble for the read gate: resolve the snapshot, honour the cap,
    /// and run `f` against this tenant's live state.
    fn with_live<F>(&self, tenant: &str, f: F) -> Verdict
    where
        F: FnOnce(&Knobs, &Option<Snap>, &mut Live) -> Verdict,
    {
        let snap = match self.snapshot.read() {
            Ok(g) => g.get(tenant).copied(),
            Err(p) => p.into_inner().get(tenant).copied(),
        };
        let mut live = match self.live.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        match self.entry(&mut live, tenant) {
            Some(e) => f(&self.k, &snap, e),
            None => Verdict::NoRoom,
        }
    }

    // ---- test-only introspection ------------------------------------------

    #[cfg(test)]
    pub(crate) fn live_len(&self) -> usize {
        self.live.lock().map(|g| g.len()).unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn delta_of(&self, tenant: &str) -> (i64, i64, i64) {
        self.live
            .lock()
            .ok()
            .and_then(|g| g.get(tenant).map(|e| (e.delta[0], e.delta[1], e.delta[2])))
            .unwrap_or((0, 0, 0))
    }

    /// Run `f` while a call that begins, or anything else that needs the gate's
    /// lock, has to wait.
    #[cfg(test)]
    pub(crate) fn while_locked<T>(&self, f: impl FnOnce() -> T) -> T {
        let _live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        f()
    }

    /// [`Quotas::begin_kv_write`], by a call that has answered when this returns.
    #[cfg(test)]
    pub(crate) fn charge_kv_write(&self, tenant: &str, add_rows: i64, add_bytes: i64) -> Verdict {
        let call = self.begin_kv_write(tenant, add_rows, add_bytes);
        call.err().unwrap_or(Verdict::Allow)
    }

    /// [`Quotas::begin_kv_txn_write`], by a call that has answered when this
    /// returns.
    #[cfg(test)]
    pub(crate) fn charge_kv_txn_write(
        &self,
        tenant: &str,
        add_rows: i64,
        add_bytes: i64,
    ) -> Verdict {
        let call = self.begin_kv_txn_write(tenant, add_rows, add_bytes);
        call.err().unwrap_or(Verdict::Allow)
    }

    /// [`Quotas::begin_timers`], by a call that has answered when this returns.
    #[cfg(test)]
    pub(crate) fn charge_timers(&self, tenant: &str, n: i64) -> Verdict {
        let call = self.begin_timers(tenant, n);
        call.err().unwrap_or(Verdict::Allow)
    }

    /// THE REJECTED DESIGN, kept only so `quota_overshoot.rs` can measure it.
    /// It consults the measurement alone and charges nothing — which is exactly
    /// what "the broker re-reads the measure every 30 s" amounts to when the
    /// measure is written every 300 s.
    #[cfg(test)]
    pub(crate) fn measure_only_admits(&self, tenant: &str, n: i64) -> bool {
        let snap = match self.snapshot.read() {
            Ok(g) => g.get(tenant).copied(),
            Err(p) => p.into_inner().get(tenant).copied(),
        };
        match snap {
            Some(s) => match s.limits.and_then(|l| l.max_timers) {
                Some(max) => s.measure.timer_rows + n <= max,
                None => true,
            },
            None => true,
        }
    }
}

/// One resource's blocking half: already blocked stays blocked (only a count
/// releases), and otherwise the test is "would THIS call take the tenant over?".
/// A call that adds nothing, or a resource with no cap, never blocks.
fn over(block: &mut Block, add: i64, held: i64, delta: i64, max: Option<i64>) -> bool {
    if add <= 0 {
        return false;
    }
    let Some(max) = max else { return false };
    if *block != Block::No {
        return true;
    }
    if held + delta + add > max {
        *block = if held >= max {
            Block::Counted
        } else {
            Block::Assumed
        };
        return true;
    }
    false
}

/// Is a count of this tenant's rows worth asking for, now that a call wants to
/// add `add`? Only for what is limited and added to. `anyway`: there is a reason
/// whatever the delta is. Else the delta decides: it took half of the room the
/// last count left, or leaves too little of it for this call. A delta of calls
/// that all still run is no reason, as a count takes none of them out.
fn count_helps(e: &Live, add: [i64; 3], anyway: bool) -> bool {
    (0..3).any(|i| match e.caps[i] {
        Some(max) if add[i] > 0 => {
            let room = max.saturating_sub(e.held[i]);
            let half = e.delta[i].saturating_mul(2) >= room;
            let too_much = e.delta[i].saturating_add(add[i]) > room;
            anyway || ((half || too_much) && e.settled(i) > 0)
        }
        _ => false,
    })
}

fn read_rate(k: &Knobs, snap: &Option<Snap>) -> (u32, u32) {
    match snap
        .and_then(|s| s.limits)
        .and_then(|l| l.max_reads_per_sec)
    {
        Some(r) if r > 0 => (r, r.max(1)),
        _ => (k.read_rate, k.read_burst),
    }
}

fn write_rate(k: &Knobs, snap: &Option<Snap>) -> (u32, u32) {
    match snap
        .and_then(|s| s.limits)
        .and_then(|l| l.max_writes_per_sec)
    {
        Some(r) if r > 0 => (r, r.max(1)),
        _ => (k.write_rate, k.write_burst),
    }
}

// ===========================================================================
// The loop that brings the limits and takes the counts runs on EVERY broker:
// `handlers/kv_control.rs`.
// ===========================================================================

/// Build the gate from the resolved configuration.
pub fn from_config(cfg: &crate::config::Config) -> Arc<Quotas> {
    Quotas::new(Knobs {
        cap: cfg.kv_max_tenants,
        require_grant: cfg.kv_require_grant,
        release_percent: cfg.kv_quota_release_percent,
        read_rate: cfg.kv_read_rate,
        read_burst: cfg.kv_read_burst,
        write_rate: cfg.kv_write_rate,
        write_burst: cfg.kv_write_burst,
        txn_write_rate: cfg.kv_txn_write_rate,
        txn_write_burst: cfg.kv_txn_write_burst,
        hot_ratio: cfg.kv_quota_hot_percent as f64 / 100.0,
        count_every: Duration::from_secs(cfg.kv_quota_count_s),
    })
}

// ===========================================================================
// Tests (PLAN_KV_TIMERS §15). Written before this module; see
// `src/tests_unit/README.md`.
// ===========================================================================

#[cfg(test)]
#[path = "tests_unit/quota_gate.rs"]
mod quota_gate_tests;

#[cfg(test)]
#[path = "tests_unit/quota_overshoot.rs"]
mod quota_overshoot_tests;
