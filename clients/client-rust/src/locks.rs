//! Locks: a lock and a semaphore, as leases with a fencing token.
//!
//! ```no_run
//! use std::time::Duration;
//! use queen_mq::Queen;
//!
//! # async fn example() -> queen_mq::Result<()> {
//! let queen = Queen::connect_to("http://localhost:6632")?;
//!
//! let lock = queen.lock("daily-report", Duration::from_secs(30));
//! if !lock.acquire().await? {
//!     return Ok(()); // somebody else has it
//! }
//! // Commits only while the lock is still ours, in the same log entry.
//! let resp = queen
//!     .transaction()
//!     .guard(&lock)
//!     .push("reports", serde_json::json!({ "day": "2026-10-08" }))?
//!     .commit()
//!     .await?;
//! if resp.lost_precondition().is_some() {
//!     // The lock is somebody else's now; nothing was pushed.
//! }
//! lock.release().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # What it is
//!
//! A permit is one KV row in the namespace `queen-locks`, written with a
//! lifetime: `acquire` is a `putIfAbsent`, `renew` a `put` with `expect`,
//! `release` a `delete` with `expect`. The broker's `POST /api/v1/locks` does
//! that turning, so every client shares one implementation. A lock is the
//! semaphore of one permit; [`crate::Queen::semaphore`] is the same thing
//! with more.
//!
//! # What it is not: a mutex
//!
//! A permit **expires**, and nobody tells its holder. A process that is
//! paused, partitioned or slow keeps running past its lifetime while somebody
//! else acquires. The lock alone therefore never makes two holders
//! impossible. What makes their *work* exclusive is the token:
//!
//! * inside Queen, [`crate::TransactionBuilder::guard`]: the acks, pushes, KV
//!   writes and timers of a step commit only if the permit is still this
//!   holder's. A holder that was replaced commits nothing;
//! * outside Queen, [`Lock::token`]: a number that only rises on a lock. A
//!   resource that remembers the highest token it accepted and refuses a
//!   lower one refuses the holder that was replaced. Accept an equal one: a
//!   holder writes many times with one token.
//!
//! # The token changes at every renew
//!
//! A renew rewrites the row, so the broker answers a new token and the one
//! before stops working. A [`Lock`] keeps the current one: read
//! [`Lock::token`] and [`Lock::guard`] when you use them, do not hold a copy
//! across an `.await`.
//!
//! # The owner
//!
//! The holder's identity, minted per handle. With it a call is safe to send
//! again when its answer was lost: the broker answers the permit the first
//! attempt took. Two handles with one owner are one holder; pass your own
//! only if that is what you mean.

use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use queen_protocol::kv::KvOperation;
use queen_protocol::locks::{LockOpKind, LockOperation, LockResponse, LockResult};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::error::{Error, Result};
use crate::http::Opts;
use crate::inner::Inner;
use crate::namespace_router::RouteHint;

/// The default KV namespace lock permits live in (`"queen-locks"`). A lock
/// scoped to a Queen namespace `ns` lives in `queen-locks.<ns>`
/// ([`lock_kv_namespace`]).
pub const LOCK_NAMESPACE: &str = queen_protocol::locks::LOCK_NAMESPACE;

/// The KV namespace holding permits for Queen namespace `namespace`:
/// `"queen-locks"` when empty, else `"queen-locks.<namespace>"`.
pub fn lock_kv_namespace(namespace: &str) -> String {
    if namespace.is_empty() {
        LOCK_NAMESPACE.to_string()
    } else {
        format!("{LOCK_NAMESPACE}.{namespace}")
    }
}

fn is_none_or_empty(v: &Option<String>) -> bool {
    v.as_deref().is_none_or(str::is_empty)
}

/// One operation of a `POST /api/v1/locks` call, with optional Queen
/// `namespace` scoping (`queen-locks.<namespace>`).
///
/// [`LockOperation`] converts into `LockOp` via [`From`], so existing callers
/// passing [`LockOperation`] to [`Locks::batch`] or [`Locks::send`] keep
/// working unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockOp {
    pub op: LockOpKind,
    pub name: String,
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub namespace: Option<String>,
    #[serde(
        rename = "ttlSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub ttl_seconds: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<u64>,
}

impl LockOp {
    fn bare(op: LockOpKind, name: impl Into<String>) -> Self {
        Self {
            op,
            name: name.into(),
            namespace: None,
            ttl_seconds: None,
            owner: None,
            limit: None,
            slot: None,
            token: None,
        }
    }

    /// Take a permit for `ttl_seconds`. A lock, unless [`Self::limit`] makes
    /// it a semaphore.
    pub fn acquire(name: impl Into<String>, ttl_seconds: i64) -> Self {
        Self {
            ttl_seconds: Some(ttl_seconds),
            ..Self::bare(LockOpKind::Acquire, name)
        }
    }

    /// Extend the permit `token` names for `ttl_seconds` more.
    pub fn renew(name: impl Into<String>, token: u64, ttl_seconds: i64) -> Self {
        Self {
            token: Some(token),
            ttl_seconds: Some(ttl_seconds),
            ..Self::bare(LockOpKind::Renew, name)
        }
    }

    /// Give the permit `token` names back.
    pub fn release(name: impl Into<String>, token: u64) -> Self {
        Self {
            token: Some(token),
            ..Self::bare(LockOpKind::Release, name)
        }
    }

    /// Who holds it.
    pub fn get(name: impl Into<String>) -> Self {
        Self::bare(LockOpKind::Get, name)
    }

    /// Scope this lock operation to Queen namespace `namespace`, storing its
    /// permit in `queen-locks.<namespace>` so it commits in the same
    /// sub-cluster as that namespace's queues and KV and moves with it. Empty
    /// selects the default `queen-locks` namespace.
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        let ns = namespace.into();
        self.namespace = (!ns.is_empty()).then_some(ns);
        self
    }

    pub fn owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = Some(owner.into());
        self
    }

    pub fn with_owner(self, owner: impl Into<String>) -> Self {
        self.owner(owner)
    }

    /// Make an acquire a semaphore's, of `limit` permits.
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn with_limit(self, limit: u32) -> Self {
        self.limit(limit)
    }

    pub fn slot(mut self, slot: u32) -> Self {
        self.slot = Some(slot);
        self
    }

    pub fn with_slot(self, slot: u32) -> Self {
        self.slot(slot)
    }
}

impl From<LockOperation> for LockOp {
    fn from(op: LockOperation) -> Self {
        Self {
            op: op.op,
            name: op.name,
            namespace: None,
            ttl_seconds: op.ttl_seconds,
            owner: op.owner,
            limit: op.limit,
            slot: op.slot,
            token: op.token,
        }
    }
}

/// Whether a lock batch contains an operation that is unsafe to blindly resend
/// on a dropped connection or 5xx: `release`, `renew`, and ownerless `acquire`.
fn lock_ops_non_idempotent(ops: &[LockOp]) -> bool {
    ops.iter().any(|op| {
        matches!(op.op, LockOpKind::Release | LockOpKind::Renew)
            || (op.op == LockOpKind::Acquire && op.owner.as_deref().is_none_or(str::is_empty))
    })
}

/// The four lock operations as the broker speaks them, with no state kept:
/// the caller carries the token. [`crate::Queen::lock`] is what most code
/// wants; this is for [`Locks::get`] and for a caller with its own loop.
///
/// As on the KV routes, an `Err` means the call did not happen. A lock held
/// by somebody else is `Ok` with `acquired() == false`.
#[derive(Clone)]
pub struct Locks {
    inner: Arc<Inner>,
}

impl Locks {
    pub(crate) fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }

    /// Several operations in one call, each on a different lock: one result
    /// per operation, in order. They are independent; nothing here is
    /// all-or-nothing.
    pub async fn batch<I, O>(&self, ops: I) -> Result<Vec<LockResult>>
    where
        I: IntoIterator<Item = O>,
        O: Into<LockOp>,
    {
        let ops: Vec<LockOp> = ops.into_iter().map(Into::into).collect();
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let expected = ops.len();
        let mut req_opts = Opts::route(RouteHint::kv_namespace(lock_kv_namespace(
            ops[0].namespace.as_deref().unwrap_or(""),
        )));
        if lock_ops_non_idempotent(&ops) {
            req_opts = req_opts.no_failover_retry();
        }
        #[derive(Serialize)]
        struct Body<'a> {
            operations: &'a [LockOp],
        }
        let resp: Option<LockResponse> = self
            .inner
            .http
            .post_json("/api/v1/locks", &Body { operations: &ops }, &req_opts)
            .await?;
        let resp = resp.ok_or_else(|| Error::Decode("locks returned an empty body".into()))?;
        if resp.results.len() != expected {
            return Err(Error::Decode(format!(
                "locks returned {} results for {expected} operations",
                resp.results.len()
            )));
        }
        Ok(resp.results)
    }

    /// One operation, built with [`LockOp`] or [`LockOperation`].
    pub async fn send(&self, op: impl Into<LockOp>) -> Result<LockResult> {
        Ok(self.batch([op.into()]).await?.remove(0))
    }

    /// Who holds it in the default `queen-locks` namespace: `held()`, and the
    /// holders by slot.
    pub async fn get(&self, name: &str) -> Result<LockResult> {
        self.send(LockOp::get(name)).await
    }

    /// Who holds it in Queen namespace `namespace` (`queen-locks.<namespace>`,
    /// or `queen-locks` when `namespace` is empty).
    pub async fn get_in(&self, namespace: &str, name: &str) -> Result<LockResult> {
        self.send(LockOp::get(name).with_namespace(namespace)).await
    }
}

/// How a [`Lock`] behaves. Built from a lifetime, which is mandatory: there
/// is no default and no "forever", because a lock that never expires is one
/// nobody can take back from a holder that died.
#[derive(Debug, Clone)]
pub struct LockOptions {
    ttl: Duration,
    namespace: Option<String>,
    owner: Option<String>,
    limit: u32,
    auto_renew: bool,
    renew_every: Option<Duration>,
    retry_min: Duration,
    retry_max: Duration,
}

impl LockOptions {
    /// A lock that lives `ttl` between renewals. Rounded UP to whole seconds,
    /// the broker's unit.
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            namespace: None,
            owner: None,
            limit: 1,
            auto_renew: true,
            renew_every: None,
            retry_min: Duration::from_millis(100),
            retry_max: Duration::from_secs(1),
        }
    }

    /// Scope this lock to Queen namespace `namespace`, storing its permits in
    /// `queen-locks.<namespace>` so they live in the same sub-cluster as that
    /// namespace's queues and KV and move with it. Empty selects the default
    /// `queen-locks` namespace.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        let ns = namespace.into();
        self.namespace = (!ns.is_empty()).then_some(ns);
        self
    }

    /// The holder's identity, instead of the one minted per handle. Two
    /// handles with one owner are one holder.
    pub fn owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = Some(owner.into());
        self
    }

    /// Make it a semaphore of `limit` permits. Every holder of one name uses
    /// the same limit; it is the caller's and is stored nowhere.
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = limit;
        self
    }

    /// Do not renew in the background: the caller calls [`Lock::renew`].
    pub fn manual_renew(mut self) -> Self {
        self.auto_renew = false;
        self
    }

    /// Renew this often instead of every third of the lifetime.
    pub fn renew_every(mut self, every: Duration) -> Self {
        self.renew_every = Some(every);
        self
    }

    /// How a waiting acquire comes back: first after `min`, then half as long
    /// again each time up to `max`, with jitter.
    pub fn retry(mut self, min: Duration, max: Duration) -> Self {
        self.retry_min = min;
        self.retry_max = max;
        self
    }

    fn ttl_seconds(&self) -> Result<i64> {
        let secs = self.ttl.as_secs() + u64::from(self.ttl.subsec_nanos() > 0);
        if secs == 0 {
            return Err(Error::Invalid(
                "a lock needs a lifetime above zero; a holder that needs longer renews".into(),
            ));
        }
        i64::try_from(secs).map_err(|_| Error::Invalid("that lifetime is too long".into()))
    }
}

fn mint_owner() -> String {
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "host".into());
    let host: String = host.chars().take(128).collect();
    format!(
        "{host}:{}:{:012x}",
        std::process::id(),
        rand::random::<u64>() & 0xffff_ffff_ffff
    )
}

/// The permit a handle holds.
#[derive(Clone)]
struct Held {
    token: u64,
    slot: u32,
    /// The broker's own guard for this lease period, kept as answered: where
    /// a permit's row lives is the broker's rule, written once, there.
    guard: KvOperation,
    valid_until: Instant,
}

struct State {
    held: Option<Held>,
    /// Bumped at every acquire and release, so a background task or a renew
    /// in flight knows when its permit is no longer the handle's.
    epoch: u64,
}

struct Shared {
    locks: Locks,
    name: String,
    owner: String,
    options: LockOptions,
    state: Mutex<State>,
    /// One renew at a time, and what a guard waits on to read a settled token.
    renewing: tokio::sync::Mutex<()>,
    lost: watch::Sender<bool>,
}

/// One holder's hold on one lock, or on one permit of a semaphore.
///
/// It keeps the token current, renews in the background (every third of the
/// lifetime, unless [`LockOptions::manual_renew`]) and says when the permit is
/// gone ([`Lock::lost`]). "Gone" is the broker saying so, or the lifetime
/// passing on THIS machine's clock with no renew having succeeded: a client
/// that cannot reach the broker has to assume the worst.
///
/// Cheap to clone; every clone is the same holder. Dropping the last one
/// without [`Lock::release`] stops the renewal, and the permit then expires
/// by itself.
#[derive(Clone)]
pub struct Lock {
    shared: Arc<Shared>,
}

impl Lock {
    pub(crate) fn new(inner: Arc<Inner>, name: impl Into<String>, options: LockOptions) -> Self {
        let owner = options.owner.clone().unwrap_or_else(mint_owner);
        let (lost, _) = watch::channel(false);
        Self {
            shared: Arc::new(Shared {
                locks: Locks::new(inner),
                name: name.into(),
                owner,
                options,
                state: Mutex::new(State {
                    held: None,
                    epoch: 0,
                }),
                renewing: tokio::sync::Mutex::new(()),
                lost,
            }),
        }
    }

    pub fn name(&self) -> &str {
        &self.shared.name
    }

    pub fn owner(&self) -> &str {
        &self.shared.owner
    }

    /// The Queen namespace this lock is scoped to, or `None` when using the
    /// default `queen-locks` namespace.
    pub fn namespace(&self) -> Option<&str> {
        self.shared.options.namespace.as_deref()
    }

    fn held_now(&self) -> Option<Held> {
        let st = self.shared.state.lock().expect("lock state");
        st.held.clone().filter(|h| Instant::now() < h.valid_until)
    }

    /// Whether this handle holds a permit, as far as it can know: the broker
    /// granted or renewed it, and its lifetime has not run out on this
    /// machine's clock. A belief with a deadline, not a proof — the proof is
    /// the guard on the transaction.
    pub fn held(&self) -> bool {
        self.held_now().is_some()
    }

    /// The fencing token of the current lease period.
    pub fn token(&self) -> Option<u64> {
        self.held_now().map(|h| h.token)
    }

    /// The semaphore slot this handle holds (0 for a lock).
    pub fn slot(&self) -> Option<u32> {
        self.held_now().map(|h| h.slot)
    }

    /// The KV operation that holds while the permit is this handle's: a
    /// `check` of the permit's row at the current token, `required`.
    /// [`crate::TransactionBuilder::guard`] adds it and follows a renew; take
    /// this one at the moment you send it, for a KV batch of your own.
    pub fn guard(&self) -> Option<KvOperation> {
        self.held_now().map(|h| h.guard)
    }

    /// Take the permit, once. `Ok(false)` when it is held by somebody else.
    pub async fn acquire(&self) -> Result<bool> {
        self.acquire_within(Duration::ZERO).await
    }

    /// Take the permit, coming back until it is free or `wait` is over.
    pub async fn acquire_within(&self, wait: Duration) -> Result<bool> {
        if self.held() {
            return Ok(true);
        }
        let ttl = self.shared.options.ttl_seconds()?;
        let deadline = Instant::now() + wait;
        let mut pause = self.shared.options.retry_min;
        loop {
            let sent = Instant::now();
            let mut op = LockOp::acquire(&self.shared.name, ttl).owner(&self.shared.owner);
            if let Some(ns) = self.namespace() {
                op = op.with_namespace(ns);
            }
            if self.shared.options.limit > 1 {
                op = op.limit(self.shared.options.limit);
            }
            let r = self.shared.locks.send(op).await?;
            if r.acquired() {
                self.take(&r, sent, ttl)?;
                return Ok(true);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(false);
            }
            // A random quarter off, so a crowd of waiters spreads.
            let jittered = pause.mul_f64(0.75 + rand::random::<f64>() * 0.25);
            tokio::time::sleep(jittered.min(left)).await;
            pause = pause.mul_f64(1.5).min(self.shared.options.retry_max);
        }
    }

    /// Extend the lease now. `Ok(true)` with a new token in place, or
    /// `Ok(false)`: the permit is gone and the handle says so. An `Err` means
    /// the broker could not be asked — the permit is then neither renewed nor
    /// known lost, and its deadline stands.
    pub async fn renew(&self) -> Result<bool> {
        let _one = self.shared.renewing.lock().await;
        let (held, epoch) = {
            let st = self.shared.state.lock().expect("lock state");
            match &st.held {
                Some(h) => (h.clone(), st.epoch),
                None => return Ok(false),
            }
        };
        let ttl = self.shared.options.ttl_seconds()?;
        let sent = Instant::now();
        let mut op = LockOp::renew(&self.shared.name, held.token, ttl)
            .slot(held.slot)
            .owner(&self.shared.owner);
        if let Some(ns) = self.namespace() {
            op = op.with_namespace(ns);
        }
        let r = self.shared.locks.send(op).await?;
        let mut st = self.shared.state.lock().expect("lock state");
        // Released, or lost, while the renew was in flight: its answer is
        // about a permit this handle no longer has.
        if st.epoch != epoch {
            return Ok(false);
        }
        if !r.renewed() {
            st.held = None;
            st.epoch += 1;
            drop(st);
            self.shared.lost.send_replace(true);
            return Ok(false);
        }
        st.held = Some(held_of(&r, sent, ttl)?);
        Ok(true)
    }

    /// Give the permit back. `Ok(true)` when the broker removed it;
    /// `Ok(false)` when it was not this handle's any more, or never held.
    /// Either way the handle holds nothing afterwards and can acquire again.
    pub async fn release(&self) -> Result<bool> {
        // A renew in flight owns the token until it answers.
        let _one = self.shared.renewing.lock().await;
        let held = {
            let mut st = self.shared.state.lock().expect("lock state");
            st.epoch += 1;
            st.held.take()
        };
        let Some(held) = held else {
            return Ok(false);
        };
        let mut op = LockOp::release(&self.shared.name, held.token).slot(held.slot);
        if let Some(ns) = self.namespace() {
            op = op.with_namespace(ns);
        }
        let r = self.shared.locks.send(op).await?;
        Ok(r.released())
    }

    /// Resolves when the permit is lost: the broker refused a renew or a
    /// guard, or the lifetime ran out here with no renew having succeeded. A
    /// release is not a loss and does not resolve it. Race it against the
    /// work, with `tokio::select!`.
    pub async fn lost(&self) {
        let mut rx = self.shared.lost.subscribe();
        // An error is the sender gone, which a live handle rules out.
        let _ = rx.wait_for(|lost| *lost).await;
    }

    /// Whether the permit was lost since the last acquire.
    pub fn is_lost(&self) -> bool {
        *self.shared.lost.borrow()
    }

    // ---- used by TransactionBuilder::guard ----------------------------------

    /// Waits out a renew in flight: the token is then the current one.
    pub(crate) async fn settled(&self) {
        let _ = self.shared.renewing.lock().await;
    }

    /// The broker said the permit is not this handle's.
    pub(crate) fn mark_lost(&self) {
        let mut st = self.shared.state.lock().expect("lock state");
        if st.held.take().is_some() {
            st.epoch += 1;
            drop(st);
            self.shared.lost.send_replace(true);
        }
    }

    // ---- state ----------------------------------------------------------------

    fn take(&self, r: &LockResult, sent: Instant, ttl: i64) -> Result<()> {
        let held = held_of(r, sent, ttl)?;
        let epoch = {
            let mut st = self.shared.state.lock().expect("lock state");
            st.held = Some(held);
            st.epoch += 1;
            st.epoch
        };
        self.shared.lost.send_replace(false);
        tokio::spawn(keep(Arc::downgrade(&self.shared), epoch));
        Ok(())
    }
}

fn held_of(r: &LockResult, sent: Instant, ttl: i64) -> Result<Held> {
    match (r.token, r.slot, r.guard.clone()) {
        (Some(token), Some(slot), Some(guard)) => Ok(Held {
            token,
            slot,
            guard,
            // Counted from when the request was SENT, so it is never later
            // than the broker's own deadline.
            valid_until: sent + Duration::from_secs(ttl as u64),
        }),
        _ => Err(Error::Decode(
            "a granted permit must carry its token, slot and guard".into(),
        )),
    }
}

/// The background of one hold: renew when due, and call the permit lost when
/// its lifetime runs out here. Holds the handle weakly, so a dropped lock
/// stops being renewed.
async fn keep(shared: Weak<Shared>, epoch: u64) {
    loop {
        let (wait, auto) = {
            let Some(s) = shared.upgrade() else { return };
            let st = s.state.lock().expect("lock state");
            let Some(h) = st.held.as_ref().filter(|_| st.epoch == epoch) else {
                return;
            };
            let left = h.valid_until.saturating_duration_since(Instant::now());
            let every = s
                .options
                .renew_every
                .unwrap_or_else(|| s.options.ttl.max(Duration::from_secs(1)) / 3);
            let auto = s.options.auto_renew;
            (if auto { every.min(left) } else { left }, auto)
        };
        tokio::time::sleep(wait).await;
        let Some(s) = shared.upgrade() else { return };
        let lock = Lock { shared: s };
        let expired = {
            let st = lock.shared.state.lock().expect("lock state");
            match st.held.as_ref().filter(|_| st.epoch == epoch) {
                None => return,
                Some(h) => Instant::now() >= h.valid_until,
            }
        };
        if expired {
            let lost = {
                let mut st = lock.shared.state.lock().expect("lock state");
                let mine = st.epoch == epoch && st.held.is_some();
                if mine {
                    st.held = None;
                    st.epoch += 1;
                }
                mine
            };
            if lost {
                tracing::warn!(lock = %lock.shared.name, "lock lost: its lifetime ran out with no renew");
                lock.shared.lost.send_replace(true);
            }
            return;
        }
        if auto {
            match lock.renew().await {
                Ok(true) => {}
                Ok(false) => return,
                // Could not ask. Not a loss yet: come back sooner, until the
                // deadline above calls it.
                Err(e) => {
                    tracing::warn!(lock = %lock.shared.name, error = %e, "lock renew failed; retrying");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lifetime_is_rounded_up_and_never_zero() {
        let ttl = |d: Duration| LockOptions::new(d).ttl_seconds();
        assert_eq!(ttl(Duration::from_secs(30)).unwrap(), 30);
        assert_eq!(ttl(Duration::from_millis(1500)).unwrap(), 2);
        assert_eq!(ttl(Duration::from_millis(1)).unwrap(), 1);
        assert!(ttl(Duration::ZERO).is_err());
    }

    #[test]
    fn every_handle_mints_its_own_owner() {
        let (a, b) = (mint_owner(), mint_owner());
        assert_ne!(a, b);
        assert!(a.len() <= 256 && a.split(':').count() >= 3, "{a}");
    }

    #[test]
    fn lock_kv_namespace_and_op_serialization_follow_scoping_rules() {
        assert_eq!(LOCK_NAMESPACE, "queen-locks");
        assert_eq!(lock_kv_namespace(""), "queen-locks");
        assert_eq!(lock_kv_namespace("billing"), "queen-locks.billing");

        // No namespace / empty namespace -> key omitted on the wire.
        let bare = serde_json::to_value(LockOp::get("job")).unwrap();
        assert_eq!(bare, serde_json::json!({"op": "get", "name": "job"}));
        let empty = serde_json::to_value(LockOp::get("job").with_namespace("")).unwrap();
        assert_eq!(empty, serde_json::json!({"op": "get", "name": "job"}));

        // Non-empty namespace -> serialized as "namespace".
        let scoped = serde_json::to_value(
            LockOp::acquire("job", 30)
                .with_namespace("billing")
                .owner("w1")
                .limit(2),
        )
        .unwrap();
        assert_eq!(
            scoped,
            serde_json::json!({
                "op": "acquire",
                "name": "job",
                "namespace": "billing",
                "ttlSeconds": 30,
                "owner": "w1",
                "limit": 2
            })
        );

        // From<LockOperation> keeps every field and omits namespace.
        let converted: LockOp = LockOperation::renew("job", 7, 60)
            .slot(1)
            .owner("w1")
            .into();
        assert_eq!(converted.namespace, None);
        assert_eq!(converted.token, Some(7));
        assert_eq!(converted.slot, Some(1));
        assert_eq!(converted.ttl_seconds, Some(60));
        assert_eq!(converted.owner.as_deref(), Some("w1"));
    }

    #[tokio::test]
    async fn namespaced_lock_handle_and_get_in_send_namespace_on_wire() {
        use crate::namespace_router::mock_http::{MockAction, MockServer};
        use crate::Queen;
        use serde_json::{json, Value};

        let srv = MockServer::start(|hit| {
            if hit.route() == "/api/v1/transaction" {
                return MockAction::ok(r#"{"transactionId":"tx","success":true,"results":[]}"#);
            }
            let ops = hit.json()["operations"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let results: Vec<Value> = ops
                .iter()
                .enumerate()
                .map(|(i, op)| {
                    let kind = op["op"].as_str().unwrap_or("get");
                    let name = op["name"].as_str().unwrap_or("job");
                    let kv_ns = lock_kv_namespace(op["namespace"].as_str().unwrap_or(""));
                    match kind {
                        "acquire" => json!({
                            "index": i, "op": "acquire", "name": name, "acquired": true,
                            "slot": 0, "token": 41, "owner": op["owner"],
                            "guard": {"op":"check","ns":kv_ns,"key":format!("{name}#0"),"expect":41,"required":true}
                        }),
                        "renew" => json!({
                            "index": i, "op": "renew", "name": name, "renewed": true,
                            "slot": 0, "token": 42,
                            "guard": {"op":"check","ns":kv_ns,"key":format!("{name}#0"),"expect":42,"required":true}
                        }),
                        "release" => json!({"index": i, "op": "release", "name": name, "released": true, "slot": 0}),
                        _ => json!({"index": i, "op": "get", "name": name, "held": false, "holders": []}),
                    }
                })
                .collect();
            MockAction::ok(json!({"results": results}).to_string())
        })
        .await;

        let q = Queen::connect_to(srv.url()).unwrap();
        let default_lock = q.lock("job", Duration::from_secs(30));
        assert_eq!(default_lock.namespace(), None);

        let lock = q.lock_with(
            "invoice-run",
            LockOptions::new(Duration::from_secs(30))
                .namespace("billing")
                .manual_renew(),
        );
        assert_eq!(lock.namespace(), Some("billing"));
        assert!(lock.acquire().await.unwrap());
        assert_eq!(lock.guard().unwrap().ns, "queen-locks.billing");

        // Transaction guard carries the broker-returned queen-locks.billing check verbatim.
        q.transaction().guard(&lock).commit().await.unwrap();

        assert!(lock.renew().await.unwrap());
        assert_eq!(lock.token(), Some(42));
        assert!(lock.release().await.unwrap());

        q.locks().get_in("billing", "invoice-run").await.unwrap();
        q.locks().get("daily-report").await.unwrap();
        q.locks().get_in("", "daily-report").await.unwrap();

        let hits = srv.hits();
        assert_eq!(hits[0].json()["operations"][0]["namespace"], "billing");
        assert_eq!(hits[1].route(), "/api/v1/transaction");
        assert_eq!(hits[1].json()["kv"][0]["ns"], "queen-locks.billing");
        assert_eq!(hits[2].json()["operations"][0]["op"], "renew");
        assert_eq!(hits[2].json()["operations"][0]["namespace"], "billing");
        assert_eq!(hits[3].json()["operations"][0]["op"], "release");
        assert_eq!(hits[3].json()["operations"][0]["namespace"], "billing");
        assert_eq!(hits[4].json()["operations"][0]["op"], "get");
        assert_eq!(hits[4].json()["operations"][0]["namespace"], "billing");
        assert!(hits[5].json()["operations"][0].get("namespace").is_none());
        assert!(hits[6].json()["operations"][0].get("namespace").is_none());
    }
}
