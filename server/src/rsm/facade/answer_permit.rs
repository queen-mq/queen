//! The answers budget for the reads that are not pops (2.12): a fetch, the
//! message, dead-letter, trace and feed pages, KV lists and multi-gets,
//! streams `state/get`. A read reserves what it may return BEFORE it reads
//! (waiting up to [`RESERVE_WAIT`], then `429`), shrinks to what it read,
//! and its permit rides the answer's bytes until hyper wrote them
//! ([`super::ApiOut::permit`]).

use std::sync::Arc;
use std::time::Duration;

use crate::membudget::{ByteBudget, Permit};

/// The longest a read waits for room in the answers budget.
pub const RESERVE_WAIT: Duration = Duration::from_secs(2);

/// The budget of a call: its own (tests), else the node's.
pub fn budget_of(ctx: &super::ReqCtx) -> ByteBudget {
    match &ctx.answers {
        Some(b) => b.0.clone(),
        None => crate::membudget::answers().clone(),
    }
}

/// Room for an answer of up to `bytes`, before it is read. Nothing for a
/// small one ([`super::pop_stream::FREE_BYTES`]). Waits up to
/// [`RESERVE_WAIT`] (never past the call's deadline), then `429`.
pub async fn reserve(ctx: &super::ReqCtx, bytes: usize) -> Result<Option<Permit>, super::RsmError> {
    if bytes < super::pop_stream::FREE_BYTES {
        return Ok(None);
    }
    let wait = RESERVE_WAIT.min(ctx.deadline.remaining());
    budget_of(ctx)
        .acquire(bytes, wait)
        .await
        .map(Some)
        .map_err(|_| super::RsmError::Overloaded {
            retry_after_s: crate::memguard::retry_after_s(),
        })
}

/// How often a read that waits for spare room asks for it again.
const SPARE_EVERY: Duration = Duration::from_millis(20);

/// Room for a read that can wait: only what is free now, and only while a
/// quarter of the budget stays free for the others. The dashboard's reads take
/// theirs here. They hold much more than a pop does, and in the budget's queue
/// one of them at the head would hold up every pop behind it.
pub fn spare(budget: &ByteBudget, bytes: u64) -> Option<Permit> {
    let p = budget.try_acquire(usize::try_from(bytes).ok()?)?;
    // Looked at after the taking, so two reads at once cannot both pass.
    let s = budget.stats();
    // Fewer bytes than asked: memory is short, and the budget hands out less
    // than this now.
    (p.bytes() >= bytes && s.held_bytes <= s.room_bytes / 4 * 3).then_some(p)
}

/// [`spare`] room, asked for again until `wait` is over, then `429`. The
/// caller holds no room of this budget while it waits.
pub async fn spare_within(
    budget: &ByteBudget,
    bytes: u64,
    wait: Duration,
) -> Result<Permit, super::RsmError> {
    let until = std::time::Instant::now() + wait;
    loop {
        if let Some(p) = spare(budget, bytes) {
            return Ok(p);
        }
        let left = until.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            return Err(no_spare(budget));
        }
        tokio::time::sleep(SPARE_EVERY.min(left)).await;
    }
}

/// [`spare_within`] for a thread that may block.
pub fn spare_within_blocking(
    budget: &ByteBudget,
    bytes: u64,
    wait: Duration,
) -> Result<Permit, super::RsmError> {
    let until = std::time::Instant::now() + wait;
    loop {
        if let Some(p) = spare(budget, bytes) {
            return Ok(p);
        }
        let left = until.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            return Err(no_spare(budget));
        }
        std::thread::sleep(SPARE_EVERY.min(left));
    }
}

fn no_spare(budget: &ByteBudget) -> super::RsmError {
    budget.note_refused();
    super::RsmError::Overloaded {
        retry_after_s: crate::memguard::retry_after_s(),
    }
}

/// What a read on a blocking thread holds of the answers budget, grown in
/// steps as it reads (2.12): a read whose limit is far above what it finds
/// (a 16 MiB page of small rows, a fetch allowed 50 MiB that finds 2 KB)
/// holds about what it read, not its limit.
pub struct Growing {
    budget: ByteBudget,
    permit: Option<Permit>,
    until: std::time::Instant,
    waited: bool,
}

impl Growing {
    /// Waits for room end `wait` from now.
    pub fn new(budget: ByteBudget, wait: Duration) -> Growing {
        Growing {
            budget,
            permit: None,
            until: std::time::Instant::now() + wait,
            waited: false,
        }
    }

    /// Whether a [`Growing::cover`] found no free room and had to wait in the
    /// budget's queue (whatever came of the wait).
    pub fn waited(&self) -> bool {
        self.waited
    }

    /// Make the permit cover `bytes` (nothing under
    /// [`super::pop_stream::FREE_BYTES`]): free room first, by doubling
    /// steps, else a wait until the read's own wait ends. `false`: no room.
    /// Call it on a blocking thread only.
    pub fn cover(&mut self, bytes: usize) -> bool {
        if bytes < super::pop_stream::FREE_BYTES && self.permit.is_none() {
            return true;
        }
        let bytes = bytes.min(self.budget.cap_bytes() as usize);
        let held = self.permit.as_ref().map_or(0, |p| p.bytes() as usize);
        if bytes <= held {
            return true;
        }
        // Doubling steps, so a growing answer asks the budget a few times.
        let want = bytes
            .max(held.saturating_mul(2))
            .max(64 * 1024)
            .min(self.budget.cap_bytes() as usize);
        match &mut self.permit {
            Some(p) => {
                if p.try_grow(want - held) || p.try_grow(bytes - held) {
                    return true;
                }
            }
            None => {
                if let Some(p) = self
                    .budget
                    .try_acquire(want)
                    .or_else(|| self.budget.try_acquire(bytes))
                {
                    self.permit = Some(p);
                    return true;
                }
            }
        }
        let left = self
            .until
            .saturating_duration_since(std::time::Instant::now());
        self.waited = true;
        match self.budget.acquire_blocking(bytes - held, left) {
            Ok(p) => {
                match &mut self.permit {
                    Some(mine) => mine.absorb(p),
                    None => self.permit = Some(p),
                }
                true
            }
            Err(_) => false,
        }
    }

    pub fn into_permit(self) -> Option<Permit> {
        self.permit
    }
}

/// Fit `permit` to `len` bytes: give back what the read did not use, or take
/// what it used past the reservation if it is free (a read goes over its
/// ceiling by one record at most).
pub fn fit(permit: &mut Permit, len: usize) {
    if (len as u64) > permit.bytes() {
        let _ = permit.try_grow(len - permit.bytes() as usize);
    } else {
        permit.shrink_to(len);
    }
}

/// The permits of several answers as one, for the answer made of them.
pub fn of_all(answers: Vec<super::ApiOut>) -> Option<Permit> {
    let permits = answers.into_iter().filter_map(|a| a.permit);
    permits.filter_map(Arc::into_inner).reduce(|mut all, one| {
        all.absorb(one);
        all
    })
}

/// Put `permit` on `out`'s body, fitted to it.
pub fn attach(out: &mut super::ApiOut, permit: Option<Permit>) {
    if let Some(mut p) = permit {
        if out.body.len() < super::pop_stream::FREE_BYTES {
            return;
        }
        fit(&mut p, out.body.len());
        out.permit = Some(Arc::new(p));
    }
}

/// A body and the permit that pays for it, for hyper.
struct Held(String, Arc<Permit>);

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// `out`'s body as bytes for the HTTP answer, holding its permit (no copy).
pub fn body_bytes(body: String, permit: Option<Arc<Permit>>) -> bytes::Bytes {
    match permit {
        Some(p) => bytes::Bytes::from_owner(Held(body, p)),
        None => bytes::Bytes::from(body),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: u64 = 1 << 10;

    /// A dashboard read that waits for room is not in the budget's queue: a pop
    /// behind it that needs less gets what is free.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_waiting_dashboard_read_does_not_hold_up_a_pop() {
        let budget = ByteBudget::new("t", KIB * KIB);
        let other = budget.try_acquire(600 << 10).expect("room");
        let read = tokio::spawn({
            let budget = budget.clone();
            async move { spare_within(&budget, 400 * KIB, Duration::from_secs(20)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !read.is_finished(),
            "with it the others would have too little"
        );
        let pop = budget.acquire(200 << 10, Duration::from_millis(100)).await;
        drop(pop.expect("a pop takes the free room at once"));
        drop(other);
        let got = read.await.expect("no panic").expect("its room is free now");
        assert_eq!(got.bytes(), 400 * KIB);
        assert_eq!(budget.stats().refused_total, 0);
    }

    #[test]
    fn spare_room_leaves_a_quarter_for_the_others() {
        let budget = ByteBudget::new("t", KIB * KIB);
        let first = spare(&budget, 500 * KIB).expect("half is free");
        assert!(spare(&budget, 269 * KIB).is_none());
        assert_eq!(budget.stats().held_bytes, 500 * KIB, "it took nothing");
        let second = spare(&budget, 268 * KIB).expect("up to three quarters");
        assert!(spare(&budget, 1).is_none());
        let pop = budget.try_acquire(256 << 10);
        assert!(pop.is_some_and(|p| p.bytes() == 256 * KIB), "a pop's");
        drop((first, second));

        // While memory is short the budget hands out less, and so does this.
        budget.set_room(512 * KIB);
        assert!(
            spare(&budget, 600 * KIB).is_none(),
            "no part of what it needs"
        );
        assert!(spare(&budget, 385 * KIB).is_none());
        assert!(spare(&budget, 384 * KIB).is_some());
    }

    /// The memory guard changes what the budget hands out at any moment, also
    /// between the taking and the look at it: a read never gets less than it
    /// asked for, and pays for, without knowing.
    #[test]
    fn spare_room_is_never_less_than_asked_for() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let budget = ByteBudget::new("t", KIB * KIB);
        let done = AtomicBool::new(false);
        let least = std::thread::scope(|s| {
            s.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    budget.set_room(512 * KIB);
                    budget.set_room(KIB * KIB);
                }
            });
            let until = std::time::Instant::now() + Duration::from_millis(500);
            let mut least = u64::MAX;
            while std::time::Instant::now() < until {
                let got = spare(&budget, 600 * KIB).map_or(u64::MAX, |p| p.bytes());
                least = least.min(got);
            }
            done.store(true, Ordering::Relaxed);
            least
        });
        assert!(least >= 600 * KIB, "{least}");
    }

    #[test]
    fn a_read_that_gets_no_spare_room_is_told_to_come_back() {
        let budget = ByteBudget::new("t", KIB * KIB);
        let other = budget.try_acquire(900 << 10).expect("room");
        let wait = Duration::from_millis(50);
        let began = std::time::Instant::now();
        let got = spare_within_blocking(&budget, 100 * KIB, wait);
        assert!(matches!(
            got,
            Err(super::super::RsmError::Overloaded { .. })
        ));
        assert!(began.elapsed() >= wait);
        assert_eq!(budget.stats().refused_total, 1);
        drop(other);
        assert!(spare_within_blocking(&budget, 100 * KIB, Duration::ZERO).is_ok());
    }
}
