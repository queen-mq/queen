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
