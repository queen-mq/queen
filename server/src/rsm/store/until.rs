//! A read that ends at a moment.
//!
//! A walk runs on a blocking thread, which nobody can stop from outside: until
//! 2026-12-28 a list whose caller had left went on to its end, over every
//! partition of the tenant, for nobody. [`Until`] is a read handle that looks at
//! the clock as it reads, so the walk itself ends.

use std::cell::Cell;
use std::time::Instant;

use super::{Keyspace, Reads, Result, StoreError};

/// How many rows and reads there are between two looks at the clock.
const STEP: u32 = 64;

/// The moment a walk ends at (`None`: at its own end), and whether it passed.
pub struct StopAt {
    at: Option<Instant>,
    steps: Cell<u32>,
    passed: Cell<bool>,
}

impl StopAt {
    pub fn new(at: Option<Instant>) -> StopAt {
        StopAt {
            at,
            steps: Cell::new(0),
            passed: Cell::new(false),
        }
    }

    /// One more row, or one more read: whether the walk is over. It looks at the
    /// clock the first time and then once in [`STEP`]; once passed, it stays so.
    // Node-local: when a list that a request asked for ends. Apply reads through
    // the write handle, which has no such end (I2).
    #[allow(clippy::disallowed_methods)]
    pub fn passed(&self) -> bool {
        let Some(at) = self.at else {
            return false;
        };
        let n = self.steps.get();
        self.steps.set(n.wrapping_add(1));
        if n % STEP == 0 && Instant::now() >= at {
            self.passed.set(true);
        }
        self.passed.get()
    }

    /// [`StopAt::passed`], as the error the walk ends with.
    pub fn check(&self) -> Result<()> {
        match self.passed() {
            true => Err(StoreError::OutOfTime),
            false => Ok(()),
        }
    }
}

/// A read handle whose reads all fail with [`StoreError::OutOfTime`] once its
/// moment has passed, in the middle of a scan too ([`super::Store::read_until`]).
pub struct Until<'a, R: Reads + ?Sized> {
    r: &'a R,
    stop: StopAt,
}

impl<'a, R: Reads + ?Sized> Until<'a, R> {
    pub(super) fn new(r: &'a R, at: Option<Instant>) -> Until<'a, R> {
        Until {
            r,
            stop: StopAt::new(at),
        }
    }

    /// For a walk beside this one, of something that is not in the store.
    pub fn stop(&self) -> &StopAt {
        &self.stop
    }

    /// `out`, unless the moment passed on the way: a caller that skips a row it
    /// cannot read would otherwise answer with what it had by then.
    pub(super) fn end<T>(&self, out: T) -> Result<T> {
        match self.stop.passed.get() {
            true => Err(StoreError::OutOfTime),
            false => Ok(out),
        }
    }
}

impl<R: Reads + ?Sized> Reads for Until<'_, R> {
    fn get_raw(&self, ks: Keyspace, key: &[u8]) -> Result<Option<&[u8]>> {
        self.stop.check()?;
        self.r.get_raw(ks, key)
    }

    fn get_with(&self, ks: Keyspace, key: &[u8], f: &mut dyn FnMut(&[u8])) -> Result<bool> {
        self.stop.check()?;
        self.r.get_with(ks, key, f)
    }

    fn max_key_len(&self) -> usize {
        self.r.max_key_len()
    }

    fn pid_floor(&self) -> u64 {
        self.r.pid_floor()
    }

    fn ram_value_bytes(&self, ks: Keyspace) -> Option<u64> {
        self.r.ram_value_bytes(ks)
    }

    fn scan_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        self.stop.check()?;
        let n = self.r.scan_raw(ks, from, prefix, limit, &mut |k, v| {
            !self.stop.passed() && cb(k, v)
        })?;
        self.end(n)
    }

    fn scan_rev_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> Result<usize> {
        self.stop.check()?;
        let n = self.r.scan_rev_raw(ks, from, prefix, limit, &mut |k, v| {
            !self.stop.passed() && cb(k, v)
        })?;
        self.end(n)
    }

    fn count(&self, ks: Keyspace) -> Result<u64> {
        self.stop.check()?;
        self.r.count(ks)
    }
}
