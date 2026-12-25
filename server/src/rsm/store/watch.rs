//! Writes followed for someone who asked (PLAN_GROUPS_AND_MOVES.md, part 4b:
//! a move copies a namespace's rows while clients keep writing, then copies
//! again only the rows that changed).
//!
//! Every write of the store's write handles asks [`WriteWatches::on`]: one
//! atomic load while nothing is followed. While a watch is registered, each
//! write is shown to it before it lands (a delete included), so the watch can
//! read the row as it was; a read-modify-write is shown after. Nobody reads
//! what a watch collected between a write shown and the same write landed
//! ([`Noted`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};

use super::{Keyspace, Reads};

/// One follower of writes.
pub trait WriteWatch: Send {
    /// Who registered it: a second registration with the same id replaces it.
    fn id(&self) -> &str;
    /// A write of row `key` of `ks` is about to land: `new` is its value,
    /// `None` for a delete. `r` reads the store as it is before this write
    /// (after it, for a read-modify-write).
    fn note(&mut self, r: &dyn Reads, ks: Keyspace, key: &[u8], new: Option<&[u8]>);
    /// Whether nobody reads it any more: the next write takes it off the list.
    fn over(&self) -> bool;
    /// The watch itself, for its owner to read what it collected.
    fn as_any(&mut self) -> &mut dyn std::any::Any;
}

/// A write that was shown to the watches. The writer keeps it until the write
/// has landed: until then nobody takes what the watches collected
/// ([`WriteWatches::with`]). Who takes a key reads its row next. Taken before
/// the row landed, it was read as it was, and no watch told of the write
/// again: a move's target kept the old row, and the move was called off when
/// the two sides were compared (2026-12-25).
#[must_use = "held until the write has landed"]
pub struct Noted<'a>(#[allow(dead_code)] MutexGuard<'a, Vec<Box<dyn WriteWatch>>>);

/// The store's list of watches.
#[derive(Default)]
pub struct WriteWatches {
    on: AtomicBool,
    list: Mutex<Vec<Box<dyn WriteWatch>>>,
}

impl WriteWatches {
    /// Whether any watch is registered: the whole cost of a write otherwise.
    #[inline]
    pub fn on(&self) -> bool {
        self.on.load(Ordering::Acquire)
    }

    fn list(&self) -> MutexGuard<'_, Vec<Box<dyn WriteWatch>>> {
        self.list.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Show a write to every watch. The caller lets go of the answer once the
    /// write has landed.
    pub fn note<'a>(
        &'a self,
        r: &dyn Reads,
        ks: Keyspace,
        key: &[u8],
        new: Option<&[u8]>,
    ) -> Noted<'a> {
        let mut l = self.list();
        if l.iter().any(|w| w.over()) {
            l.retain(|w| !w.over());
            self.on.store(!l.is_empty(), Ordering::Release);
        }
        for w in l.iter_mut() {
            w.note(r, ks, key, new);
        }
        Noted(l)
    }

    /// Register `w`, replacing a watch with the same id.
    pub fn add(&self, w: Box<dyn WriteWatch>) {
        let mut l = self.list();
        l.retain(|x| x.id() != w.id());
        l.push(w);
        self.on.store(true, Ordering::Release);
    }

    /// Unregister watch `id`. Whether it was there.
    pub fn remove(&self, id: &str) -> bool {
        let mut l = self.list();
        let before = l.len();
        l.retain(|x| x.id() != id);
        self.on.store(!l.is_empty(), Ordering::Release);
        l.len() != before
    }

    /// Run `f` on every watch.
    pub fn each(&self, mut f: impl FnMut(&mut dyn std::any::Any)) {
        for w in self.list().iter_mut() {
            f(w.as_any());
        }
    }

    /// Run `f` on watch `id`; `None` when no such watch is registered.
    pub fn with<T>(&self, id: &str, f: impl FnOnce(&mut dyn std::any::Any) -> T) -> Option<T> {
        let mut l = self.list();
        l.iter_mut().find(|w| w.id() == id).map(|w| f(w.as_any()))
    }
}
