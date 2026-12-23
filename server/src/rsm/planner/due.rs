//! The walk over an index in time order: the timers that are due
//! ([`Planner::plan_timer_fire`]) and the KV rows that have expired
//! ([`Planner::plan_kv_sweep`]).
//!
//! An index holds the keys of every namespace, the oldest first. A step of the
//! leader acts on those of the namespaces that are active here, and has to
//! pass over the others:
//! - A copy that a move brings in has its timers and its KV rows in the index
//!   from its first import on. Its source still fires and deletes them, and
//!   each one stays due here until a later pass of the copy takes it out.
//! - A frozen namespace keeps its keys in the index until its move is done or
//!   called off, and under the restore hold every namespace does.
//!
//! There can be a million of them, all due, before the first key that the step
//! may act on. Until 2026-12-23 each step began at the front of the index,
//! took the first keys that were due, and only then dropped those it may not
//! act on. With 256 due timers of such a namespace at the front, no other
//! timer of the sub-cluster fired, and the leader planned one empty step after
//! the other without a pause. With 1,024 of its expired KV rows there, no
//! other expired row was deleted.
//!
//! Now a step reads a bounded number of keys, whatever they are, and the next
//! step goes on behind them ([`DueWalk`]). That is right as long as no key
//! before that place is for a step, and this is what keeps it so:
//! - Something else is active here ([`OwnerStates::changes`]): the next step
//!   begins at the front. It does so once more when that change has applied:
//!   the rows an import brought before it are in the index by then.
//! - An entry writes a key of an earlier time: a timer scheduled in the past,
//!   or a backoff or a KV row whose time came while the entry was on its way.
//!   A step sees it in the overlay until the entry lands, and the walk
//!   remembers it from then on ([`Overlay::note_landed`]).
//! - A queue gets a row. Without one its timers are the default namespace's,
//!   or of the namespace that the tenant's directory names; its row can say
//!   that they are of one that is active here. The walk knows the queues
//!   without a row that it passed over, and begins at the front when that
//!   changes for one of them.
//! - The step passed a key over because an entry in flight holds it, one that
//!   fires it already for instance. When that entry lands, the key is gone, or
//!   written as above. When it does not, the overlay is built again, and the
//!   walks of a new one begin at the front.
//! - The step found more than it may act on at once: the walk remembers the
//!   rest ([`DueWalk::remember`]).
//!
//! The batcher also builds its overlay again every so many cycles, whatever it
//! holds (`KEEP_RESET_EVERY`): a key missed in a way that is not in this list
//! is found then.
//!
//! [`OwnerStates::changes`]: crate::rsm::moving::OwnerStates::changes

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::namespaces::{self, CATALOG_KV_NS};
use crate::rsm::effect::Effect;
use crate::rsm::fasthash::FxBuild;
use crate::rsm::store::ram::names_end;
use crate::rsm::store::rows::timer_due_us;
use crate::rsm::store::{keys, resume_after, Keyspace, Reads};

use super::{store_err, Overlay, Planner, Refusal};

/// How many keys a walk remembers. With one more it goes back to the first of
/// them instead, and remembers none.
const BACK_MAX: usize = 4096;

/// Where the walk over an index goes on (the module's header).
#[derive(Clone, Debug, Default)]
pub(super) struct DueWalk {
    /// The first key that no step has read. Empty: the front of the index.
    next: Vec<u8>,
    /// The keys before `next` that can be for a step all the same.
    back: BTreeSet<Vec<u8>>,
    /// The queues without a row whose timers were passed over, each by its
    /// tenant's name and its own, as a key holds them. Each has a timer in the
    /// index, so they never take more memory than those do.
    no_row: HashSet<Vec<u8>>,
    /// The changes of what is active here that the steps so far knew of.
    changes: u64,
}

impl DueWalk {
    /// A step begins, with `changes` changes of what is active here known. A
    /// key that was passed over before the last of them can be for this step.
    pub(super) fn begin(&mut self, changes: u64) {
        if self.changes != changes {
            *self = DueWalk {
                changes,
                ..DueWalk::default()
            };
        }
    }

    /// `key`, before `next`, can be for a step.
    pub(super) fn remember(&mut self, key: Vec<u8>) {
        self.back.insert(key);
        if self.back.len() > BACK_MAX {
            if let Some(first) = self.back.pop_first() {
                self.next = first;
            }
            self.back.clear();
        }
    }

    /// A step is done, and `judged` holds what it asked.
    pub(super) fn passed_over(&mut self, judged: Judged) {
        self.no_row.extend(judged.no_row);
    }

    /// An entry that wrote `key`, of time `at_us`, has landed.
    fn landed(&mut self, at_us: i64, key: impl FnOnce() -> Vec<u8>) {
        // Nearly every key is of a later time, and is not even built.
        if keys::read_i64(&self.next, 0).is_some_and(|t| at_us <= t) {
            let key = key();
            if key < self.next {
                self.remember(key);
            }
        }
    }

    /// The first key of the index that can be for a step.
    pub(super) fn first(&self) -> &[u8] {
        self.back.first().unwrap_or(&self.next)
    }
}

/// What a step read of an index ([`Planner::walk_due`]).
pub(super) struct Walked {
    /// How many keys.
    pub(super) keys: usize,
    /// The step stopped at one of its bounds: more can be due now.
    pub(super) more: bool,
}

/// What one step has asked so far. It meets many keys of few queues, and an
/// answer holds for the whole step.
#[derive(Default)]
pub(super) struct Judged {
    /// By a tenant's name and its queue's or its KV namespace's, as the two
    /// stand in a key: one that is passed over is not decoded.
    names: HashMap<Vec<u8>, bool, FxBuild>,
    /// By tenant and namespace.
    namespaces: HashMap<(String, String), bool>,
    /// The queues that are not active here and have no row
    /// ([`DueWalk::no_row`]).
    no_row: Vec<Vec<u8>>,
}

/// The two names that `b` begins with, as they stand there.
fn two_names(b: &[u8]) -> Option<&[u8]> {
    b.get(..names_end(b, 2)?)
}

impl<R: Reads + ?Sized> Planner<'_, R> {
    /// One step over the keys of `ks` whose time has come, from where `walk`
    /// is: until `wants` has taken `take` keys, or `look` keys are read. The
    /// walk then goes on behind the last one read.
    ///
    /// `wants` is given a key with its value, and says whether the step can
    /// act on it. After an error the caller drops the walk: keys were read
    /// that nothing came of.
    pub(super) fn walk_due(
        &self,
        ks: Keyspace,
        walk: &mut DueWalk,
        take: usize,
        look: usize,
        wants: &mut dyn FnMut(&[u8], &[u8]) -> Result<bool, Refusal>,
    ) -> Result<Walked, Refusal> {
        let r = self.reads();
        let (mut found, mut read) = (0usize, 0usize);
        while found < take && read < look {
            let Some(key) = walk.back.pop_first() else {
                break;
            };
            read += 1;
            // Gone since: fired, cancelled, or moved to another time.
            let Some(value) = r.get_raw(ks, &key).map_err(store_err)? else {
                continue;
            };
            let value = value.to_vec();
            found += usize::from(wants(&key, &value)?);
        }
        let mut last: Vec<u8> = Vec::new();
        let mut failed: Option<Refusal> = None;
        if found < take && read < look {
            r.scan_raw(ks, &walk.next, &[], look - read, &mut |key, value| {
                // A key that holds no time is for `wants` to refuse.
                if keys::read_i64(key, 0).is_some_and(|at| at > self.now_us) {
                    return false;
                }
                read += 1;
                last.clear();
                last.extend_from_slice(key);
                match wants(key, value) {
                    Ok(yes) => {
                        found += usize::from(yes);
                        found < take
                    }
                    Err(e) => {
                        failed = Some(e);
                        false
                    }
                }
            })
            .map_err(store_err)?;
        }
        if let Some(e) = failed {
            return Err(e);
        }
        if !last.is_empty() {
            walk.next = resume_after(&last, r.max_key_len()).unwrap_or(last);
        }
        Ok(Walked {
            keys: read,
            more: found >= take || read >= look,
        })
    }

    /// Whether the timers of a queue may fire here: the guard's answer
    /// ([`Planner::guard_queue`]), asked once a step. `names`: the tenant's
    /// name and the queue's, as a key holds them ([`keys::queues`]). Names
    /// that cannot be read are for the caller to refuse.
    pub(super) fn queue_is_active(
        &self,
        ov: &Overlay,
        judged: &mut Judged,
        names: &[u8],
    ) -> Result<bool, Refusal> {
        if !self.owners().any() {
            return Ok(true);
        }
        let Some(names) = two_names(names) else {
            return Ok(true);
        };
        if let Some(yes) = judged.names.get(names) {
            return Ok(*yes);
        }
        let Some((tenant, at)) = keys::read_name(names, 0) else {
            return Ok(true);
        };
        let Some((queue, _)) = keys::read_name(names, at) else {
            return Ok(true);
        };
        let ns = self.queue_namespace(ov, &tenant, &queue, None);
        let yes = self.is_active(ov, judged, &tenant, ns)?;
        if !yes && self.queue_cfg(ov, &tenant, &queue)?.is_none() {
            judged.no_row.push(names.to_vec());
        }
        judged.names.insert(names.to_vec(), yes);
        Ok(yes)
    }

    /// Whether the KV row at `kv_key` ([`keys::kv`]) may be deleted here once
    /// it has expired: the guard's answer ([`Planner::guard_kv`]).
    pub(super) fn kv_is_active(
        &self,
        ov: &Overlay,
        judged: &mut Judged,
        kv_key: &[u8],
    ) -> Result<bool, Refusal> {
        if !self.owners().any() {
            return Ok(true);
        }
        let Some(names) = two_names(kv_key) else {
            return Ok(true);
        };
        if let Some(yes) = judged.names.get(names) {
            return Ok(*yes);
        }
        let Some((tenant, kv_ns, key)) = keys::kv_parts(kv_key) else {
            return Ok(true);
        };
        if kv_ns == CATALOG_KV_NS || kv_ns == namespaces::CROSS_KV_NS {
            return Ok(true);
        }
        let ns = self.kv_namespace_pub(ov, &tenant, &kv_ns, Some(&key));
        let yes = self.is_active(ov, judged, &tenant, ns)?;
        // An alias can name one lock: the answer for a permit is that lock's.
        if kv_ns != namespaces::LOCKS_KV_NS {
            judged.names.insert(names.to_vec(), yes);
        }
        Ok(yes)
    }

    /// Whether namespace `ns` of `tenant`, as it was found, is active here.
    fn is_active(
        &self,
        ov: &Overlay,
        judged: &mut Judged,
        tenant: &str,
        ns: Result<String, Refusal>,
    ) -> Result<bool, Refusal> {
        let asked = ns.and_then(|ns| {
            let k = (tenant.to_string(), ns);
            if let Some(yes) = judged.namespaces.get(&k) {
                return Ok(*yes);
            }
            let yes = self.not_active(ov, &k.0, &k.1, None)?.is_none();
            judged.namespaces.insert(k, yes);
            Ok(yes)
        });
        match asked {
            // A name too long for a row of the catalog, so nobody can say
            // where it lives. It is passed over alone: an error would end
            // every step here.
            Err(r) if !r.retryable => Ok(false),
            asked => asked,
        }
    }
}

impl Overlay {
    /// An entry in flight has landed, and `eff` is one of its effects: what
    /// the leader's walks have to know of it. Every kind has to say here
    /// whether it makes a key due, or gives one to a namespace that is active
    /// here: a walk does not go back for a key it is not told of.
    pub(super) fn note_landed(&mut self, eff: &Effect) {
        match eff {
            Effect::TimerUpsert {
                tenant,
                queue,
                key,
                row,
            } => {
                let due = timer_due_us(row);
                self.timers_walk
                    .landed(due, || keys::timers_due(due, tenant, queue, key));
            }
            // The timer was due when its fire failed: from now on it is due
            // when it can be seen again.
            Effect::TimerBackoff {
                tenant,
                queue,
                key,
                visible_at_us: due,
                ..
            } => {
                self.timers_walk
                    .landed(*due, || keys::timers_due(*due, tenant, queue, key));
            }
            Effect::KvPut {
                tenant,
                ns,
                key,
                version,
                expires_at_us,
                ..
            } => {
                // The row has one of the two keys, whichever was free
                // ([`keys::kv_expiry_long`]). The other one is nothing, or
                // another row's, which the step judges like any.
                if let Some(at) = *expires_at_us {
                    self.expiry_walk
                        .landed(at, || keys::kv_expiry(at, *version));
                    self.expiry_walk.landed(at, || {
                        keys::kv_expiry_long(at, *version, &keys::kv(tenant, ns, key))
                    });
                }
                self.kv_landed(tenant, ns, key);
            }
            Effect::KvDelete { tenant, ns, key } => self.kv_landed(tenant, ns, key),
            Effect::QueueUpsert { tenant, queue, .. } => self.queue_landed(tenant, queue),
            // The flag of a move: something else is active here now, and the
            // rows that came before it are in the indexes.
            Effect::FlagSet { key, .. } => {
                if crate::rsm::moving::moving_flag_key(key).is_some() {
                    self.timers_walk = DueWalk::default();
                    self.expiry_walk = DueWalk::default();
                }
            }
            // The rows of a move, with a key in each index, of any time. No
            // step may act on them before this group takes the namespace, and
            // the flag of that take lands after them.
            Effect::ImportRows { .. } => {}
            // The queue's timers stay, as the default namespace's. No step
            // passed them over: the guard lets nobody delete a queue that is
            // not active here.
            Effect::QueueDelete { .. } => {}
            // They only take keys out of the indexes.
            Effect::TimerDelete { .. }
            | Effect::TenantPurge { .. }
            | Effect::MoveUnindex { .. }
            | Effect::MoveDrop { .. } => {}
            // They write neither index, and no row that says which namespace a
            // key is of.
            Effect::Noop
            | Effect::GroupUpsert { .. }
            | Effect::GroupDelete { .. }
            | Effect::PartitionCreate { .. }
            | Effect::PartitionDelete { .. }
            | Effect::Append { .. }
            | Effect::CursorSet { .. }
            | Effect::CursorDelete { .. }
            | Effect::DlqInsert { .. }
            | Effect::DlqDelete { .. }
            | Effect::Watermark { .. }
            | Effect::StreamsQueryUpsert { .. }
            | Effect::StreamsStatePut { .. }
            | Effect::StreamsStateDelete { .. }
            | Effect::TraceAppend { .. }
            | Effect::TraceExpire { .. }
            | Effect::QuotaSet { .. }
            | Effect::EphemeralConfigSet { .. }
            | Effect::EphemeralConfigDelete { .. }
            | Effect::GarbageAdd { .. }
            | Effect::DeleteChunk { .. }
            | Effect::RequestIdsExpire { .. }
            | Effect::ClusterVersionSet { .. }
            | Effect::MembershipNote { .. }
            | Effect::TraceRecord { .. }
            | Effect::TraceTrim { .. }
            | Effect::CountersRaise { .. } => {}
        }
    }

    /// KV row `key` of `ns` was written or deleted. In the tenant's directory
    /// it can be the one that says which namespace a queue is in.
    fn kv_landed(&mut self, tenant: &str, ns: &str, key: &str) {
        if ns == CATALOG_KV_NS {
            if let Some(queue) = key.strip_prefix("q/") {
                self.queue_landed(tenant, queue);
            }
        }
    }

    /// The row of `queue` was written, or its row in the directory: its timers
    /// can be of another namespace now.
    fn queue_landed(&mut self, tenant: &str, queue: &str) {
        let no_row = &self.timers_walk.no_row;
        if !no_row.is_empty() && no_row.contains(&keys::queues(tenant, queue)) {
            self.timers_walk = DueWalk::default();
        }
    }
}
