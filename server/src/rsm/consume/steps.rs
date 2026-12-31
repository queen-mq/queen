//! Steps across namespaces in the consumption engine (PLAN_NAMESPACES.md
//! phase 3; the planner's half is `planner/cross.rs`).
//!
//! A step's part with acks or positions is validated and reserved here at its
//! prepare, as a transaction's consumption half is ([`Engine::prepare`]), but
//! under the STEP's id ([`crate::rsm::facade::intake`]): the rows it computes
//! ride in the prepare's record, and the step's finish writes them, which may
//! be long after and under another leader.
//!
//! - On the leader that prepared it, the reservation lives until the finish
//!   lands (its `f/<step>` row applied: [`Engine::step_finished`]), not for
//!   `QUEEN_CONSUME_TXN_TTL_MS`. One left by a prepare that was never logged
//!   goes once the step's deadline is long past and no prepared part of it is
//!   in the store ([`Engine::expire_txns`]).
//! - The prepare also writes a PIN for every part it reserved
//!   (`a/<pid>/<group>` in the steps' index tenant). A node that begins to
//!   lead reads them ([`Engine::read_pins`]), after it applied every entry of
//!   the terms before: a pinned part is built reserved by its step
//!   ([`Engine::pin_build`]), so no pop, ack, expiry or checkpoint touches it.
//!   Its finish writes the part's rows in an entry of THIS term, which the
//!   engine does not adopt as a rule ([`Engine::on_effect`]): for a pinned
//!   part they are kept as the entry applies ([`Engine::step_row`]) and made
//!   the part's state at the finish's mark — or, for a part not built yet,
//!   the state it is built from, the store not having committed them yet.
//!   Without that its next checkpoint would write the old cursor back, and
//!   the messages the step acked would come again.
//!
//! A step's part never forgets a position (a cursor deleted) and never sets
//! one on a partition its entry creates: both are refused at the prepare
//! (`planner/cross.rs`), so a pinned part's finish always writes its row.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;

use crate::namespaces::{parse_cross_pin_key, CROSS_INDEX_TENANT, CROSS_KV_NS, CROSS_PIN_PREFIX};
use crate::rsm::effect::{CursorRow, Pid};
use crate::rsm::entry::RequestId;
use crate::rsm::store::{Store, TypedReads};

use super::state::{lock, shard_of, Cur, Gid};
use super::txn::Reservation;
use super::{Engine, TxnPart};

/// How long past its deadline a step's reservation whose prepare was never
/// logged is kept: the planner logs no prepare past the deadline, and one
/// logged before it has applied (or was lost) long before this.
pub(crate) const STEP_LOST_AFTER_US: i64 = 30_000_000;

/// How often the store is asked whether a step past [`STEP_LOST_AFTER_US`]
/// is prepared here.
pub(crate) const STEP_LOOK_EVERY_US: i64 = 1_000_000;

/// How long a step that finished here is remembered ([`Pins::recent`]): a
/// prepare of it sent again inside the cluster arrives within this.
const RECENT_STEP_US: i64 = 120_000_000;

/// At most this many finished steps are remembered.
const RECENT_STEPS_MAX: usize = 65_536;

/// How long the finish's row of a pinned part nobody built is kept: its
/// entry is committed in the store long before.
const FINISHED_KEEP_US: i64 = 60_000_000;

#[derive(Default)]
pub(crate) struct Pins {
    /// (pid, consumer group) → the step whose prepare, under an earlier
    /// leader, reserved it: read when this node began to lead.
    by_part: HashMap<(Pid, String), RequestId>,
    /// The rows the finish wrote on pinned parts, as its entry applies.
    rows: HashMap<(Pid, String), CursorRow>,
    /// Pinned parts whose step finished before they were built: built from
    /// the finish's row (its entry may not be committed in the store yet),
    /// with when it finished.
    finished: HashMap<(Pid, String), (CursorRow, i64)>,
    /// Steps that finished here lately (`recent_order`: in finish order): a
    /// prepare of one sent again reserves nothing.
    recent: HashMap<RequestId, i64>,
    recent_order: VecDeque<(RequestId, i64)>,
    /// What the last [`Engine::read_pins`] saw (test-only diagnostic).
    #[cfg(test)]
    pub(crate) last_read: String,
}

impl Pins {
    fn any(&self) -> bool {
        !self.by_part.is_empty() || !self.finished.is_empty()
    }
}

/// How a part is built while steps pin parts ([`Engine::pin_build`]).
pub(crate) enum PinBuild {
    /// No step holds it: built as always.
    Free,
    /// Built reserved by this step, from the store.
    Reserved(RequestId),
    /// Its step finished before it was built: built from this row.
    Finished(CursorRow),
}

/// The step a pin's value names.
fn pin_step(value: &[u8]) -> Option<RequestId> {
    let v: serde_json::Value = serde_json::from_slice(value).ok()?;
    crate::frames::uuid_string_to_bytes(v.get("step")?.as_str()?)
}

#[cfg(test)]
static PINS_READ_ERROR: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

impl Engine {
    /// The last error a read of the pins met (test-only diagnostic).
    #[cfg(test)]
    pub(crate) fn pins_read_error_for_test(&self) -> Option<String> {
        PINS_READ_ERROR
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The reservation of step `id`, made at its prepare's intake, lives until
    /// the step finishes here ([`Engine::step_finished`]); one whose prepare
    /// was never logged goes past `deadline_us` ([`Engine::expire_txns`]).
    pub fn hold_for_step(&self, id: &RequestId, deadline_us: i64) {
        if let Some(r) = lock(&self.txns).map.get_mut(id) {
            r.step_deadline_us = Some(deadline_us);
        }
    }

    /// Whether step `id` is pinned here (prepared under an earlier leader) or
    /// finished here lately: a prepare of it sent again reserves nothing.
    pub fn step_settled(&self, id: &RequestId) -> bool {
        let p = lock(&self.pins);
        p.recent.contains_key(id) || p.by_part.values().any(|s| s == id)
    }

    /// The pins as the store holds them, once this node leads (after the
    /// reset, every entry of the terms before applied).
    pub(crate) fn read_pins(&self) {
        let mut by_part: HashMap<(Pid, String), RequestId> = HashMap::new();
        #[cfg(test)]
        let mut seen = String::new();
        let read = self.store.read(|r| {
            r.scan_kv(
                CROSS_INDEX_TENANT,
                CROSS_KV_NS,
                CROSS_PIN_PREFIX,
                None,
                usize::MAX,
                &mut |key, row| {
                    if let (Some((pid, group)), Some(step)) =
                        (parse_cross_pin_key(key), pin_step(&row.value))
                    {
                        by_part.insert((pid, group.to_string()), step);
                    }
                    true
                },
            )?;
            // Only a step still prepared here holds its parts: a pin its
            // finish did not take away (a finish by a node that does not
            // know pins, in a rolling upgrade) would hold them for ever.
            let mut prepared: HashMap<RequestId, bool> = HashMap::new();
            for step in by_part.values() {
                if !prepared.contains_key(step) {
                    let key = crate::namespaces::cross_prep_key(
                        &crate::frames::uuid_bytes_to_string(step),
                    );
                    let here = r.kv(CROSS_INDEX_TENANT, CROSS_KV_NS, &key)?.is_some();
                    prepared.insert(*step, here);
                }
            }
            #[cfg(test)]
            {
                seen = format!("scanned {by_part:?}; prepared {prepared:?}");
            }
            #[cfg(test)]
            if let Some(msg) = crate::rsm::faults::test_point_err("consume.read_pins.err") {
                return Err(crate::rsm::store::StoreError::Io(msg));
            }
            by_part.retain(|_, step| prepared.get(step).copied().unwrap_or(false));
            Ok(())
        });
        #[cfg(test)]
        crate::rsm::faults::test_point("consume.read_pins.after_scan");
        #[cfg(test)]
        let seen = format!("{seen}; read {read:?}; kept {by_part:?}");
        if let Err(e) = read {
            // The store refused a read: every later call fails too, and the
            // node stops (the store's own hook). Nothing is served meanwhile
            // that a pin should have held, as nothing is served at all.
            tracing::error!(target: "rsm", error = %e, "the steps' pins could not be read");
            #[cfg(test)]
            {
                *PINS_READ_ERROR.lock().unwrap_or_else(|p| p.into_inner()) = Some(e.to_string());
            }
        }
        if !by_part.is_empty() {
            tracing::info!(
                target: "rsm",
                parts = by_part.len(),
                "parts held by steps across namespaces prepared under an earlier leader",
            );
        }
        let mut p = lock(&self.pins);
        *p = Pins {
            by_part,
            ..Pins::default()
        };
        #[cfg(test)]
        {
            p.last_read = seen;
        }
        self.pinned.store(p.any(), Ordering::Release);
    }

    /// Partition `pid`'s state for consumer group `group` in this engine, as
    /// text (test-only diagnostic): whether it is built, its reservation, its
    /// cursor and lease, the partition's tail, and the engine's leadership.
    #[cfg(test)]
    pub(crate) fn part_for_test(&self, pid: Pid, group: &str) -> String {
        let now = self.now_us();
        let leads = self.leader.load(Ordering::Acquire);
        let sh = self.shard(shard_of(pid));
        let tail = sh.pids.get(&pid).map(|pi| (pi.tail, pi.watchers.clone()));
        let part = sh
            .groups
            .values()
            .filter(|gs| gs.g.name == group)
            .find_map(|gs| gs.parts.get(&pid).map(|p| (gs.g.id, p)));
        match part {
            None => format!("leads {leads}; pid {pid} ({group}) not built; tail {tail:?}"),
            Some((gid, p)) => format!(
                "leads {leads}; pid {pid} ({group}) gid {gid}: reserved {:?}, committed {}, \
                 lease {:?}, queued {}, ready_stale {}, ready_at {}, retry_at {}, dirty {}, \
                 has_row {}, ver {}/{}, now {now}; tail {tail:?}",
                p.reserved.map(|r| crate::frames::uuid_bytes_to_string(&r)),
                p.cur.committed,
                p.cur.lease.as_ref().map(|l| (
                    l.worker.to_string(),
                    l.batch_end,
                    l.expires_us,
                    l.foreign
                )),
                p.queued,
                p.ready_stale,
                p.ready_at,
                p.retry_at,
                p.dirty,
                p.has_row,
                p.ver,
                p.durable_ver,
            ),
        }
    }

    /// The pins as this engine holds them, and what its last read of them saw
    /// (test-only diagnostic).
    #[cfg(test)]
    pub(crate) fn pins_for_test(&self) -> String {
        let p = lock(&self.pins);
        format!(
            "by_part {:?}; recent {:?}; last read: {}",
            p.by_part,
            p.recent.keys().collect::<Vec<_>>(),
            p.last_read
        )
    }

    /// Whether this engine serves as the leader's: [`Engine::on_leader`] ended,
    /// so the pins are read (test-only).
    #[cfg(test)]
    pub(crate) fn leads_for_test(&self) -> bool {
        self.leader.load(Ordering::Acquire)
    }

    /// Every pin goes (this incarnation ends: [`Engine::reset`]).
    pub(crate) fn clear_pins(&self) {
        *lock(&self.pins) = Pins::default();
        self.pinned.store(false, Ordering::Release);
    }

    /// How part `(pid, group)` is built now. Called under its shard's lock,
    /// which [`Engine::step_finished`] takes too to let a part's pin go: a
    /// part is built either reserved, before its step finished here, or from
    /// the finish's row, after.
    pub(crate) fn pin_build(&self, pid: Pid, group: &str) -> PinBuild {
        if !self.pinned.load(Ordering::Acquire) {
            return PinBuild::Free;
        }
        #[cfg(test)]
        crate::rsm::faults::test_point("consume.pin_build.before_lock");
        let mut p = lock(&self.pins);
        let key = (pid, group.to_string());
        if let Some((row, _)) = p.finished.remove(&key) {
            self.pinned.store(p.any(), Ordering::Release);
            return PinBuild::Finished(row);
        }
        match p.by_part.get(&key) {
            Some(step) => PinBuild::Reserved(*step),
            None => PinBuild::Free,
        }
    }

    /// A cursor row of this term on `(pid, group)`: kept when a step pinned
    /// the part (the row is its finish's, as the entry applies).
    pub(crate) fn step_row(&self, pid: Pid, group: &str, row: &CursorRow) {
        let mut p = lock(&self.pins);
        let key = (pid, group.to_string());
        if p.by_part.contains_key(&key) {
            p.rows.insert(key, row.clone());
        }
    }

    /// Step `step`'s finished mark applied here (`f/<step>`, the entry that
    /// wrote its part's rows): its reservation resolves as `commit`, and its
    /// pins go — a built part takes the row the finish wrote, a part not
    /// built yet is built from it.
    pub(crate) fn step_finished(&self, step: RequestId, commit: bool) {
        let now = self.now_us();
        {
            let mut p = lock(&self.pins);
            p.recent.insert(step, now);
            p.recent_order.push_back((step, now));
            while let Some((id, at)) = p.recent_order.front().copied() {
                if now.saturating_sub(at) <= RECENT_STEP_US
                    && p.recent_order.len() <= RECENT_STEPS_MAX
                {
                    break;
                }
                p.recent_order.pop_front();
                if p.recent.get(&id) == Some(&at) {
                    p.recent.remove(&id);
                }
            }
        }
        // Prepared under this leader: as a transaction's entry landing.
        if self.holds_reservation(&step) {
            self.resolve_txn(step, commit, now);
        }
        // Pinned under an earlier one.
        let keys: Vec<(Pid, String)> = {
            let p = lock(&self.pins);
            if p.by_part.is_empty() {
                return;
            }
            p.by_part
                .iter()
                .filter(|(_, s)| **s == step)
                .map(|(k, _)| k.clone())
                .collect()
        };
        if keys.is_empty() {
            return;
        }
        let term = self.term_start_us.load(Ordering::Acquire);
        // (pid, gid, the finish's row) of every built part, still reserved by
        // the step; the rest are built from the finish's row when needed.
        let mut built: Vec<(Pid, Gid, Option<CursorRow>)> = Vec::new();
        for (pid, group) in keys {
            let sh = self.shard(shard_of(pid));
            let gid = sh.pids.get(&pid).and_then(|pi| {
                pi.watchers
                    .iter()
                    .copied()
                    .find(|gid| sh.groups.get(gid).is_some_and(|gs| gs.g.name == group))
            });
            let held = gid.filter(|gid| {
                sh.groups
                    .get(gid)
                    .and_then(|gs| gs.parts.get(&pid))
                    .is_some_and(|part| part.reserved == Some(step))
            });
            let mut p = lock(&self.pins);
            let key = (pid, group);
            p.by_part.remove(&key);
            let row = p.rows.remove(&key);
            match (held, row) {
                (Some(gid), row) => built.push((pid, gid, row.filter(|_| commit))),
                (None, Some(row)) if commit => {
                    p.finished.insert(key, (row, now));
                }
                (None, _) => {}
            }
            self.pinned.store(p.any(), Ordering::Release);
        }
        if built.is_empty() {
            return;
        }
        #[cfg(test)]
        crate::rsm::faults::test_point("consume.step_finished.before_resolve");
        // The built parts: what the finish wrote is their state, durable with
        // its entry, as a transaction's shadows are when its entry lands.
        let shadows: Vec<(Pid, Gid, Cur, bool, bool)> = built
            .iter()
            .filter_map(|(pid, gid, row)| {
                let row = row.as_ref()?;
                let mut cur = Cur::from_row(row, term);
                if let Some(l) = cur.lease.as_mut() {
                    // Timed by this node's clock: no grace needed, no
                    // delivered set (as an adopted row: `hooks`).
                    l.foreign = false;
                }
                Some((*pid, *gid, cur, true, false))
            })
            .collect();
        let keys: Vec<(Pid, Gid)> = built.iter().map(|(p, g, _)| (*p, *g)).collect();
        if !shadows.is_empty() {
            lock(&self.txns).map.insert(
                step,
                Reservation {
                    part: TxnPart::default(),
                    shadows,
                    registers: Vec::new(),
                    holds: HashMap::new(),
                    at_us: now,
                    step_deadline_us: None,
                    step_looked_us: 0,
                },
            );
            self.resolve_txn(step, true, now);
        }
        // Parts the finish wrote nothing on (an abort) are only released.
        self.unreserve(&keys, &step);
    }

    /// The finish's rows of pinned parts nobody built, kept past
    /// [`FINISHED_KEEP_US`]: the store holds them by now.
    pub(crate) fn forget_finished(&self, now: i64) {
        if !self.pinned.load(Ordering::Acquire) {
            return;
        }
        let mut p = lock(&self.pins);
        if p.finished.is_empty() {
            return;
        }
        p.finished
            .retain(|_, (_, at)| now.saturating_sub(*at) <= FINISHED_KEEP_US);
        self.pinned.store(p.any(), Ordering::Release);
    }

    /// Whether step `id` has a part prepared in this group: its line in the
    /// steps' index, written with the part and gone with its finish.
    pub(crate) fn step_prepared_here(&self, id: &RequestId) -> bool {
        let key = crate::namespaces::cross_prep_key(&crate::frames::uuid_bytes_to_string(id));
        self.store
            .read(|r| r.kv(CROSS_INDEX_TENANT, CROSS_KV_NS, &key))
            // A read that fails keeps the reservation: it holds parts, it
            // does not lose them.
            .map_or(true, |row| row.is_some())
    }
}
