//! KEEP_OVERLAY: the planner's
//! [`Overlay`] kept BETWEEN planning cycles.
//!
//! The batcher used to rebuild the overlay every cycle: a fresh one over the
//! committed bases, then every in-flight entry folded again
//! ([`Overlay::ingest_entry`]) — up to the pipeline depth, every cycle, so a
//! pushed message was folded once per cycle it stayed in flight. Planning runs
//! on ONE thread (the batcher's `queen-planner`), so one overlay can live there
//! instead: each entry's effects are folded ONCE, as the planner plans them,
//! and when an entry LANDS (its index is at or below the planning read's
//! applied index) exactly its contributions come out again.
//!
//! # Exactly its contributions, field by field
//!
//! Every contribution carries the tag of the fold that wrote it, one tag per
//! entry ([`Tagged`], `OverlayAppend::tag`, [`TimerSlot`]). A landing walks the
//! landed entry's own effect list — O(its effects):
//!
//! | field | kind | on the landing of entry `T` |
//! |---|---|---|
//! | `queues`, `groups`, `pids_by_key`, `kv`, `limits` | last writer wins | drop the key iff its tag is `T` |
//! | `parts[pid].created`, `.watermark` | last writer wins | drop iff tagged `T`; drop the part once empty |
//! | `parts[pid].appends` | one per `Append` | remove the one tagged `T` at that base |
//! | `dedup` | one occurrence per frame | remove `(offset, created_at)`: an offset is unique in its partition |
//! | `request_ids` | first writer wins | drop iff tagged `T` (a second writer never enters a kept overlay) |
//! | `timers` | patched by `TimerBackoff` | drop / re-fold from the entries still in flight / keep ([`TimerSlot`]) |
//! | `timers_walk`, `expiry_walk` | where a leader's step goes on | remember a key that `T` wrote before that place ([`super::due`]) |
//! | `next_pid`, `next_kv_version`, `max_now_us`, `max_created_at_us` | running maxima | recomputed from the committed bases and the remaining entries' own maxima |
//!
//! The `created` flag is the non-idempotent one: a partition created in flight
//! and not dropped when its create lands would read as uncommitted for ever.
//! It goes with its tag like every other last-writer value.
//!
//! The result is, field for field and tag for tag, the overlay the old path
//! rebuilds from the same in-flight list and the same committed read. That is
//! what [`KeptOverlay::diff`] checks, and `rsm::tests::keep_overlay` asserts it
//! after every cycle of a mixed workload whose entries land out of step with
//! planning. Only the two walks differ: a rebuilt overlay's begin at the front.
//!
//! # What it does NOT do
//!
//! It keeps ONE overlay and every probe stays a single lookup (a previous
//! attempt that probed one read-only map per in-flight entry made planning
//! slower). And it never decides on its own that a kept overlay is still good:
//! anything it cannot reconcile — an in-flight list that is not its own list
//! minus a landed prefix, a landed contribution that is not where the fold put
//! it, a request id in two entries — is an `Err`, and the batcher rebuilds
//! from scratch (the old path) that same cycle.
//!
//! # Control's overlay keeps less (B27)
//!
//! With lanes, control plans after them and, in steady state, plans almost
//! nothing that reads partition state — yet its overlay folded and unfolded
//! every message of every entry (238-595 ns per pushed message on the serial
//! planner thread). [`KeptOverlay::rebuild_catalog`] keeps the catalog, KV,
//! timers and creates only, and no request ids (the router looks those up,
//! L5); [`KeptOverlay::partitions`] folds the partition state of every entry
//! it holds, each under its own tag, for a cycle that reads it, and drops it
//! again once nobody has for [`PARTITIONS_IDLE_CYCLES`]. Each entry records
//! whether its partition state is folded, so a landing takes out exactly what
//! went in. Catalog and partition effects write disjoint maps, so folding the
//! partition state after the catalog leaves what folding each entry whole
//! leaves (`rsm::tests::planner_indexes` checks it against a rebuild). The
//! request ids an overlay does record are kept by reference to their entry,
//! not as cloned outcomes.

use std::collections::hash_map::Entry as MapEntry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

use super::homes::Homes;
use super::{
    is_partition_state, InFlightOutcome, Overlay, PartsMap, Tagged, NEW_SHARD, PART_SHARDS,
};
use crate::rsm::effect::{Assigns, Effect, GarbageScope};
use crate::rsm::entry::Entry;
use crate::rsm::fasthash::FxBuild;
use crate::rsm::limits::Limit;

type TimerKey = (String, String, String);

/// One entry whose effects are folded into a kept overlay, with what its folds
/// contributed to the overlay's running maxima.
struct KeptEntry {
    entry: Arc<Entry>,
    tag: u64,
    /// B27: its partition state is folded (see [`Overlay::partition_state`]).
    parts: bool,
    /// `max(pid + 1)` over its `PartitionCreate`s (0: none).
    pid_hi: u64,
    /// `max(version + 1)` over its `KvPut`s and `kv_version_next` over its
    /// `CountersRaise`s (0: none).
    kv_hi: u64,
    /// `max(created_at)` over its `PartitionCreate`s and `Append`s (0: none).
    created_hi: i64,
}

impl KeptEntry {
    fn new(entry: Arc<Entry>, tag: u64, parts: bool) -> KeptEntry {
        let (mut pid_hi, mut kv_hi, mut created_hi) = (0u64, 0u64, 0i64);
        for eff in &entry.effects {
            match eff.assigns() {
                Assigns::Pid(pid) => pid_hi = pid_hi.max(pid.saturating_add(1)),
                Assigns::KvVersion(version) => kv_hi = kv_hi.max(version.saturating_add(1)),
                Assigns::KvRaise(next) => kv_hi = kv_hi.max(next),
                Assigns::Nothing => {}
            }
            if let Effect::PartitionCreate { created_at_us, .. }
            | Effect::Append { created_at_us, .. } = eff
            {
                created_hi = created_hi.max(*created_at_us);
            }
        }
        KeptEntry {
            entry,
            tag,
            parts,
            pid_hi,
            kv_hi,
            created_hi,
        }
    }
}

/// The overlay the planner thread keeps between cycles and the in-flight
/// entries folded into it, oldest first.
pub(crate) struct KeptOverlay {
    ov: Overlay,
    entries: VecDeque<KeptEntry>,
    next_tag: u64,
    /// False when the build met a request id in two in-flight entries: the
    /// overlay is right for THIS cycle (first writer wins, as always), but the
    /// landing of the first could not restore the second's, so it is not kept.
    exact: bool,
    /// B27: the last cycle whose planning needed the partition state
    /// ([`KeptOverlay::partitions`]).
    parts_used_at: u64,
}

/// B27: how many cycles control's overlay keeps its partition state after the
/// last cycle that needed it. Folding it back costs about one fold per entry
/// in flight (the pipeline's depth, 8 by default), keeping it one fold and one
/// landing per cycle: past about that many idle cycles dropping it is cheaper.
pub(crate) const PARTITIONS_IDLE_CYCLES: u64 = 8;

impl KeptOverlay {
    /// A fresh overlay over the committed bases with every entry
    /// in flight above `store_applied` folded in index order (§7.2): what the
    /// batcher did every cycle before KEEP_OVERLAY, and what it does when it
    /// has none to advance or could not advance the one it kept.
    pub(crate) fn rebuild(
        folded: &[(u64, Arc<Entry>)],
        store_applied: u64,
        base_pid: u64,
        base_kv: u64,
    ) -> KeptOverlay {
        KeptOverlay::rebuild_homed(None, folded, store_applied, base_pid, base_kv)
    }

    /// [`KeptOverlay::rebuild`] with the overlay's homes ([`Homes`]): a pid's
    /// rows live in its name's shard, for the planning threads that own it.
    pub(crate) fn rebuild_homed(
        homes: Option<Arc<Homes>>,
        folded: &[(u64, Arc<Entry>)],
        store_applied: u64,
        base_pid: u64,
        base_kv: u64,
    ) -> KeptOverlay {
        let mut ov = Overlay::new(base_pid, base_kv);
        ov.set_homes(homes);
        let mut k = KeptOverlay {
            ov,
            entries: VecDeque::new(),
            next_tag: 1,
            exact: true,
            parts_used_at: 0,
        };
        k.ingest_all(folded, store_applied);
        k
    }

    /// B27: [`KeptOverlay::rebuild`] without the partition state and the
    /// request ids — control's overlay with lanes, which plans after the lanes
    /// and mostly plans nothing that reads either (the router looks the ids
    /// up, L5). [`KeptOverlay::partitions`] folds the partition state in for a
    /// cycle that needs it.
    pub(crate) fn rebuild_catalog(
        folded: &[(u64, Arc<Entry>)],
        store_applied: u64,
        base_pid: u64,
        base_kv: u64,
    ) -> KeptOverlay {
        let mut ov = Overlay::new(base_pid, base_kv);
        ov.partition_state = false;
        ov.record_ids = false;
        let mut k = KeptOverlay {
            ov,
            entries: VecDeque::new(),
            next_tag: 1,
            exact: true,
            parts_used_at: 0,
        };
        k.ingest_all(folded, store_applied);
        k
    }

    /// Fold every entry of `folded` above `store_applied`, in index order.
    fn ingest_all(&mut self, folded: &[(u64, Arc<Entry>)], store_applied: u64) {
        for (index, e) in folded {
            if *index <= store_applied {
                continue;
            }
            self.ingest_one(e);
        }
    }

    /// Fold one more entry in flight under a tag of its own.
    fn ingest_one(&mut self, e: &Arc<Entry>) {
        if e.commands
            .iter()
            .any(|c| self.ov.request_ids.contains_key(&c.request_id))
        {
            self.exact = false;
        }
        let tag = self.take_tag();
        self.ov.set_tag(tag);
        self.ov.ingest(e);
        let parts = self.ov.partition_state;
        self.entries
            .push_back(KeptEntry::new(e.clone(), tag, parts));
    }

    fn take_tag(&mut self) -> u64 {
        let t = self.next_tag;
        self.next_tag += 1;
        t
    }

    /// Whether this overlay may be kept for the next cycle.
    pub(crate) fn exact(&self) -> bool {
        self.exact
    }

    /// Bring a kept overlay to the one [`KeptOverlay::rebuild`] would build from
    /// the same arguments: take out every entry that has landed, then reset the
    /// running maxima from the committed bases and the entries still in flight.
    ///
    /// `folded` must be this overlay's own entries minus a landed prefix (by
    /// identity, in order): an entry leaves the batcher's in-flight list only
    /// once it has landed or when the whole pipeline is dropped, which bumps
    /// the epoch and never reaches here. Anything else is an `Err`, and the
    /// caller rebuilds.
    pub(crate) fn advance(
        self,
        folded: &[(u64, Arc<Entry>)],
        store_applied: u64,
        base_pid: u64,
        base_kv: u64,
    ) -> Result<KeptOverlay, &'static str> {
        self.advance_with(folded, store_applied, base_pid, base_kv, &mut |ov, gone| {
            ov.unfold_parts_here(gone)
        })
    }

    /// [`KeptOverlay::advance`], with the partition state of the landed
    /// entries taken out by `unfold_parts` (the footprint scheduler spreads it
    /// over the planning threads, shard by shard). Everything else is taken
    /// out here, before it.
    pub(crate) fn advance_with(
        mut self,
        folded: &[(u64, Arc<Entry>)],
        store_applied: u64,
        base_pid: u64,
        base_kv: u64,
        unfold_parts: &mut UnfoldParts<'_>,
    ) -> Result<KeptOverlay, &'static str> {
        let desired: Vec<&Arc<Entry>> = folded
            .iter()
            .filter(|(index, _)| *index > store_applied)
            .map(|(_, e)| e)
            .collect();
        let landed = self
            .entries
            .len()
            .checked_sub(desired.len())
            .ok_or("an entry in flight was never folded into the kept overlay")?;
        if !self
            .entries
            .iter()
            .skip(landed)
            .zip(desired.iter())
            .all(|(k, d)| Arc::ptr_eq(&k.entry, d))
        {
            return Err("the kept entries are not the entries in flight");
        }
        let mut refold: HashSet<TimerKey> = HashSet::new();
        let mut gone: Vec<Landed> = Vec::with_capacity(landed);
        for _ in 0..landed {
            let k = self.entries.pop_front().expect("counted above");
            self.ov.unfold_catalog(&k.entry, k.tag, &mut refold)?;
            gone.push((k.entry, k.tag, k.parts));
        }
        if !gone.is_empty() {
            unfold_parts(&mut self.ov, &gone)?;
        }
        if !refold.is_empty() {
            self.ov
                .refold_timers(&refold, self.entries.iter().map(|k| (k.tag, &*k.entry)));
        }
        if landed > 0 {
            self.ov.shrink_idle();
        }
        let ov = &mut self.ov;
        ov.next_pid = self
            .entries
            .iter()
            .map(|k| k.pid_hi)
            .fold(base_pid, u64::max);
        ov.next_kv_version = self.entries.iter().map(|k| k.kv_hi).fold(base_kv, u64::max);
        ov.cycle_pid_base = base_pid;
        ov.cycle_kv_base = base_kv;
        ov.max_now_us = self
            .entries
            .iter()
            .map(|k| k.entry.now_us)
            .fold(0, i64::max);
        ov.max_created_at_us = self.entries.iter().map(|k| k.created_hi).fold(0, i64::max);
        Ok(self)
    }

    /// [`KeptOverlay::advance`] for an overlay that may have missed the newest
    /// entries in flight — kept by a step that does not run every cycle: its
    /// entries still in flight must be a prefix of them, and the entries after
    /// it are ingested as [`KeptOverlay::rebuild`] would. A rebuild's work less
    /// every entry the overlay already holds.
    pub(crate) fn advance_ingest(
        mut self,
        folded: &[(u64, Arc<Entry>)],
        store_applied: u64,
        base_pid: u64,
        base_kv: u64,
    ) -> Result<KeptOverlay, &'static str> {
        let desired: Vec<&Arc<Entry>> = folded
            .iter()
            .filter(|(index, _)| *index > store_applied)
            .map(|(_, e)| e)
            .collect();
        let landed = match desired.first() {
            Some(first) => self
                .entries
                .iter()
                .position(|k| Arc::ptr_eq(&k.entry, first))
                .unwrap_or(self.entries.len()),
            None => self.entries.len(),
        };
        let held = self.entries.len() - landed;
        if held > desired.len()
            || !self
                .entries
                .iter()
                .skip(landed)
                .zip(desired.iter())
                .all(|(k, d)| Arc::ptr_eq(&k.entry, d))
        {
            return Err("the kept entries are not the oldest entries in flight");
        }
        let mut refold: HashSet<TimerKey> = HashSet::new();
        let mut gone: Vec<Landed> = Vec::with_capacity(landed);
        for _ in 0..landed {
            let k = self.entries.pop_front().expect("counted above");
            self.ov.unfold_catalog(&k.entry, k.tag, &mut refold)?;
            gone.push((k.entry, k.tag, k.parts));
        }
        if !gone.is_empty() {
            self.ov.unfold_parts_here(&gone)?;
        }
        if !refold.is_empty() {
            self.ov
                .refold_timers(&refold, self.entries.iter().map(|k| (k.tag, &*k.entry)));
        }
        if landed > 0 {
            self.ov.shrink_idle();
        }
        for e in &desired[held..] {
            self.ingest_one(e);
        }
        // Every kept entry is one in flight now: the maxima as `advance` sets them.
        self.advance(folded, store_applied, base_pid, base_kv)
    }

    pub(crate) fn overlay(&self) -> &Overlay {
        &self.ov
    }

    pub(crate) fn overlay_mut(&mut self) -> &mut Overlay {
        &mut self.ov
    }

    /// Start a cycle: every command it plans folds under the returned tag,
    /// which [`KeptOverlay::push_entry`] then gives the cycle's entry.
    pub(crate) fn begin_cycle(&mut self) -> u64 {
        let tag = self.take_tag();
        self.ov.set_tag(tag);
        tag
    }

    /// The cycle built `entry`, whose effects the planner has ALREADY folded
    /// under `tag`: keep it as in flight and record its request ids, exactly as
    /// [`Overlay::ingest_entry`] would when the next cycle rebuilt. An id
    /// already in the overlay (an entry in flight carrying it) is an `Err`:
    /// the old path's first-writer-wins could not be undone at landing.
    pub(crate) fn push_entry(&mut self, entry: Arc<Entry>, tag: u64) -> Result<(), &'static str> {
        if self.ov.record_ids {
            for (i, c) in entry.commands.iter().enumerate() {
                match self.ov.request_ids.entry(c.request_id) {
                    MapEntry::Occupied(_) => {
                        return Err("a request id is in two entries in flight")
                    }
                    MapEntry::Vacant(v) => {
                        v.insert(Tagged {
                            v: InFlightOutcome {
                                entry: entry.clone(),
                                command: i,
                            },
                            tag,
                        });
                    }
                }
            }
        }
        let parts = self.ov.partition_state;
        self.entries.push_back(KeptEntry::new(entry, tag, parts));
        Ok(())
    }

    /// B27: make the overlay hold the partition state or not, for a cycle that
    /// `needs` it or not (`cycle` numbers the cycles). A catalog-only overlay
    /// folds the partition effects of every entry it holds, oldest first,
    /// each under its own tag — the state a full fold leaves, since catalog
    /// and partition effects write disjoint maps. One that has held it for
    /// [`PARTITIONS_IDLE_CYCLES`] cycles nobody needed it drops it again.
    /// Call before the cycle's own folds ([`KeptOverlay::begin_cycle`]).
    pub(crate) fn partitions(&mut self, needs: bool, cycle: u64) {
        if needs {
            self.parts_used_at = cycle;
            if !self.ov.partition_state {
                self.fold_partitions();
            }
        } else if self.ov.partition_state
            && !self.ov.record_ids
            && cycle.saturating_sub(self.parts_used_at) > PARTITIONS_IDLE_CYCLES
        {
            self.drop_partitions();
        }
    }

    /// Whether the overlay holds the partition state (B27).
    pub(crate) fn has_partitions(&self) -> bool {
        self.ov.partition_state
    }

    fn fold_partitions(&mut self) {
        let (tag0, folds0) = (self.ov.tag, self.ov.folds);
        self.ov.partition_state = true;
        for k in self.entries.iter_mut() {
            self.ov.set_tag(k.tag);
            for eff in k.entry.effects.iter().filter(|e| is_partition_state(e)) {
                self.ov.fold_effect(eff);
            }
            k.parts = true;
        }
        // Not this cycle's folds: the batcher counts those from `begin_cycle`.
        self.ov.set_tag(tag0);
        self.ov.folds = folds0;
    }

    fn drop_partitions(&mut self) {
        let ov = &mut self.ov;
        ov.partition_state = false;
        ov.parts.retain(|_, p| {
            p.appends.clear();
            p.watermark = None;
            !p.is_empty()
        });
        for k in self.entries.iter_mut() {
            k.parts = false;
        }
    }

    /// The first difference between this overlay and `reference` — the old
    /// path's rebuild from the same arguments — or `None`. Tags are compared by
    /// the entry they name (its position in each one's in-flight list), never
    /// as numbers: the two numbered their folds independently.
    pub(crate) fn diff(&self, reference: &KeptOverlay) -> Option<String> {
        if self.ov.partition_state != reference.ov.partition_state
            || self.ov.record_ids != reference.ov.record_ids
        {
            return Some(format!(
                "what the folds keep: kept (partitions {}, ids {}) vs rebuilt ({}, {})",
                self.ov.partition_state,
                self.ov.record_ids,
                reference.ov.partition_state,
                reference.ov.record_ids
            ));
        }
        self.diff_state(reference, true)
    }

    /// [`KeptOverlay::diff`] without its check that both keep the same things
    /// (B27), and without the request ids unless `ids`.
    pub(crate) fn diff_state(&self, reference: &KeptOverlay, ids: bool) -> Option<String> {
        if self.entries.len() != reference.entries.len()
            || !self
                .entries
                .iter()
                .zip(reference.entries.iter())
                .all(|(a, b)| Arc::ptr_eq(&a.entry, &b.entry))
        {
            return Some(format!(
                "in-flight entries: kept {} vs rebuilt {}",
                self.entries.len(),
                reference.entries.len()
            ));
        }
        let pos_a: HashMap<u64, usize> = self
            .entries
            .iter()
            .enumerate()
            .map(|(i, k)| (k.tag, i))
            .collect();
        let pos_b: HashMap<u64, usize> = reference
            .entries
            .iter()
            .enumerate()
            .map(|(i, k)| (k.tag, i))
            .collect();
        let pa = |t: u64| pos_a.get(&t).copied();
        let pb = |t: u64| pos_b.get(&t).copied();
        let (a, b) = (&self.ov, &reference.ov);
        let scalars = [
            ("next_pid", a.next_pid as i128, b.next_pid as i128),
            (
                "next_kv_version",
                a.next_kv_version as i128,
                b.next_kv_version as i128,
            ),
            (
                "cycle_pid_base",
                a.cycle_pid_base as i128,
                b.cycle_pid_base as i128,
            ),
            (
                "cycle_kv_base",
                a.cycle_kv_base as i128,
                b.cycle_kv_base as i128,
            ),
            ("max_now_us", a.max_now_us as i128, b.max_now_us as i128),
            (
                "max_created_at_us",
                a.max_created_at_us as i128,
                b.max_created_at_us as i128,
            ),
        ];
        for (name, x, y) in scalars {
            if x != y {
                return Some(format!("{name}: kept {x} vs rebuilt {y}"));
            }
        }
        diff_tagged("queues", &a.queues, &b.queues, &pa, &pb)
            .or_else(|| diff_tagged("groups", &a.groups, &b.groups, &pa, &pb))
            .or_else(|| diff_tagged("pids_by_key", &a.pids_by_key, &b.pids_by_key, &pa, &pb))
            .or_else(|| diff_tagged("kv", &a.kv, &b.kv, &pa, &pb))
            .or_else(|| diff_tagged("gone", &a.gone, &b.gone, &pa, &pb))
            .or_else(|| {
                diff_tagged(
                    "imported_parts",
                    &a.imported_parts,
                    &b.imported_parts,
                    &pa,
                    &pb,
                )
            })
            .or_else(|| {
                diff_tagged(
                    "dropped_queues",
                    &a.dropped_queues,
                    &b.dropped_queues,
                    &pa,
                    &pb,
                )
            })
            .or_else(|| {
                diff_tagged(
                    "purged_tenants",
                    &a.purged_tenants,
                    &b.purged_tenants,
                    &pa,
                    &pb,
                )
            })
            .or_else(|| diff_tagged("limits", &a.limits, &b.limits, &pa, &pb))
            .or_else(|| {
                if ids {
                    diff_tagged("request_ids", &a.request_ids, &b.request_ids, &pa, &pb)
                } else {
                    None
                }
            })
            .or_else(|| diff_parts(a, b, &pa, &pb))
            .or_else(|| {
                diff_map("timers", &a.timers, &b.timers, |x, y| {
                    x.v == y.v && pa(x.last) == pb(y.last) && pa(x.base) == pb(y.base)
                })
            })
    }
}

fn diff_map<K: Eq + Hash + Debug, V: Debug>(
    name: &str,
    a: &HashMap<K, V, FxBuild>,
    b: &HashMap<K, V, FxBuild>,
    same: impl Fn(&V, &V) -> bool,
) -> Option<String> {
    for (k, va) in a {
        match b.get(k) {
            None => return Some(format!("{name}: {k:?} only in the kept overlay ({va:?})")),
            Some(vb) if !same(va, vb) => {
                return Some(format!("{name}: {k:?}: kept {va:?} vs rebuilt {vb:?}"))
            }
            Some(_) => {}
        }
    }
    b.iter()
        .find(|(k, _)| !a.contains_key(*k))
        .map(|(k, vb)| format!("{name}: {k:?} only in the rebuilt overlay ({vb:?})"))
}

fn diff_tagged<K: Eq + Hash + Debug, V: PartialEq + Debug>(
    name: &str,
    a: &HashMap<K, Tagged<V>, FxBuild>,
    b: &HashMap<K, Tagged<V>, FxBuild>,
    pa: &dyn Fn(u64) -> Option<usize>,
    pb: &dyn Fn(u64) -> Option<usize>,
) -> Option<String> {
    diff_map(name, a, b, |x, y| x.v == y.v && pa(x.tag) == pb(y.tag))
}

fn diff_parts(
    a: &Overlay,
    b: &Overlay,
    pa: &dyn Fn(u64) -> Option<usize>,
    pb: &dyn Fn(u64) -> Option<usize>,
) -> Option<String> {
    (0..=NEW_SHARD).find_map(|s| diff_part_shard(a.parts.shard(s), b.parts.shard(s), pa, pb))
}

fn diff_part_shard(
    a: &PartsMap,
    b: &PartsMap,
    pa: &dyn Fn(u64) -> Option<usize>,
    pb: &dyn Fn(u64) -> Option<usize>,
) -> Option<String> {
    diff_map("parts", a, b, |x, y| {
        let created = match (&x.created, &y.created) {
            (None, None) => true,
            (Some(cx), Some(cy)) => cx.v == cy.v && pa(cx.tag) == pb(cy.tag),
            _ => false,
        };
        let watermark = match (&x.watermark, &y.watermark) {
            (None, None) => true,
            (Some(wx), Some(wy)) => wx.v == wy.v && pa(wx.tag) == pb(wy.tag),
            _ => false,
        };
        created
            && watermark
            && x.appends.len() == y.appends.len()
            && x.appends.iter().zip(y.appends.iter()).all(|(p, q)| {
                p.base == q.base
                    && p.end == q.end
                    && p.created_at_us == q.created_at_us
                    && p.hashes == q.hashes
                    && pa(p.tag) == pb(q.tag)
            })
    })
}

/// A landed entry, as a landing takes its partition state out: the entry, the
/// tag its folds carry, and whether its partition log was folded (B27).
pub(crate) type Landed = (Arc<Entry>, u64, bool);

/// How [`KeptOverlay::advance_with`] takes the landed entries out of the
/// partition state: here, or on the planning threads.
pub(crate) type UnfoldParts<'a> =
    dyn FnMut(&mut Overlay, &[Landed]) -> Result<(), &'static str> + 'a;

/// The pid whose partition state an effect folded into, or `None`.
fn part_effect_pid(eff: &Effect) -> Option<crate::rsm::effect::Pid> {
    match eff {
        Effect::PartitionCreate { pid, .. }
        | Effect::Append { pid, .. }
        | Effect::Watermark { pid, .. } => Some(*pid),
        _ => None,
    }
}

/// [`Overlay::shrink_idle`] for one shard of the partition state.
fn shrink_shard(parts: &mut PartsMap) {
    if parts.capacity() > 4096 && parts.capacity() > 8 * parts.len() {
        parts.shrink_to(2 * parts.len());
    }
}

/// One effect's share of a landing in its pid's shard. `log`: the entry's
/// appends and watermarks were folded (B27); a create's flag always is.
fn unfold_part_effect(
    parts: &mut PartsMap,
    eff: &Effect,
    tag: u64,
    log: bool,
) -> Result<(), &'static str> {
    if !log && is_partition_state(eff) {
        return Ok(());
    }
    match eff {
        Effect::PartitionCreate { pid, .. } => {
            if let Some(p) = parts.get_mut(pid) {
                match &p.created {
                    Some(c) if c.tag == tag => p.created = None,
                    Some(c) if c.tag < tag => {
                        return Err("a created-in-flight flag outlived its create")
                    }
                    _ => {}
                }
                if p.is_empty() {
                    parts.remove(pid);
                }
            }
        }
        Effect::Append {
            pid, base_offset, ..
        } => {
            let p = parts
                .get_mut(pid)
                .ok_or("a landed append has no overlay partition")?;
            let at = p
                .appends
                .iter()
                .position(|a| a.tag == tag && a.base == *base_offset)
                .ok_or("a landed append is not in the overlay")?;
            p.appends.remove(at);
            if p.is_empty() {
                parts.remove(pid);
            }
        }
        Effect::Watermark { pid, .. } => {
            if let Some(p) = parts.get_mut(pid) {
                match &p.watermark {
                    Some(w) if w.tag == tag => p.watermark = None,
                    Some(w) if w.tag < tag => {
                        return Err("an overlay watermark outlived its entry")
                    }
                    _ => {}
                }
                if p.is_empty() {
                    parts.remove(pid);
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Drop `key` iff its value is still the one `tag` wrote. A value older than
/// `tag` means an earlier landing missed it: the kept overlay is not exact.
fn drop_if_tagged<K: Eq + Hash, V>(
    map: &mut HashMap<K, Tagged<V>, FxBuild>,
    key: &K,
    tag: u64,
) -> Result<(), &'static str> {
    match map.get(key) {
        Some(t) if t.tag == tag => {
            map.remove(key);
            Ok(())
        }
        Some(t) if t.tag < tag => Err("an overlay value outlived the entry that wrote it"),
        // Overwritten by a later entry, or already taken out by an earlier
        // effect of this same entry writing the same key.
        _ => Ok(()),
    }
}

impl Overlay {
    /// Give back the room a burst left behind. A rebuilt overlay was sized by
    /// what was in flight; a kept one never shrinks on its own, and a map far
    /// larger than its contents costs memory and every clone of the overlay (a
    /// transaction saves one to restore on refusal). O(len), and only once a
    /// map is eight times too large.
    fn shrink_idle(&mut self) {
        fn shrink<K: Eq + Hash, V>(m: &mut HashMap<K, V, FxBuild>) {
            if m.capacity() > 4096 && m.capacity() > 8 * m.len() {
                m.shrink_to(2 * m.len());
            }
        }
        shrink(&mut self.request_ids);
        shrink(&mut self.kv);
        shrink(&mut self.timers);
        shrink(&mut self.gone);
        shrink(&mut self.imported_parts);
    }

    /// Take out everything entry `e` put in when it was folded under `tag`, but
    /// for its partition state, which [`unfold_parts`] takes out shard by
    /// shard. Timer keys whose value was derived THROUGH `e` go to `refold`.
    fn unfold_catalog(
        &mut self,
        e: &Entry,
        tag: u64,
        refold: &mut HashSet<TimerKey>,
    ) -> Result<(), &'static str> {
        // Entries land between cycles: no savepoint is open, so the small
        // maps change here without their log (`Overlay::maps_log`).
        debug_assert_eq!(self.saves, 0, "an entry landed under an open savepoint");
        for eff in &e.effects {
            self.note_landed(eff);
            match eff {
                Effect::QueueUpsert { tenant, queue, .. } => {
                    drop_if_tagged(&mut self.queues, &(tenant.clone(), queue.clone()), tag)?;
                }
                // What the fold swept (the names, the groups) needs nothing
                // back: committed state has swept them too once this lands.
                Effect::QueueDelete { tenant, queue } => {
                    let key = (tenant.clone(), queue.clone());
                    drop_if_tagged(&mut self.queues, &key, tag)?;
                    drop_if_tagged(&mut self.dropped_queues, &key, tag)?;
                }
                Effect::TenantPurge { tenant } => {
                    drop_if_tagged(&mut self.purged_tenants, tenant, tag)?;
                }
                Effect::FlagSet { .. } | Effect::QuotaSet { .. } => {
                    if let Some(limit) = Limit::of_effect(eff) {
                        drop_if_tagged(&mut self.limits, &limit.key(), tag)?;
                    }
                }
                Effect::GarbageAdd {
                    pids,
                    scope: GarbageScope::Queue | GarbageScope::Tenant,
                    ..
                } => {
                    for pid in pids {
                        drop_if_tagged(&mut self.gone, pid, tag)?;
                    }
                }
                Effect::PartitionDelete { pid } => {
                    drop_if_tagged(&mut self.gone, pid, tag)?;
                }
                Effect::GroupUpsert {
                    tenant,
                    queue,
                    group,
                    ..
                }
                | Effect::GroupDelete {
                    tenant,
                    queue,
                    group,
                } => {
                    drop_if_tagged(
                        &mut self.groups,
                        &(tenant.clone(), queue.clone(), group.clone()),
                        tag,
                    )?;
                }
                Effect::PartitionCreate {
                    tenant,
                    queue,
                    partition,
                    ..
                } => {
                    drop_if_tagged(
                        &mut self.pids_by_key,
                        &(tenant.clone(), queue.clone(), partition.clone()),
                        tag,
                    )?;
                }
                Effect::KvPut {
                    tenant, ns, key, ..
                }
                | Effect::KvDelete { tenant, ns, key } => {
                    drop_if_tagged(
                        &mut self.kv,
                        &(tenant.clone(), ns.clone(), key.clone()),
                        tag,
                    )?;
                }
                Effect::TimerUpsert {
                    tenant, queue, key, ..
                }
                | Effect::TimerDelete { tenant, queue, key }
                | Effect::TimerBackoff {
                    tenant, queue, key, ..
                } => {
                    let k = (tenant.clone(), queue.clone(), key.clone());
                    match self.timers.get(&k) {
                        Some(s) if s.last == tag => {
                            self.timers.remove(&k);
                            refold.remove(&k);
                        }
                        Some(s) if s.last < tag => {
                            return Err("an overlay timer outlived the entry that wrote it")
                        }
                        // Written later, but derived through this entry (or an
                        // earlier one): re-fold from what is still in flight.
                        Some(s) if s.base <= tag => {
                            refold.insert(k);
                        }
                        _ => {}
                    }
                }
                Effect::ImportRows { rows } => {
                    use crate::rsm::store::{keys, rows as store_rows, Keyspace};
                    for row in rows {
                        let Some(&ks) = Keyspace::ALL.get(row.ks as usize) else {
                            continue;
                        };
                        let key = row.key.as_slice();
                        match ks {
                            Keyspace::Queues => {
                                if let Some((t, at)) = keys::read_name(key, 0) {
                                    if let Some((q, _)) = keys::read_name(key, at) {
                                        drop_if_tagged(&mut self.queues, &(t, q), tag)?;
                                    }
                                }
                            }
                            Keyspace::Groups => {
                                if let Some((t, at)) = keys::read_name(key, 0) {
                                    if let Some((q, at)) = keys::read_name(key, at) {
                                        if let Some((g, _)) = keys::read_name(key, at) {
                                            drop_if_tagged(&mut self.groups, &(t, q, g), tag)?;
                                        }
                                    }
                                }
                            }
                            Keyspace::Partitions => {
                                if let Some(pid) = keys::pid_of(key) {
                                    match row
                                        .value
                                        .as_deref()
                                        .and_then(|b| store_rows::partition_decode(b).ok())
                                    {
                                        Some(p) => {
                                            drop_if_tagged(
                                                &mut self.pids_by_key,
                                                &(p.tenant, p.queue, p.partition),
                                                tag,
                                            )?;
                                        }
                                        None => {
                                            drop_if_tagged(&mut self.gone, &pid, tag)?;
                                        }
                                    }
                                    drop_if_tagged(&mut self.imported_parts, &pid, tag)?;
                                }
                            }
                            Keyspace::Kv => {
                                if let Some((t, ns, k)) = keys::kv_parts(key) {
                                    drop_if_tagged(&mut self.kv, &(t, ns, k), tag)?;
                                }
                            }
                            _ => {}
                        }
                    }
                }
                // Partition state: `unfold_parts` takes it out.
                Effect::Append { .. } | Effect::Watermark { .. } => {}
                // A maximum over the entries kept (`KeptEntry::kv_hi`).
                Effect::CountersRaise { .. } => {}
                // Not folded (see `fold_effect`): nothing to take out.
                Effect::GarbageAdd {
                    scope: GarbageScope::Group { .. },
                    ..
                }
                | Effect::Noop
                | Effect::CursorSet { .. }
                | Effect::CursorDelete { .. }
                | Effect::DlqInsert { .. }
                | Effect::DlqDelete { .. }
                | Effect::StreamsQueryUpsert { .. }
                | Effect::StreamsStatePut { .. }
                | Effect::StreamsStateDelete { .. }
                | Effect::TraceAppend { .. }
                | Effect::TraceExpire { .. }
                | Effect::EphemeralConfigSet { .. }
                | Effect::EphemeralConfigDelete { .. }
                | Effect::DeleteChunk { .. }
                | Effect::RequestIdsExpire { .. }
                | Effect::ClusterVersionSet { .. }
                | Effect::MembershipNote { .. }
                | Effect::TraceRecord { .. }
                | Effect::TraceTrim { .. }
                | Effect::MoveUnindex { .. }
                | Effect::MoveDrop { .. } => {}
            }
        }
        if !self.record_ids {
            return Ok(());
        }
        for c in &e.commands {
            match self.request_ids.get(&c.request_id) {
                Some(t) if t.tag == tag => {
                    self.request_ids.remove(&c.request_id);
                }
                Some(t) if t.tag < tag => {
                    return Err("an in-flight request id outlived its entry");
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Take the partition state of the landed entries `gone` out of every
    /// shard, on this thread: one pass over each landed entry.
    pub(crate) fn unfold_parts_here(&mut self, gone: &[Landed]) -> Result<(), &'static str> {
        self.unfold_parts_in(gone, !0)
    }

    /// [`Overlay::unfold_parts_here`] for the shards of `mask` only: a
    /// planning thread takes the landed entries out of the shards it owns,
    /// before it plans in them. One pass over each landed entry's effects
    /// (a few a command), the work only for its own.
    pub(crate) fn unfold_parts_in(
        &mut self,
        gone: &[Landed],
        mask: super::ShardMask,
    ) -> Result<(), &'static str> {
        for (e, tag, log) in gone {
            for eff in &e.effects {
                if let Some(pid) = part_effect_pid(eff) {
                    let s = self.shard_of(pid);
                    if mask & (1 << s) == 0 {
                        continue;
                    }
                    unfold_part_effect(self.parts.shard_mut(s), eff, *tag, *log)?;
                }
            }
        }
        for s in 0..PART_SHARDS {
            if mask & (1 << s) != 0 {
                shrink_shard(self.parts.shard_mut(s));
            }
        }
        Ok(())
    }

    /// Re-fold the timer `keys` from nothing through `remaining` (the entries
    /// still in flight, in fold order, with their tags) — what a rebuild folds
    /// for them.
    fn refold_timers<'e>(
        &mut self,
        keys: &HashSet<TimerKey>,
        remaining: impl Iterator<Item = (u64, &'e Entry)>,
    ) {
        debug_assert_eq!(self.saves, 0, "timers re-folded under an open savepoint");
        for k in keys {
            self.timers.remove(k);
        }
        for (tag, e) in remaining {
            for eff in &e.effects {
                let (Effect::TimerUpsert {
                    tenant, queue, key, ..
                }
                | Effect::TimerDelete { tenant, queue, key }
                | Effect::TimerBackoff {
                    tenant, queue, key, ..
                }) = eff
                else {
                    continue;
                };
                if keys.contains(&(tenant.clone(), queue.clone(), key.clone())) {
                    self.fold_timer(eff, tag);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rsm::entry::Outcome;

    /// Regression for the Jepsen W32/W5/W18 I18 halt: `MoveOp::Take` raises
    /// `kv_version_next` via `Effect::CountersRaise`. While that entry is still
    /// in flight, both advancing a kept overlay (`KeptEntry::kv_hi`) and
    /// rebuilding from scratch (`Overlay::fold_effect`) must preserve the
    /// raised counter so the next entry stamps the right `kv_version_base`.
    #[test]
    fn counters_raise_in_flight_survives_kept_advance_and_rebuild() {
        let mut take = Entry::new(100, 1, 10);
        take.add_command(
            [1; 16],
            Outcome::Empty,
            vec![
                Effect::KvPut {
                    tenant: "acme".into(),
                    ns: crate::namespaces::CATALOG_KV_NS.into(),
                    key: "ns/billing".into(),
                    value: b"{}".to_vec(),
                    version: 10,
                    expires_at_us: None,
                    created_at_us: 100,
                    updated_at_us: 100,
                },
                Effect::CountersRaise {
                    kv_version_next: 50_000,
                },
            ],
        )
        .expect("valid take entry");
        let take = Arc::new(take);

        let mut kept = KeptOverlay::rebuild(&[], 0, 1, 10);
        let tag = kept.begin_cycle();
        kept.overlay_mut().apply_effects(&take.effects);
        assert_eq!(kept.overlay().next_kv_version, 50_000);
        kept.push_entry(take.clone(), tag).expect("push take");

        let folded = vec![(1u64, take.clone())];
        let kept = kept
            .advance(&folded, 0, 1, 10)
            .expect("advance while take is in flight");
        assert_eq!(
            kept.overlay().next_kv_version,
            50_000,
            "KeptEntry::kv_hi must include CountersRaise while Take is in flight"
        );

        let rebuilt = KeptOverlay::rebuild(&folded, 0, 1, 10);
        assert_eq!(
            rebuilt.overlay().next_kv_version,
            50_000,
            "Overlay::fold_effect must include CountersRaise on rebuild"
        );
        assert_eq!(kept.diff(&rebuilt), None);

        // Once Take lands in the store, meta::KV_VERSION_NEXT is 50_000.
        let landed = kept
            .advance(&folded, 1, 1, 50_000)
            .expect("advance after take lands");
        assert_eq!(landed.overlay().next_kv_version, 50_000);
    }
}
