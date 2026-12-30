//! Moves of namespaces between sub-clusters (`PLAN_GROUPS_AND_MOVES.md`,
//! parts 3 and 4): what the groups of a move keep, what they say to each
//! other, and the walks a copy and a compare make.
//!
//! # One owner
//!
//! A sub-cluster keeps, per namespace it knows, one OWNER ROW: the catalog
//! row `ns/<namespace>` of the tenant's `queen-catalog`, which the namespaces
//! of phase 1 already wrote as a placement ([`crate::namespaces::PlacementRow`])
//! and which a move extends with a state ([`OwnerRow`]):
//!
//! - no state, or `active`, and the row names this group: the namespace is
//!   active here (no row at all: the tenant's default group owns it, as it
//!   always did);
//! - `arriving`: a move copies it in; nothing serves it, the copy writes it;
//! - `frozen`: a move is about to give it away; reads work, writes wait;
//! - `moved`: given away, to the group the row names; a write is refused and
//!   told where to go. The rows stay until the keep time ends.
//!
//! The row changes only by a command of the owner's own log, so there is no
//! moment with two owners: the source's `moved` record IS the decision, and
//! the target becomes active only once it has read that record. No clock of
//! one node is compared with another's.
//!
//! # The guard
//!
//! A group accepts no write to a namespace that is not active there. The
//! list of such namespaces is one group flag ([`MOVING_FLAG`]), written in the
//! same command as each owner row it lists, so every member knows it from the
//! applied state, and a leader from the moment it plans the change
//! ([`OwnerStates`]). While the list is empty the guard costs one atomic load.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::namespaces::GroupPlace;
use crate::obs::panic_policy::{LockExt, RwLockExt};
use crate::rsm::effect::{ImportedRow, Pid};
use crate::rsm::owner::{self, NsKey};
use crate::rsm::store::keys::{self, CounterScope};
use crate::rsm::store::{rows, Keyspace, Reads, Result as StoreResult, StoreError, TypedReads};

/// The prefix of the group flags that list the namespaces whose owner row is
/// not plainly active here: one flag a namespace, `moving/<tenant>␟<namespace>`,
/// whose value is its state (empty: listed no more). One flag each, so two
/// moves planned in one cycle never write the same row.
pub const MOVING_FLAG: &str = "moving/";

/// The flag of namespace `k` ([`MOVING_FLAG`]).
pub fn moving_flag(k: &NsKey) -> String {
    format!("{MOVING_FLAG}{}\u{1f}{}", k.tenant, k.namespace)
}

/// The namespace a [`moving_flag`] names, or `None` for another flag.
pub fn moving_flag_key(name: &str) -> Option<NsKey> {
    let rest = name.strip_prefix(MOVING_FLAG)?;
    let (tenant, namespace) = rest.split_once('\u{1f}')?;
    Some(NsKey::new(tenant, namespace))
}

/// A [`moving_flag`]'s value for `state` (`None`: listed no more).
pub fn moving_flag_value(state: Option<OwnerState>) -> Vec<u8> {
    match state {
        Some(s) => serde_json::to_vec(&s).expect("a state is JSON"),
        None => Vec::new(),
    }
}

/// The state a [`moving_flag`]'s value holds.
pub fn moving_flag_state(v: &[u8]) -> Option<OwnerState> {
    if v.is_empty() {
        return None;
    }
    serde_json::from_slice(v).ok()
}

/// Every listed namespace of a store, with its state: read when a group
/// opens.
pub fn listed_in<R: Reads + ?Sized>(r: &R) -> StoreResult<Vec<(NsKey, OwnerState)>> {
    let mut out = Vec::new();
    r.scan_raw(
        Keyspace::Flags,
        &[],
        MOVING_FLAG.as_bytes(),
        usize::MAX,
        &mut |k, v| {
            if let Some((name, _)) = keys::read_name(k, 0) {
                if let (Some(key), Some(state)) = (moving_flag_key(&name), moving_flag_state(v)) {
                    out.push((key, state));
                }
            }
            true
        },
    )?;
    Ok(out)
}

/// Every namespace that lives in group `me` under a row of its own (a tenant's
/// home, namespace "", among them), with that row; a frozen one too, which
/// still lives here. One that arrives is listed as well: it lives here once
/// its source has given it away, which that group says. Of each tenant's KV
/// rows its `ns/` ones alone are read, the others are passed over.
pub fn living_in<R: Reads + ?Sized>(r: &R, me: usize) -> StoreResult<Vec<(NsKey, OwnerRow)>> {
    let mut out = Vec::new();
    let mut from: Vec<u8> = Vec::new();
    loop {
        let mut next = None;
        r.scan_raw(Keyspace::Kv, &from, &[], 1, &mut |k, _| {
            next = Some(keys::read_name(k, 0));
            false
        })?;
        let tenant = match next {
            None => return Ok(out),
            Some(Some((tenant, _))) => tenant,
            Some(None) => return Err(StoreError::corrupt(Keyspace::Kv, "kv key")),
        };
        r.scan_kv(
            &tenant,
            crate::namespaces::CATALOG_KV_NS,
            "ns/",
            None,
            usize::MAX,
            &mut |key, row| {
                let row = serde_json::from_slice(&row.value)
                    .ok()
                    .and_then(|v: serde_json::Value| OwnerRow::from_json(&v))
                    .filter(|o: &OwnerRow| {
                        matches!(
                            o.here(me),
                            Here::Active | Here::Frozen { .. } | Here::Arriving { .. }
                        )
                    });
                if let (Some(ns), Some(row)) = (key.strip_prefix("ns/"), row) {
                    out.push((NsKey::new(&tenant, ns), row));
                }
                true
            },
        )?;
        // Past every row of the tenant: its prefix ends with a name's
        // terminator, 00 00, and no key of it is above 00 01.
        from = keys::kv_tenant_prefix(&tenant);
        if let Some(last) = from.last_mut() {
            *last = 0x01;
        }
    }
}

/// The keyspaces of a namespace's rows whose keys begin with the tenant's name.
/// A tenant that has nothing in them has nothing in the others: a partition is
/// of a queue, and a cursor, a counter or a stream's state is of a partition.
const BY_TENANT: [Keyspace; 7] = [
    Keyspace::Queues,
    Keyspace::Groups,
    Keyspace::Dlq,
    Keyspace::Kv,
    Keyspace::Timers,
    Keyspace::StreamsQueries,
    Keyspace::EphConfig,
];

/// What lives in the group of `place`, by tenant and namespace: every namespace
/// with a row of its own here ([`living_in`]), and the home (`""`) of each
/// tenant that has something here and no row of its home. Such a home is here
/// by rule ([`GroupPlace::default_group`]): it never moved, and no row of the
/// cluster's catalog says where it is. A home that moved away has its row here,
/// which names another group: what is left of it is a copy, and does not count.
///
/// Of each tenant one row a keyspace is read, whatever it holds.
pub fn still_here<R: Reads + ?Sized>(r: &R, place: &GroupPlace) -> StoreResult<Vec<NsKey>> {
    let living = living_in(r, place.group)?;
    let mut out: Vec<NsKey> = living.into_iter().map(|(k, _)| k).collect();
    // By rule no tenant's home is in a namespace group.
    if place.is_namespace_group() {
        return Ok(out);
    }
    let home = crate::namespaces::DEFAULT;
    let mut from: Vec<u8> = Vec::new();
    loop {
        let mut next: Option<String> = None;
        for ks in BY_TENANT {
            if let Some(t) = first_tenant(r, ks, &from)? {
                if next.as_ref().is_none_or(|n| t < *n) {
                    next = Some(t);
                }
            }
        }
        let Some(tenant) = next else {
            out.sort();
            return Ok(out);
        };
        if place.default_group(&tenant) == place.group
            && crate::rsm::planner::catalog::owner_row_committed(r, &tenant, home)?.is_none()
        {
            out.push(NsKey::new(&tenant, home));
        }
        from = past(keys::queues_prefix(&tenant));
    }
}

/// The tenant of the first row of `ks` at key `from` or after it. The rows of
/// [`Keyspace::Kv`] that are the group's own ([`owner::kv_owner`]) are passed
/// over: its parts of steps across namespaces, and the operator's probe.
fn first_tenant<R: Reads + ?Sized>(
    r: &R,
    ks: Keyspace,
    from: &[u8],
) -> StoreResult<Option<String>> {
    let mut from = from.to_vec();
    loop {
        let mut key: Option<Vec<u8>> = None;
        r.scan_raw(ks, &from, &[], 1, &mut |k, _| {
            key = Some(k.to_vec());
            false
        })?;
        let Some(key) = key else {
            return Ok(None);
        };
        let bad = || StoreError::corrupt(ks, "a key that does not name its tenant");
        let (tenant, at) = keys::read_name(&key, 0).ok_or_else(bad)?;
        if ks != Keyspace::Kv {
            return Ok(Some(tenant));
        }
        let (kv_ns, _) = keys::read_name(&key, at).ok_or_else(bad)?;
        let of_the_group = kv_ns == crate::namespaces::CROSS_KV_NS
            || crate::namespaces::is_probe_kv(&tenant, &kv_ns);
        if !of_the_group {
            return Ok(Some(tenant));
        }
        from = past(keys::kv_ns_prefix(&tenant, &kv_ns));
    }
}

/// The first key after all those that begin with `prefix`. It ends with a
/// name's terminator, 00 00, and no key of it is above 00 01.
pub(crate) fn past(mut prefix: Vec<u8>) -> Vec<u8> {
    if let Some(last) = prefix.last_mut() {
        *last = 0x01;
    }
    prefix
}

/// The namespaces whose rows sleep in this group: a copy not yet taken
/// (`arriving`) or the copy kept after a give-away (`moved`). A frozen one is
/// still this group's: reads of it work.
pub fn sleeping<R: Reads + ?Sized>(r: &R) -> StoreResult<HashSet<NsKey>> {
    Ok(listed_in(r)?
        .into_iter()
        .filter(|(_, s)| matches!(s, OwnerState::Arriving | OwnerState::Moved))
        .map(|(k, _)| k)
        .collect())
}

/// Every queue of `tenant` this group serves, as `scan_queues` gives them,
/// without the queues of a namespace whose rows sleep here: a list joined
/// from every group shows a moved namespace once, from its owner. One probe
/// of the flags when nothing moves.
pub fn scan_awake_queues<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    limit: usize,
    cb: &mut dyn FnMut(&str, crate::rsm::effect::QueueConfig) -> bool,
) -> StoreResult<usize> {
    let asleep = Asleep::of(r, tenant)?;
    if asleep.nothing() {
        return r.scan_queues(tenant, limit, cb);
    }
    r.scan_queues(tenant, limit, &mut |q, cfg| {
        asleep.has(owner::namespace_of_config(&cfg)) || cb(q, cfg)
    })
}

/// The queues of `tenant` whose rows sleep here: what a list of rows that
/// carry a queue's name leaves out. Empty, and one probe of the flags, when
/// nothing moves.
pub fn sleeping_queues<R: Reads + ?Sized>(r: &R, tenant: &str) -> StoreResult<HashSet<String>> {
    let mut out = HashSet::new();
    let asleep = Asleep::of(r, tenant)?;
    if !asleep.nothing() {
        r.scan_queues(tenant, usize::MAX, &mut |q, cfg| {
            if asleep.has(owner::namespace_of_config(&cfg)) {
                out.insert(q.to_string());
            }
            true
        })?;
    }
    Ok(out)
}

/// Whether the rows of queue `queue` of `tenant` sleep here.
pub fn queue_sleeps<R: Reads + ?Sized>(r: &R, tenant: &str, queue: &str) -> StoreResult<bool> {
    let asleep = Asleep::of(r, tenant)?;
    Ok(!asleep.nothing()
        && r.queue(tenant, queue)?
            .is_some_and(|cfg| asleep.has(owner::namespace_of_config(&cfg))))
}

/// The namespaces of one tenant whose rows sleep in this group
/// ([`sleeping`]). A namespace with no placement of its own (a label alone)
/// sleeps with the tenant's home.
pub struct Asleep {
    listed: HashSet<String>,
    /// The namespaces with a placement of their own, while the home sleeps.
    placed: Option<HashSet<String>>,
}

impl Asleep {
    pub fn of<R: Reads + ?Sized>(r: &R, tenant: &str) -> StoreResult<Asleep> {
        let listed: HashSet<String> = sleeping(r)?
            .into_iter()
            .filter(|k| k.tenant == tenant)
            .map(|k| k.namespace)
            .collect();
        let placed = match listed.contains("") {
            true => Some(owner::placed_namespaces(r, tenant)?),
            false => None,
        };
        Ok(Asleep { listed, placed })
    }

    pub fn nothing(&self) -> bool {
        self.listed.is_empty()
    }

    pub fn has(&self, ns: &str) -> bool {
        self.listed.contains(ns)
            || self
                .placed
                .as_ref()
                .is_some_and(|placed| owner::is_unplaced(placed, ns))
    }
}

/// How long a sub-cluster keeps the rows of a namespace it gave away, so an
/// undo can bring them back (`QUEEN_MOVE_KEEP_S`, default an hour).
pub fn keep_seconds() -> u64 {
    crate::config::env_u64("QUEEN_MOVE_KEEP_S").unwrap_or(3600)
}

/// The longest a namespace may stay frozen before its source calls the move
/// off (`QUEEN_MOVE_FREEZE_MAX_MS`, default 10 s).
pub fn freeze_max_ms() -> u64 {
    crate::config::env_u64("QUEEN_MOVE_FREEZE_MAX_MS").unwrap_or(10_000)
}

/// How far apart the clocks of two sub-clusters may be
/// (`QUEEN_RAFT_MAX_CLOCK_SKEW_MS`, default 500), in µs.
pub fn max_skew_us() -> i64 {
    let ms = crate::config::env_u64("QUEEN_RAFT_MAX_CLOCK_SKEW_MS").unwrap_or(500);
    i64::try_from(ms).unwrap_or(i64::MAX).saturating_mul(1000)
}

/// How long a move waits to freeze while steps across namespaces are open
/// on its namespace (`QUEEN_MOVE_STEPS_WAIT_MS`, default 30 s): each part
/// finishes in milliseconds unless its router died, when the resolver
/// finishes it after its deadline. Past it the move is called off, nothing
/// frozen.
pub fn steps_wait_ms() -> u64 {
    crate::config::env_u64("QUEEN_MOVE_STEPS_WAIT_MS").unwrap_or(30_000)
}

/// The most bytes of rows or records one copy page carries
/// (`QUEEN_MOVE_PAGE_BYTES`, default 2 MiB): one import command each.
pub fn page_bytes() -> usize {
    crate::config::env_usize("QUEEN_MOVE_PAGE_BYTES").unwrap_or(2 << 20)
}

// ---------------------------------------------------------------------------
// The owner row
// ---------------------------------------------------------------------------

/// A namespace's state in one group, beyond a plain placement.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum OwnerState {
    Active,
    Arriving,
    Frozen,
    Moved,
}

fn one() -> u64 {
    1
}

/// The owner row: a placement row with a state. Every field after `group` is
/// optional, so a placement row of phase 1 reads as an active one.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OwnerRow {
    /// The group that owns the namespace, as this group knows it.
    pub group: usize,
    /// Raised by every move; a router never replaces a version by an older one.
    #[serde(default = "one")]
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<OwnerState>,
    #[serde(default, rename = "move", skip_serializing_if = "Option::is_none")]
    pub move_id: Option<String>,
    /// While `arriving`: the group that owns it now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<usize>,
    /// While `frozen`: the group it is about to go to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<usize>,
    /// While `frozen`: the instant past which the source calls it off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_us: Option<i64>,
    /// Once given away: the KV version counter of the source when it gave the
    /// namespace away; the target raises its own above it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_next: Option<u64>,
    /// While `moved`: until when the rows are kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_until_us: Option<i64>,
    /// While `arriving`: the copy is whole, and takes nothing more
    /// ([`MoveOp::Close`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub closed: bool,
    /// While `arriving`: the whole copy of its rows that comes in, the first
    /// being 1 ([`MoveOp::Clear`]). 0: none yet.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub copy: u32,
    /// While `arriving`: the move whose kept copy this group takes back
    /// ([`MoveOp::TakeBack`]). The rows are here already: nothing is copied,
    /// and nothing of them is dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undoes: Option<String>,
    /// While `moved`, and while `arriving` in a move that was called off: the
    /// rows are being deleted. What is left of the copy is not whole, and
    /// nobody takes it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cleaning: bool,
    /// The positions of the namespace's feed in this group. None: a position is
    /// the log entry's own number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feed: Option<FeedNumbers>,
}

/// How the feed of a namespace numbers its positions in one group
/// (`facade/real/phase2/feed.rs`).
///
/// A position is a place in the log of one raft group, and a reader keeps it
/// while the namespace moves. So the numbers go on from group to group: those
/// of the target begin above every one the source gave. A position below them
/// is of the source, which reads on from the copy it keeps, in the order of
/// its log. At the end of it the source answers [`FeedEnd::position`], and the
/// target goes on from there with what was pushed after the move.
///
/// Those of a namespace that was placed in another group than its tenant's home,
/// or moved there, begin at [`crate::namespaces::feed_floor`] or above. A reader
/// can hold a position of the home's log from before the namespace had a row: it
/// waited for a queue that was not made yet. Until 2026-12-30 it was taken for a
/// place in the log of the group that the queue was then made in, and passed the
/// queue's messages over. One that gets a row of its own in the home goes on by
/// the home's numbers.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct FeedNumbers {
    /// Entry `seq` of this group's log is position `start + seq`.
    pub start: u64,
    /// The first entry after the ones that brought the copy.
    pub first: u64,
    /// The group that gave the positions below `start`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<usize>,
    /// Taken back from a lost group: the positions this one gave before.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub back: Option<FeedBack>,
    /// Once given away.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<FeedEnd>,
}

/// The positions a group gave of a namespace before it gave it to a group that
/// was then lost: entry `seq` of the same log was `start + seq` then, and `end`
/// was above them all. The lost group gave the ones after `end`.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FeedBack {
    pub start: u64,
    pub end: u64,
    /// The first entry after it was taken back.
    pub first: u64,
}

/// Where the positions that a group gave of a namespace end.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FeedEnd {
    /// Above every position the group gave: "all read here".
    pub position: u64,
    /// The group's clock when it gave the namespace away (µs).
    pub at_us: i64,
}

/// How far above the last entry a planner knows as applied no node of its
/// group has given a position: the entries in flight are far fewer. A reader
/// that asks for more than this above what its node has applied holds a
/// position of another log, or its node is far behind.
pub const FEED_MARGIN: u64 = 1 << 20;

impl FeedNumbers {
    /// The numbers of a namespace by its own row in this group, or by the
    /// home's when it has none.
    pub fn of(row: Option<&OwnerRow>, home: Option<&OwnerRow>) -> FeedNumbers {
        let row = row.or(home);
        row.and_then(|r| r.feed.clone()).unwrap_or_default()
    }
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// What an owner row means for the group that holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Here {
    Active,
    Arriving {
        from: usize,
    },
    Frozen {
        to: usize,
    },
    Moved {
        to: usize,
    },
    /// A placement that names another group (a namespace placed there by
    /// phase 1): not here, and not a move.
    Elsewhere {
        group: usize,
    },
}

impl OwnerRow {
    pub fn active(group: usize, version: u64) -> OwnerRow {
        OwnerRow {
            group,
            version,
            state: None,
            move_id: None,
            from: None,
            to: None,
            deadline_us: None,
            kv_next: None,
            keep_until_us: None,
            closed: false,
            copy: 0,
            undoes: None,
            cleaning: false,
            feed: None,
        }
    }

    pub fn from_json(v: &serde_json::Value) -> Option<OwnerRow> {
        let row: OwnerRow = serde_json::from_value(v.clone()).ok()?;
        (row.group < crate::namespaces::MAX_GROUPS).then_some(row)
    }

    pub fn to_json(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("an owner row is JSON")
    }

    /// The row as group `me` reads it.
    pub fn here(&self, me: usize) -> Here {
        match self.state {
            Some(OwnerState::Arriving) => Here::Arriving {
                from: self.from.unwrap_or(self.group),
            },
            Some(OwnerState::Frozen) => Here::Frozen {
                to: self.to.unwrap_or(self.group),
            },
            Some(OwnerState::Moved) => Here::Moved { to: self.group },
            Some(OwnerState::Active) | None if self.group == me => Here::Active,
            Some(OwnerState::Active) | None => Here::Elsewhere { group: self.group },
        }
    }

    /// Whether the row is one the guard lists ([`MOVING_FLAG`]).
    pub fn guarded(&self) -> bool {
        matches!(
            self.state,
            Some(OwnerState::Arriving | OwnerState::Frozen | OwnerState::Moved)
        )
    }

    /// Whether the row is that of a kept copy which its group takes back from
    /// a lost one ([`MoveOp::TakeBack`]), and does not serve yet.
    pub fn comes_back(&self) -> bool {
        self.state == Some(OwnerState::Arriving) && self.undoes.is_some()
    }

    /// Whether the group holds the namespace after a restore, until a person
    /// releases it ([`MoveOp::RestoredHold`]). What a running move has frozen
    /// has a deadline.
    pub fn held_after_restore(&self) -> bool {
        self.state == Some(OwnerState::Frozen) && self.deadline_us.is_none()
    }

    /// Whether a tenant's home with this row serves nothing yet, and has a
    /// directory as old as a kept copy or a backup, which is put right first.
    pub fn has_old_directory(&self) -> bool {
        self.comes_back() || self.held_after_restore()
    }
}

// ---------------------------------------------------------------------------
// The list the guard reads
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Sets {
    /// What the applied flags list, with each state: the same on every
    /// member, so apply's backstop reads only this.
    applied: HashMap<NsKey, OwnerState>,
    /// What this node's planner changed since it began to lead: a change it
    /// planned is in force for every command it plans after it, applied or
    /// not.
    planned: HashSet<NsKey>,
    /// What this node's consumption engine stopped serving ahead of a freeze.
    quiesced: HashSet<NsKey>,
    /// The freezes this node's planner holds back for the steps across
    /// namespaces still open on them: until when each refuses new parts.
    sealed: HashMap<NsKey, i64>,
    /// What this node does not serve before the catalog has said that it is
    /// still this group's ([`OwnerStates::set_unconfirmed`]).
    unconfirmed: HashSet<NsKey>,
}

impl Sets {
    /// Whether `k` waits for the catalog. With a tenant's home its other
    /// namespaces wait too: one that no row places goes where the home goes,
    /// and one that this home placed here no other directory names.
    fn waits(&self, k: &NsKey) -> bool {
        !self.unconfirmed.is_empty()
            && (self.unconfirmed.contains(k)
                || self
                    .unconfirmed
                    .contains(&NsKey::new(&k.tenant, crate::namespaces::DEFAULT)))
    }
}

/// One group's namespaces that are not plainly active: the guard's list.
/// A superset is harmless (a command of a listed namespace reads its owner
/// row before it runs); a missing one is not, so the planner adds what it
/// plans at once and only a new leadership clears it.
#[derive(Default)]
pub struct OwnerStates {
    any: AtomicBool,
    /// The restore hold (rule 4): a group started from a restore or a forced
    /// recovery serves no namespace until it has checked the catalog's moves
    /// that name it.
    held: AtomicBool,
    sets: RwLock<Sets>,
    /// How often what is active here may have changed
    /// ([`OwnerStates::changes`]).
    changes: AtomicU64,
    /// Where the leader's fire step goes on, and how many changes it knew of
    /// ([`OwnerStates::fires_from`]).
    fires_from: Mutex<Option<(u64, Vec<u8>)>>,
    /// The backstop's hits in this group since the process began: a metric
    /// that must stay at zero (`queen_namespace_guard_backstop_hits_total`).
    backstop_hits: AtomicU64,
}

impl std::fmt::Debug for OwnerStates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnerStates")
            .field("listed", &self.listed())
            .finish()
    }
}

impl OwnerStates {
    pub fn new() -> OwnerStates {
        OwnerStates::default()
    }

    /// Whether anything is listed: the guard's whole cost when nothing moves.
    #[inline]
    pub fn any(&self) -> bool {
        self.any.load(Ordering::Acquire)
    }

    /// Hold every namespace (the restore hold).
    pub fn hold(&self) {
        self.held.store(true, Ordering::Release);
        self.any.store(true, Ordering::Release);
    }

    /// The restore hold is over.
    pub fn release_hold(&self) {
        self.held.store(false, Ordering::Release);
        let s = self.sets.read_unpoisoned();
        self.refresh_any(&s);
        drop(s);
        self.changed();
    }

    /// Whether the restore hold is on.
    pub fn held(&self) -> bool {
        self.held.load(Ordering::Acquire)
    }

    /// How often what is active here may have changed. A step of the leader
    /// passes over the keys of a namespace that is not active here, and has
    /// to go back for them once this has moved (`planner/due.rs`). It moves
    /// when the planner plans a change of an owner row, which is in force for
    /// all it plans after it, applied or not; and when this node ends its hold
    /// or waits for other namespaces than before, which no row says.
    pub fn changes(&self) -> u64 {
        self.changes.load(Ordering::Acquire)
    }

    /// Something else is active here now: said after the lists say it.
    fn changed(&self) {
        self.changes.fetch_add(1, Ordering::Release);
    }

    /// The leader's fire step has judged every due timer before `key` of the
    /// index, with `changes` changes known.
    pub(crate) fn note_fires_from(&self, changes: u64, key: &[u8]) {
        *self.fires_from.lock_unpoisoned() = Some((changes, key.to_vec()));
    }

    /// The first key of the index of due timers that can be one this group
    /// still has to fire, as its leader's last fire step left it. `None`: the
    /// index has to be read from its front, for no step ran yet, or something
    /// else is active here since.
    pub(crate) fn fires_from(&self) -> Option<Vec<u8>> {
        let from = self.fires_from.lock_unpoisoned();
        let (changes, key) = from.as_ref()?;
        (*changes == self.changes()).then(|| key.clone())
    }

    /// Whether a namespace that lives here waits: all of them under the
    /// restore hold, one the catalog has to confirm, or one that a move froze
    /// and may still give back. Its timers come due here, and do not fire.
    pub(crate) fn any_waits(&self) -> bool {
        self.held()
            || (self.any() && {
                let s = self.sets.read_unpoisoned();
                !s.unconfirmed.is_empty() || s.applied.values().any(|st| *st == OwnerState::Frozen)
            })
    }

    /// The backstop refused an effect: a path skipped the guard.
    pub fn note_backstop_hit(&self) {
        self.backstop_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn backstop_hits(&self) -> u64 {
        self.backstop_hits.load(Ordering::Relaxed)
    }

    fn refresh_any(&self, s: &Sets) {
        self.any.store(
            self.held()
                || !(s.applied.is_empty()
                    && s.planned.is_empty()
                    && s.quiesced.is_empty()
                    && s.unconfirmed.is_empty()),
            Ordering::Release,
        );
    }

    /// From now on this node does not serve the namespaces of `list`, and no
    /// other for this reason: another sub-cluster may have taken them back
    /// while this node was down or cut off, and the catalog says whether one
    /// did ([`crate::rsm::catalog::TakeBackRow`]). Every other member judges
    /// for itself, so nothing that apply decides may read it.
    pub fn set_unconfirmed(&self, list: impl IntoIterator<Item = NsKey>) {
        let list: HashSet<NsKey> = list.into_iter().collect();
        let mut s = self.sets.write_unpoisoned();
        if s.unconfirmed == list {
            return;
        }
        s.unconfirmed = list;
        self.refresh_any(&s);
        drop(s);
        self.changed();
    }

    /// Whether this node waits for the catalog before it serves `k`, by its
    /// own entry of the list or by its tenant's home's.
    pub fn unconfirmed(&self, k: &NsKey) -> bool {
        self.any() && self.sets.read_unpoisoned().waits(k)
    }

    /// Whether this node waits for the catalog before it serves something.
    pub fn any_unconfirmed(&self) -> bool {
        self.any() && !self.sets.read_unpoisoned().unconfirmed.is_empty()
    }

    /// Whether this node waits for the catalog before it serves something of
    /// `tenant`.
    pub fn unconfirmed_of(&self, tenant: &str) -> bool {
        self.any() && {
            let s = self.sets.read_unpoisoned();
            s.unconfirmed.iter().any(|k| k.tenant == tenant)
        }
    }

    /// Whether namespace `k` may be not active here.
    pub fn might(&self, k: &NsKey) -> bool {
        if !self.any() {
            return false;
        }
        if self.held() {
            return true;
        }
        let s = self.sets.read_unpoisoned();
        s.applied.contains_key(k) || s.planned.contains(k) || s.quiesced.contains(k) || s.waits(k)
    }

    /// Whether some namespace of `tenant` may be not active here.
    pub fn might_tenant(&self, tenant: &str) -> bool {
        if self.held() {
            return true;
        }
        if !self.any() {
            return false;
        }
        let s = self.sets.read_unpoisoned();
        s.applied.keys().any(|k| k.tenant == tenant)
            || s.planned
                .iter()
                .chain(s.quiesced.iter())
                .chain(s.unconfirmed.iter())
                .any(|k| k.tenant == tenant)
    }

    /// Whether this node's engine stopped serving `k`.
    pub fn quiesced(&self, k: &NsKey) -> bool {
        self.any() && self.sets.read_unpoisoned().quiesced.contains(k)
    }

    /// The applied flags' list (the open of a group).
    pub fn set_applied(&self, list: Vec<(NsKey, OwnerState)>) {
        let mut s = self.sets.write_unpoisoned();
        s.applied = list.into_iter().collect();
        self.refresh_any(&s);
    }

    /// One applied flag (apply).
    pub fn apply_flag(&self, k: NsKey, state: Option<OwnerState>) {
        let mut s = self.sets.write_unpoisoned();
        match state {
            Some(st) => {
                s.applied.insert(k, st);
            }
            None => {
                s.applied.remove(&k);
            }
        }
        self.refresh_any(&s);
    }

    /// The applied state of `k`, when its flag lists it: what apply's
    /// backstop judges by (the same on every member).
    pub fn applied_state(&self, k: &NsKey) -> Option<OwnerState> {
        if !self.any() {
            return None;
        }
        self.sets.read_unpoisoned().applied.get(k).copied()
    }

    /// Whether any flag is applied (apply's backstop runs only then).
    pub fn any_applied(&self) -> bool {
        self.any() && !self.sets.read_unpoisoned().applied.is_empty()
    }

    /// How many namespaces are in each state that is not active here
    /// (metrics: `queen_namespaces_not_active`).
    pub fn counts(&self) -> [(OwnerState, u64); 3] {
        let mut c = [
            (OwnerState::Arriving, 0u64),
            (OwnerState::Frozen, 0),
            (OwnerState::Moved, 0),
        ];
        if self.any() {
            for st in self.sets.read_unpoisoned().applied.values() {
                if let Some(e) = c.iter_mut().find(|(s, _)| s == st) {
                    e.1 += 1;
                }
            }
        }
        c
    }

    /// Every namespace of `tenant` the applied flags list.
    pub fn applied_of_tenant(&self, tenant: &str) -> Vec<(NsKey, OwnerState)> {
        if !self.any() {
            return Vec::new();
        }
        self.sets
            .read_unpoisoned()
            .applied
            .iter()
            .filter(|(k, _)| k.tenant == tenant)
            .map(|(k, s)| (k.clone(), *s))
            .collect()
    }

    /// Every namespace of `tenant` that may not be active here (applied flags,
    /// planned changes still in flight, quiesced namespaces, or those the
    /// catalog has to confirm).
    pub fn might_keys_of_tenant(&self, tenant: &str) -> Vec<NsKey> {
        if !self.any() {
            return Vec::new();
        }
        let s = self.sets.read_unpoisoned();
        let mut out: std::collections::BTreeSet<NsKey> = std::collections::BTreeSet::new();
        for k in s
            .applied
            .keys()
            .chain(s.planned.iter())
            .chain(s.quiesced.iter())
            .chain(s.unconfirmed.iter())
        {
            if k.tenant == tenant {
                out.insert(k.clone());
            }
        }
        out.into_iter().collect()
    }

    /// A change the planner just planned.
    pub fn add_planned(&self, k: NsKey) {
        let mut s = self.sets.write_unpoisoned();
        s.planned.insert(k);
        self.refresh_any(&s);
        drop(s);
        self.changed();
    }

    /// A new leadership: what an older one planned is either applied (and in
    /// the applied list) or gone.
    pub fn clear_planned(&self) {
        let mut s = self.sets.write_unpoisoned();
        s.planned.clear();
        s.quiesced.clear();
        s.sealed.clear();
        self.refresh_any(&s);
        drop(s);
        *self.fires_from.lock_unpoisoned() = None;
    }

    /// A freeze of `k` that waits for the steps across namespaces open on it
    /// (`crate::rsm::planner::moving`): new parts of `k` are refused until
    /// `until_us`, so the wait ends. Leader-only, like the planned list: a
    /// new leader's first refused freeze seals again.
    pub fn seal(&self, k: NsKey, until_us: i64) {
        self.sets.write_unpoisoned().sealed.insert(k, until_us);
    }

    /// Whether a freeze of `k` waits at `now_us` ([`OwnerStates::seal`]).
    pub fn sealed(&self, k: &NsKey, now_us: i64) -> bool {
        self.sets
            .read_unpoisoned()
            .sealed
            .get(k)
            .is_some_and(|until| *until > now_us)
    }

    pub fn quiesce(&self, k: NsKey) {
        let mut s = self.sets.write_unpoisoned();
        s.quiesced.insert(k);
        self.refresh_any(&s);
    }

    pub fn unquiesce(&self, k: &NsKey) {
        let mut s = self.sets.write_unpoisoned();
        s.quiesced.remove(k);
        self.refresh_any(&s);
    }

    /// Every listed namespace (tests and the status view).
    pub fn listed(&self) -> Vec<NsKey> {
        let s = self.sets.read_unpoisoned();
        let mut v: Vec<NsKey> = s
            .applied
            .keys()
            .chain(s.planned.iter())
            .chain(s.quiesced.iter())
            .chain(s.unconfirmed.iter())
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        v.sort();
        v
    }
}

/// The namespace whose state judges what a group has of namespace `k`, and
/// that state: `k`'s own, or its tenant's home's (namespace "") when no row
/// places `k`, which then goes where the home goes. `None` when neither is
/// listed by `state_of`. `placed` says whether a row places a namespace.
pub(crate) fn judged_by(
    k: NsKey,
    state_of: impl Fn(&NsKey) -> Option<OwnerState>,
    placed: impl FnOnce(&NsKey) -> bool,
) -> Option<(NsKey, OwnerState)> {
    if let Some(state) = state_of(&k) {
        return Some((k, state));
    }
    let home = NsKey::new(&k.tenant, crate::namespaces::DEFAULT);
    if k == home {
        return None;
    }
    let state = state_of(&home)?;
    (!placed(&k)).then_some((home, state))
}

// ---------------------------------------------------------------------------
// What the groups of a move say to each other
// ---------------------------------------------------------------------------

/// One move, as every command of it names it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct MoveSpec {
    pub id: String,
    pub tenant: String,
    pub namespace: String,
    pub from: usize,
    pub to: usize,
    /// The placement version the target takes the namespace at.
    pub version: u64,
}

impl MoveSpec {
    pub fn key(&self) -> NsKey {
        NsKey::new(&self.tenant, &self.namespace)
    }
}

/// How far above its own version of a namespace a group takes it back from a
/// lost one ([`MoveOp::TakeBack`]). Each move raises the version by one, and
/// nobody can ask the lost group how often it did since.
pub const TAKE_BACK_AHEAD: u64 = 1 << 20;

/// One message record a move copies: an `Append` as the source logged it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ImportAppend {
    pub pid: Pid,
    pub bucket: u16,
    pub base_offset: u64,
    pub count: u32,
    pub created_at_us: i64,
    #[serde(with = "serde_bytes")]
    pub hashes: Vec<u8>,
    #[serde(with = "serde_bytes")]
    pub blob: Vec<u8>,
}

/// A row as it travels: [`ImportedRow`] with its bytes as bytes.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct WireRow {
    pub ks: u8,
    #[serde(with = "serde_bytes")]
    pub key: Vec<u8>,
    pub value: Option<serde_bytes::ByteBuf>,
}

impl From<WireRow> for ImportedRow {
    fn from(w: WireRow) -> ImportedRow {
        ImportedRow {
            ks: w.ks,
            key: w.key,
            value: w.value.map(serde_bytes::ByteBuf::into_vec),
        }
    }
}

impl From<ImportedRow> for WireRow {
    fn from(r: ImportedRow) -> WireRow {
        WireRow {
            ks: r.ks,
            key: r.key,
            value: r.value.map(serde_bytes::ByteBuf::from),
        }
    }
}

/// Where a walk over a namespace's rows stopped ([`walk_rows`]).
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct RowCursor {
    /// 0: queue by queue; 1: the rest (stream queries, KV, discovery groups);
    /// 2: done.
    pub phase: u8,
    /// Phase 0: the queue being walked.
    pub queue: String,
    /// The job within the queue (phase 0) or within the rest (phase 1).
    pub job: u32,
    /// The last key emitted by that job; empty: the job has not started.
    #[serde(with = "serde_bytes")]
    pub key: Vec<u8>,
}

/// One partition of a namespace, as the source holds it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PartInfo {
    pub pid: Pid,
    pub queue: String,
    pub partition: String,
    pub log_start: u64,
    pub last_offset: i64,
}

/// What a source says of a namespace before a move.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Survey {
    pub queues: Vec<String>,
    pub partitions: Vec<PartInfo>,
    /// Rows and their bytes (keys and values).
    pub rows: u64,
    pub row_bytes: u64,
    /// The queues outside the namespace a route of it names: a move that
    /// would part them is refused.
    pub outside_routes: Vec<String>,
    /// The planner's clock of the group that answered (µs).
    pub now_us: i64,
    pub cluster_version: u32,
    /// Whether partitions of the namespace are being deleted.
    pub deleting: bool,
    /// The owner row, when there is one.
    #[serde(with = "owner_json_opt")]
    pub owner: Option<OwnerRow>,
    pub applied_index: u64,
    /// The aliases that give the namespace KV namespaces or lock names
    /// (`(kind, name)`, part 5): they go with it, before any row.
    pub aliases: Vec<(String, String)>,
}

/// Per keyspace, a count and a digest of every row of a namespace.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct Digest {
    pub per_keyspace: Vec<(u8, u64, u64)>,
}

/// A move's call to one group.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum MoveReq {
    /// Source: the namespace's queues, partitions, size and routes.
    Survey {
        tenant: String,
        namespace: String,
        at_least: u64,
    },
    /// Source: rows from `cursor`, at most `max_bytes` of them, as the
    /// target holds them after `cut` ([`Cut`]).
    Rows {
        tenant: String,
        namespace: String,
        cursor: RowCursor,
        max_bytes: usize,
        at_least: u64,
        cut: Vec<(Pid, u64)>,
    },
    /// Source: message records of one partition from `from`, up to
    /// `upto` (inclusive), at most `max_bytes` of them.
    Records {
        tenant: String,
        queue: String,
        pid: Pid,
        from: u64,
        upto: u64,
        max_bytes: usize,
        at_least: u64,
    },
    /// Either side: the digest of the namespace's rows, as the target holds
    /// them after `cut` (the target's own rows are already cut: none).
    Digest {
        tenant: String,
        namespace: String,
        at_least: u64,
        cut: Vec<(Pid, u64)>,
    },
    /// A command of the move (`planner/moving.rs`).
    Write(MoveOp),
    /// Either side: the namespace's owner row as committed.
    Owner { tenant: String, namespace: String },
    /// Either side: every namespace that is not active here, with its row.
    Listed,
    /// Source, its leader: follow the namespace's changes from now on, for
    /// whole copy number `copy` of this move (part 4b).
    Follow {
        tenant: String,
        namespace: String,
        move_id: String,
        copy: u32,
    },
    /// Source, the node that follows: up to `max_rows` rows changed since the
    /// last call, as they are now. `partitions`: every partition row of the
    /// namespace too (the last pass). `got`: the last answer that arrived
    /// ([`MoveOut::Changes`]), 0 for none; the source gives again what is in
    /// one that did not.
    Changes {
        tenant: String,
        namespace: String,
        move_id: String,
        max_rows: usize,
        partitions: bool,
        cut: Vec<(Pid, u64)>,
        got: u64,
    },
    /// Source: stop following.
    Unfollow { move_id: String },
    /// Source: for a move that copies only what consumers still need, the
    /// first offset of each partition the target needs ([`floors`]).
    Floors { tenant: String, namespace: String },
    /// Any group: every namespace that lives here under a row of its own, or
    /// arrives here ([`living_in`]), with its row ([`MoveOut::Listed`]). Asked
    /// for a tenant's home that was restored: its directory is as old as its
    /// backup.
    Living,
    /// Any group, for the same reason: what the directory has to say of
    /// `namespaces`, by the rows this group has of them ([`names_in`]): the
    /// page after key `after` (empty: the first), of at most `limit` rows
    /// looked at. Refused when one of the namespaces is not here.
    Names {
        tenant: String,
        namespaces: Vec<String>,
        after: String,
        limit: usize,
    },
    /// The tenant's home, restored and not checked yet, or one that does not
    /// serve yet ([`OwnerRow::has_old_directory`]): at most `limit` rows of its
    /// directory after key `after` (empty: the first) ([`directory_in`]).
    Directory {
        tenant: String,
        after: String,
        limit: usize,
    },
    /// Any group, asked for `group`, which was restored: every namespace that
    /// a directory here places in it, a tenant's home left out, with the row
    /// that says so ([`MoveOut::Listed`]). A namespace can have been placed
    /// there after the backup, and no move tells that. The rows of moves are
    /// left out: the catalog's register of moves tells those.
    PlacedIn { group: usize },
    /// Any group, before its sub-cluster is retired and its disks go: what
    /// lives here ([`still_here`]), the `first` ones by name.
    StillHere { first: usize },
}

/// A row of a tenant's directory (`queen-catalog`), in the tenant's home.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DirectoryRow {
    pub key: String,
    /// Its JSON text.
    pub value: String,
    pub version: u64,
    /// Written less than [`MAKING_US`] ago under an earlier leader of the
    /// group: that one may have served, and given the name to a queue that is
    /// being made right now.
    pub fresh: bool,
}

/// A namespace, and its owner row in the group that lists it.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ListedOwner {
    pub tenant: String,
    pub namespace: String,
    #[serde(with = "owner_json")]
    pub row: OwnerRow,
}

/// A move's answer.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum MoveOut {
    Survey(Survey),
    Rows {
        rows: Vec<WireRow>,
        next: Option<RowCursor>,
        applied_index: u64,
    },
    Records {
        appends: Vec<ImportAppend>,
        /// The first offset not sent; `None` when the partition is done up
        /// to `upto`.
        next: Option<u64>,
        /// The partition's first offset the source still holds.
        log_start: u64,
        /// The partition's row and its queue's, as stored: the target's
        /// first rows of it, before its records.
        partition_row: serde_bytes::ByteBuf,
        queue_row: Option<serde_bytes::ByteBuf>,
    },
    Digest(Digest),
    /// A command committed and applied on the node that answered, at `index`;
    /// with nothing to do, the last entry it waited for (0: none), so `index`
    /// does not say whether it did anything.
    Written {
        index: u64,
    },
    Owner(#[serde(with = "owner_json_opt")] Option<OwnerRow>),
    /// Rows changed for a move, how many changed keys are left, and which
    /// answer this is.
    Changes {
        rows: Vec<WireRow>,
        left: usize,
        answer: u64,
    },
    /// A follow or an unfollow is done.
    Following,
    /// `now_us`: the answering node's clock, which the deadlines of the rows
    /// were set by when it leads.
    Listed {
        now_us: i64,
        rows: Vec<ListedOwner>,
    },
    /// The partitions a move may cut, each with the first offset it copies.
    Floors(Vec<(Pid, u64)>),
    /// Keys of the directory, each with the namespace it names. `next`: the
    /// last key looked at, when there is more after it.
    Names {
        names: Vec<(String, String)>,
        next: Option<String>,
    },
    /// Rows of the directory. `held`: this group is the tenant's home, and
    /// serves nothing until it is checked, or until the directory is put right
    /// ([`OwnerRow::has_old_directory`]). Without it no row is given: a home
    /// that serves keeps its directory itself. `next`: as for `Names`.
    Directory {
        held: bool,
        rows: Vec<DirectoryRow>,
        next: Option<String>,
    },
    /// What lives in the group: the first ones by tenant and namespace (`""`:
    /// the tenant's home), and how many there are.
    StillHere {
        first: Vec<(String, String)>,
        total: usize,
    },
}

/// The last field of a call, which a node from before the field does not send:
/// the call ends there. (A node that does not know it passes over it.)
fn none_at_the_end<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<FeedEnd>, D::Error> {
    Ok(Option::deserialize(d).unwrap_or(None))
}

/// The commands of a move, planned by `planner/moving.rs` in the group they
/// name.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MoveOp {
    /// Target: the namespace is arriving, with the aliases that give it KV
    /// namespaces or lock names (`(kind, name)`): written here before any of
    /// its rows, so this group judges them as the namespace's.
    Arrive {
        spec: MoveSpec,
        aliases: Vec<(String, String)>,
    },
    /// Target: rows, then records, of the arriving namespace.
    Import {
        spec: MoveSpec,
        rows: Vec<WireRow>,
        appends: Vec<ImportAppend>,
    },
    /// Target, before whole copy number `copy` of the rows: every row of the
    /// arriving namespace but its partitions and their records goes (what
    /// importing the records left behind is the source's to say). Once none is
    /// left the owner row says that this copy comes in, and a clear of it, or
    /// of one before it, drops nothing any more.
    Clear {
        spec: MoveSpec,
        limit: u32,
        copy: u32,
    },
    /// Target: the namespace is active here, at the source's KV counter, its
    /// feed after `feed`, where the source's ends (None: not known, or taken
    /// back from a lost group).
    Take {
        spec: MoveSpec,
        kv_next: u64,
        #[serde(deserialize_with = "none_at_the_end")]
        feed: Option<FeedEnd>,
    },
    /// Target, a move called off: what was copied goes, then the row.
    DropArrived { spec: MoveSpec, limit: u32 },
    /// Source: the namespace is frozen for at most `max_ms`, by the source's
    /// own clock (no clock of one node is compared with another's).
    Freeze { spec: MoveSpec, max_ms: u64 },
    /// Source: the namespace is the target's. The decision.
    GiveAway { spec: MoveSpec },
    /// Source: the move is off; the namespace is active here again.
    Thaw { spec: MoveSpec },
    /// Source: [`MoveOp::Thaw`] once the freeze's deadline has passed by the
    /// planner's clock, and nothing before it. The source's own way out when
    /// no driver is left.
    Expire { spec: MoveSpec },
    /// A group restored from before move `spec` gave the namespace away: it
    /// is the target's (rule 4). The rows here are stale; they go with the
    /// cleanup.
    RestoredAway { spec: MoveSpec },
    /// A group restored from before move `spec` brought the namespace here:
    /// what it holds of it is older than what it served, so it stays frozen
    /// until a person decides (a thaw of move `spec.id`).
    RestoredHold { spec: MoveSpec },
    /// The tenant's default group: its catalog row names the new owner.
    Record {
        namespace: String,
        group: usize,
        version: u64,
    },
    /// Source, after the keep time: the kept rows go.
    Cleanup { spec: MoveSpec, limit: u32 },
    /// Target, before the two sides are compared: the copy is whole. From
    /// here on it takes no import and no clear of this move.
    Close { spec: MoveSpec },
    /// The same homes as for [`MoveReq::Directory`]: the directory says of the
    /// namespaces of other groups what these groups say. `set`: a key and
    /// the namespace it names. `gone`: the key of a queue, of an ephemeral
    /// declaration or of an alias that is there no more, with the version of
    /// its row: a newer row stays.
    Directory {
        set: Vec<(String, String)>,
        gone: Vec<(String, u64)>,
    },
    /// Source of move `undoes`, whose target is lost for good: the copy it
    /// kept is taken back. `spec` is that as a move of its own, from the lost
    /// group to this one. From here on the copy is not deleted. It serves
    /// nothing yet: that is [`MoveOp::Take`], once the lost group is shut out
    /// (`facade/groups/cluster/take_back.rs`).
    TakeBack { spec: MoveSpec, undoes: String },
    /// A group restored and not checked yet: namespaces that the tenant's
    /// directory places here, each with the version of its row there. One that
    /// this group does not know, or knows by an older row, was placed here
    /// after the backup: it lives here from now on.
    RestoredHere { placed: Vec<(String, u64)> },
}

impl MoveOp {
    pub fn spec(&self) -> Option<&MoveSpec> {
        match self {
            MoveOp::Arrive { spec, .. }
            | MoveOp::Import { spec, .. }
            | MoveOp::Clear { spec, .. }
            | MoveOp::Take { spec, .. }
            | MoveOp::DropArrived { spec, .. }
            | MoveOp::Freeze { spec, .. }
            | MoveOp::GiveAway { spec }
            | MoveOp::Thaw { spec }
            | MoveOp::Expire { spec }
            | MoveOp::RestoredAway { spec }
            | MoveOp::RestoredHold { spec }
            | MoveOp::Cleanup { spec, .. }
            | MoveOp::Close { spec }
            | MoveOp::TakeBack { spec, .. } => Some(spec),
            MoveOp::Record { .. } | MoveOp::Directory { .. } | MoveOp::RestoredHere { .. } => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Walks over a namespace's rows
// ---------------------------------------------------------------------------

/// One step of a walk: a single row, or a prefix scan.
enum Job {
    One(Keyspace, Vec<u8>),
    Scan(Keyspace, Vec<u8>),
    /// `queen-locks` during a home move: skips permits aliased to placed namespaces.
    HomeLocks(Vec<u8>),
    /// Tenant directory rows in `queen-catalog` during a home move (`ns/<x>`,
    /// `q/*`, `eph/*`, `alias/*` — never `ns/`).
    HomeCatalog(Vec<u8>),
    /// The tenant's discovery groups, those of the namespace only.
    Discovery(Vec<u8>),
    /// The tenant's ephemeral queue declarations, those of the namespace only.
    EphConfig(Vec<u8>),
}

/// The jobs of queue `q`: its rows, then each partition's.
fn queue_jobs<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    q: &str,
    query_ids: &[[u8; 16]],
) -> StoreResult<Vec<Job>> {
    let mut jobs = vec![
        Job::One(Keyspace::Queues, keys::queues(&k.tenant, q)),
        Job::Scan(Keyspace::Groups, keys::groups_prefix(&k.tenant, q)),
        Job::Scan(Keyspace::Pending, keys::queues(&k.tenant, q)),
        Job::Scan(Keyspace::Dlq, keys::dlq_prefix(&k.tenant, q)),
        Job::Scan(Keyspace::Timers, keys::timers_prefix(&k.tenant, q)),
    ];
    let mut qc = vec![CounterScope::Queue as u8];
    keys::push_name(&mut qc, &k.tenant);
    keys::push_name(&mut qc, q);
    jobs.push(Job::Scan(Keyspace::Counters, qc));
    let mut gc = vec![CounterScope::Group as u8];
    keys::push_name(&mut gc, &k.tenant);
    keys::push_name(&mut gc, q);
    jobs.push(Job::Scan(Keyspace::Counters, gc));
    let mut pids = Vec::new();
    r.scan_queue_partitions(&k.tenant, q, None, usize::MAX, &mut |p| {
        pids.push(p);
        true
    })?;
    for pid in pids {
        jobs.push(Job::One(Keyspace::Partitions, keys::pid_key(pid).to_vec()));
        jobs.push(Job::Scan(Keyspace::Cursors, keys::cursors_prefix(pid)));
        jobs.push(Job::Scan(Keyspace::Dedup, keys::dedup_prefix(pid)));
        jobs.push(Job::Scan(Keyspace::Txns, keys::txns_prefix(pid)));
        jobs.push(Job::Scan(
            Keyspace::Counters,
            keys::counter_partition_prefix(pid),
        ));
        for id in query_ids {
            jobs.push(Job::Scan(
                Keyspace::StreamsState,
                keys::streams_state_prefix(id, pid),
            ));
        }
    }
    Ok(jobs)
}

/// The jobs after the queues: stream queries, KV rows (by
/// [`owner::kv_scopes_of`] or [`owner::home_kv_scopes_of`]), catalog directory
/// (for a home move), discovery groups, ephemeral configs.
fn rest_jobs(k: &NsKey, query_ids: &[[u8; 16]], kv_scopes: &[(String, String)]) -> Vec<Job> {
    let mut jobs = Vec::new();
    for id in query_ids {
        jobs.push(Job::One(
            Keyspace::StreamsQueries,
            keys::streams_query(&k.tenant, id),
        ));
    }
    for (ns, prefix) in kv_scopes {
        if k.namespace.is_empty() && ns == crate::namespaces::LOCKS_KV_NS {
            jobs.push(Job::HomeLocks(keys::kv(&k.tenant, ns, prefix)));
        } else {
            jobs.push(Job::Scan(Keyspace::Kv, keys::kv(&k.tenant, ns, prefix)));
        }
    }
    if k.namespace.is_empty() {
        jobs.push(Job::HomeCatalog(keys::kv(
            &k.tenant,
            crate::namespaces::CATALOG_KV_NS,
            "",
        )));
    }
    jobs.push(Job::Discovery(keys::groups_prefix(&k.tenant, "")));
    jobs.push(Job::EphConfig(keys::eph_config_prefix(&k.tenant)));
    jobs
}

/// The stream queries whose source is one of `queues` and has a row. One of a
/// source without a row does not go with the move, whether the queue has timers
/// ([`owner::home_queues_of`]) or not: the last of them can fire or be
/// cancelled between two pages, and a cursor counts these.
pub(crate) fn query_ids_of<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    queues: &[String],
) -> StoreResult<Vec<[u8; 16]>> {
    let mut of = Vec::new();
    r.scan_streams_queries(&k.tenant, usize::MAX, &mut |id, row| {
        if queues.contains(&row.source_queue) {
            of.push((id, row.source_queue));
        }
        true
    })?;
    let mut ids = Vec::new();
    for (id, source) in of {
        if r.queue(&k.tenant, &source)?.is_some() {
            ids.push(id);
        }
    }
    Ok(ids)
}

/// Run `job` from after `after` (empty: from its start), `f` for each row
/// until it returns false; the last key `f` took, when it stopped early.
fn run_job<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    placed: &HashSet<String>,
    placed_locks: &HashSet<String>,
    job: &Job,
    after: &[u8],
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
) -> StoreResult<Option<Vec<u8>>> {
    let matches_ns = |ns: &str| {
        if k.namespace.is_empty() {
            owner::is_unplaced(placed, ns)
        } else {
            ns == k.namespace
        }
    };
    match job {
        Job::One(ks, key) => {
            if !after.is_empty() {
                return Ok(None);
            }
            if let Some(v) = r.get_raw(*ks, key)?.map(<[u8]>::to_vec) {
                if !f(*ks, key, &v) {
                    return Ok(Some(key.clone()));
                }
            }
            Ok(None)
        }
        Job::Scan(ks, prefix) => {
            let mut stopped: Option<Vec<u8>> = None;
            r.scan_raw(*ks, after, prefix, usize::MAX, &mut |key, v| {
                if !after.is_empty() && key <= after {
                    return true;
                }
                if f(*ks, key, v) {
                    true
                } else {
                    stopped = Some(key.to_vec());
                    false
                }
            })?;
            Ok(stopped)
        }
        Job::HomeLocks(prefix) => {
            let mut stopped: Option<Vec<u8>> = None;
            r.scan_raw(Keyspace::Kv, after, prefix, usize::MAX, &mut |key, v| {
                if !after.is_empty() && key <= after {
                    return true;
                }
                let skip = !placed_locks.is_empty()
                    && keys::kv_parts(key)
                        .and_then(|(_, _, kk)| {
                            crate::namespaces::lock_name_of_key(&kk)
                                .map(|n| placed_locks.contains(n))
                        })
                        .unwrap_or(false);
                if skip || f(Keyspace::Kv, key, v) {
                    true
                } else {
                    stopped = Some(key.to_vec());
                    false
                }
            })?;
            Ok(stopped)
        }
        Job::HomeCatalog(prefix) => {
            let mut stopped: Option<Vec<u8>> = None;
            r.scan_raw(Keyspace::Kv, after, prefix, usize::MAX, &mut |key, v| {
                if !after.is_empty() && key <= after {
                    return true;
                }
                let ours =
                    keys::kv_parts(key).is_some_and(|(_, _, kk)| owner::is_home_catalog_key(&kk));
                if !ours || f(Keyspace::Kv, key, v) {
                    true
                } else {
                    stopped = Some(key.to_vec());
                    false
                }
            })?;
            Ok(stopped)
        }
        Job::Discovery(prefix) => {
            let mut stopped: Option<Vec<u8>> = None;
            r.scan_raw(
                Keyspace::Groups,
                after,
                prefix,
                usize::MAX,
                &mut |key, v| {
                    if !after.is_empty() && key <= after {
                        return true;
                    }
                    let ours = rows::group_decode(v).is_ok_and(|g| matches_ns(&g.meta.namespace));
                    if !ours || f(Keyspace::Groups, key, v) {
                        true
                    } else {
                        stopped = Some(key.to_vec());
                        false
                    }
                },
            )?;
            Ok(stopped)
        }
        Job::EphConfig(prefix) => {
            let mut stopped: Option<Vec<u8>> = None;
            r.scan_raw(
                Keyspace::EphConfig,
                after,
                prefix,
                usize::MAX,
                &mut |key, v| {
                    if !after.is_empty() && key <= after {
                        return true;
                    }
                    let ours = rows::eph_config_decode(v).is_ok_and(|row| {
                        matches_ns(&owner::namespace_of_eph_options(&row.options))
                    });
                    if !ours || f(Keyspace::EphConfig, key, v) {
                        true
                    } else {
                        stopped = Some(key.to_vec());
                        false
                    }
                },
            )?;
            Ok(stopped)
        }
    }
}

/// Walk namespace `k`'s rows from `cursor`, `f` for each, until `f` returns
/// false: the cursor to resume AFTER the last row `f` took, or `None` once the
/// walk is done. The walk is the one [`owner::for_each_row`] makes, in pages:
/// queue by queue (sorted by name), each queue's rows and then its
/// partitions'; then the stream queries, KV and discovery groups. A queue or
/// a row that appears or goes between two pages is found or skipped by its
/// place in that order, so a copy that follows the changes of the rows it
/// already sent (part 4b) misses nothing.
pub fn walk_rows<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    extra_kv: &[String],
    cursor: &RowCursor,
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
) -> StoreResult<Option<RowCursor>> {
    let placed = if k.namespace.is_empty() {
        owner::placed_namespaces(r, &k.tenant)?
    } else {
        HashSet::new()
    };
    let placed_locks = if k.namespace.is_empty() {
        owner::placed_lock_aliases(r, &k.tenant, &placed)?
    } else {
        HashSet::new()
    };
    let queues = owner::move_queues_of(r, k)?;
    let query_ids = query_ids_of(r, k, &queues)?;
    if cursor.phase == 0 {
        for q in queues
            .iter()
            .filter(|q| q.as_str() >= cursor.queue.as_str())
        {
            let resume = *q == cursor.queue;
            let jobs = queue_jobs(r, k, q, &query_ids)?;
            let first = if resume { cursor.job as usize } else { 0 };
            for (i, job) in jobs.iter().enumerate().skip(first) {
                let after: &[u8] = if resume && i == first {
                    &cursor.key
                } else {
                    &[]
                };
                if let Some(last) = run_job(r, k, &placed, &placed_locks, job, after, f)? {
                    return Ok(Some(RowCursor {
                        phase: 0,
                        queue: q.clone(),
                        job: i as u32,
                        key: last,
                    }));
                }
            }
        }
    }
    if cursor.phase <= 1 {
        let mut scopes = if k.namespace.is_empty() {
            owner::home_kv_scopes_of(r, &k.tenant)?
        } else {
            owner::kv_scopes_of(r, k)?
        };
        scopes.extend(extra_kv.iter().map(|ns| (ns.clone(), String::new())));
        let jobs = rest_jobs(k, &query_ids, &scopes);
        let first = if cursor.phase == 1 {
            cursor.job as usize
        } else {
            0
        };
        for (i, job) in jobs.iter().enumerate().skip(first) {
            let after: &[u8] = if cursor.phase == 1 && i == first {
                &cursor.key
            } else {
                &[]
            };
            if let Some(last) = run_job(r, k, &placed, &placed_locks, job, after, f)? {
                return Ok(Some(RowCursor {
                    phase: 1,
                    queue: String::new(),
                    job: i as u32,
                    key: last,
                }));
            }
        }
    }
    Ok(None)
}

/// Up to about `max_bytes` of namespace `k`'s rows from `cursor`, and where
/// the next page starts (`None`: the walk is done).
pub fn page_rows<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    extra_kv: &[String],
    cursor: &RowCursor,
    max_bytes: usize,
    cut: &Cut,
) -> StoreResult<(Vec<WireRow>, Option<RowCursor>)> {
    let mut out: Vec<WireRow> = Vec::new();
    let mut bytes = 0usize;
    let next = walk_rows(r, k, extra_kv, cursor, &mut |ks, key, v| {
        out.push(WireRow {
            ks: ks.slot() as u8,
            key: key.to_vec(),
            value: Some(serde_bytes::ByteBuf::from(cut.row(ks, key, v).into_owned())),
        });
        bytes += key.len() + v.len() + 8;
        bytes < max_bytes
    })?;
    Ok((out, next))
}

/// A move that copies only what consumers still need (`skipConsumed`): for
/// each partition it may cut, the first offset the target needs (at least
/// the partition's log start; a partition it may not cut is not listed). The
/// cut never goes past
///
/// 1. any registered consumer group's next unacked message (a group with no
///    cursor on the partition yet starts below it: no cut; a queue with no
///    group at all: no cut). Stream queries read through a consumer group,
///    so their cursor counts as one;
/// 2. the first message that still has a per-message row (`rows_start`):
///    the dedup window. Those rows hold its hashes, refilled from the
///    message files after a restart, so their messages go too;
/// 3. the oldest dead letter: the target's retention would trim it as soon
///    as it ran, since dead letters follow their messages out of the log.
///
/// A queue that other queues hold addresses into (reading queues, links:
/// `route.readers` and `route.holders`) is not cut: an address may still be
/// unread elsewhere. With `DEDUP_INDEX=segment` (hashes live in the message
/// files only) or lengths not carried on the rows, nothing is cut.
pub fn floors<R: Reads + ?Sized>(r: &R, k: &NsKey) -> StoreResult<Vec<(Pid, u64)>> {
    use crate::rsm::dedup;
    if dedup::record_index_mode() == dedup::IndexMode::Segment || !dedup::txns_carry_len() {
        return Ok(Vec::new());
    }
    // The namespace's discovery groups read every queue of it.
    let placed = if k.namespace.is_empty() {
        owner::placed_namespaces(r, &k.tenant)?
    } else {
        HashSet::new()
    };
    let mut discovery: Vec<String> = Vec::new();
    r.scan_groups(&k.tenant, "", usize::MAX, &mut |name, g| {
        let ours = if k.namespace.is_empty() {
            owner::is_unplaced(&placed, &g.meta.namespace)
        } else {
            g.meta.namespace == k.namespace
        };
        if ours {
            discovery.push(name.to_string());
        }
        true
    })?;
    let mut out = Vec::new();
    for q in owner::move_queues_of(r, k)? {
        let Some(cfg) = r.queue(&k.tenant, &q)? else {
            continue;
        };
        if cfg
            .route()
            .is_some_and(|rt| !rt.readers.is_empty() || !rt.holders.is_empty())
        {
            continue;
        }
        let mut groups = discovery.clone();
        r.scan_groups(&k.tenant, &q, usize::MAX, &mut |name, _| {
            groups.push(name.to_string());
            true
        })?;
        if groups.is_empty() {
            continue;
        }
        let mut pids = Vec::new();
        r.scan_queue_partitions(&k.tenant, &q, None, usize::MAX, &mut |p| {
            pids.push(p);
            true
        })?;
        'part: for pid in pids {
            let Some(p) = r.partition(pid)? else {
                continue;
            };
            let ls = p.log_start;
            let end = (p.last_offset + 1).max(0) as u64;
            let mut f = end.min(p.rows_start.max(p.txns_start));
            for g in &groups {
                match r.cursor(pid, g)? {
                    Some(c) => f = f.min((c.committed + 1).max(0) as u64),
                    None => continue 'part,
                }
            }
            if let Some(d) = oldest_dead_letter(r, pid)? {
                f = f.min(d);
            }
            out.push((pid, f.max(ls)));
        }
    }
    Ok(out)
}

/// The offset of partition `pid`'s oldest dead letter, any group.
fn oldest_dead_letter<R: Reads + ?Sized>(r: &R, pid: Pid) -> StoreResult<Option<u64>> {
    let pid_prefix = crate::rsm::store::keys::dlq_by_pos_pid_prefix(pid);
    let mut from = pid_prefix.clone();
    let mut oldest: Option<u64> = None;
    loop {
        // The next group with dead letters here, at its lowest offset.
        let mut first: Option<Vec<u8>> = None;
        r.scan_raw(Keyspace::DlqByPos, &from, &pid_prefix, 1, &mut |k, _v| {
            first = Some(k.to_vec());
            false
        })?;
        let Some(first) = first else {
            return Ok(oldest);
        };
        let Some(group_len) = first.len().checked_sub(8) else {
            return Ok(oldest);
        };
        if let Some(off) = crate::rsm::store::keys::dlq_by_pos_offset_of(&first).filter(|o| *o >= 0)
        {
            oldest = Some(oldest.map_or(off as u64, |o| o.min(off as u64)));
        }
        from = first[..group_len].to_vec();
        from.extend_from_slice(&[0xFF; 9]);
    }
}

/// What a cut at offset `f` takes of partition row `p`: the retained bytes of
/// the messages below `f`, and the partition's unrowed bytes after it. Below
/// the per-message rows (the cut never passes them) messages have no row to
/// carry their length: they share `unrowed_bytes`, as retention gives it
/// back, in proportion to how many of them it crosses.
fn cut_share(p: &crate::rsm::store::rows::PartitionRow, f: u64) -> (u64, u64) {
    let ls = p.log_start;
    let rs = p.rows_start.max(p.txns_start);
    if f <= ls || rs <= ls {
        return (0, p.unrowed_bytes);
    }
    let span = rs - ls;
    let crossed = f.min(rs) - ls;
    let freed = if crossed >= span {
        p.unrowed_bytes
    } else {
        ((p.unrowed_bytes as u128 * crossed as u128) / span as u128) as u64
    };
    (freed, p.unrowed_bytes - freed)
}

/// The rows of a namespace as the target of a cut ([`floors`]) holds them:
/// a cut partition's row starts at its floor (`log_start`, and `txns_start`
/// with it), holds the unrowed bytes left above it, and has no stamp of its
/// oldest message (retention reads it from the log); the retained-byte
/// counters of the partition and of its queue leave out what lies below.
/// Every other row is as the source holds it. Empty: every row as it is.
#[derive(Default)]
pub struct Cut {
    parts: HashMap<Pid, u64>,
    /// Counter key -> bytes to take off it.
    counters: HashMap<Vec<u8>, u64>,
}

impl Cut {
    /// The cut `floors` makes of the rows of `r` now.
    pub fn new<R: Reads + ?Sized>(r: &R, floors: &[(Pid, u64)]) -> StoreResult<Cut> {
        use crate::rsm::store::keys::{counter_partition, counter_queue, Counter};
        let mut cut = Cut::default();
        for &(pid, f) in floors {
            let Some(p) = r.partition(pid)? else {
                continue;
            };
            if f <= p.log_start {
                continue;
            }
            let (skipped, _) = cut_share(&p, f);
            cut.parts.insert(pid, f);
            *cut.counters
                .entry(counter_partition(pid, Counter::RetainedBytes))
                .or_default() += skipped;
            *cut.counters
                .entry(counter_queue(&p.tenant, &p.queue, Counter::RetainedBytes))
                .or_default() += skipped;
            let end = (p.last_offset + 1).max(0) as u64;
            let cut_msgs = end
                .saturating_sub(p.log_start)
                .saturating_sub(end.saturating_sub(f));
            if cut_msgs > 0 {
                let ret_key = counter_queue(&p.tenant, &p.queue, Counter::Retained);
                if r.get_raw(Keyspace::Counters, &ret_key)?.is_some() {
                    *cut.counters.entry(ret_key).or_default() += cut_msgs;
                }
            }
        }
        Ok(cut)
    }

    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    /// The counter rows a cut changes: the last pass sends them again, as it
    /// sends every partition row. What a cut takes off them follows the
    /// partition row (retention moves `rows_start` until the freeze) while
    /// the counter row itself may not change, so no watch notes it.
    pub fn counter_keys(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.counters.keys()
    }

    /// Row `key` of keyspace `ks` (value `v`) as the target holds it.
    pub fn row<'v>(&self, ks: Keyspace, key: &[u8], v: &'v [u8]) -> std::borrow::Cow<'v, [u8]> {
        use crate::rsm::store::rows;
        use std::borrow::Cow;
        if self.parts.is_empty() {
            return Cow::Borrowed(v);
        }
        match ks {
            Keyspace::Partitions => {
                let Some(f) =
                    crate::rsm::store::keys::pid_of(key).and_then(|pid| self.parts.get(&pid))
                else {
                    return Cow::Borrowed(v);
                };
                match rows::partition_decode(v) {
                    Ok(mut p) if *f > p.log_start => {
                        let (_, unrowed) = cut_share(&p, *f);
                        p.log_start = *f;
                        p.txns_start = p.txns_start.max(*f);
                        p.unrowed_bytes = unrowed;
                        p.oldest_live_at_us = None;
                        Cow::Owned(rows::partition_encode(&p))
                    }
                    _ => Cow::Borrowed(v),
                }
            }
            Keyspace::Counters => match (self.counters.get(key), rows::i64_decode(v)) {
                (Some(n), Ok(have)) => {
                    let left = have
                        .saturating_sub(i64::try_from(*n).unwrap_or(i64::MAX))
                        .max(0);
                    Cow::Owned(rows::i64_encode(left).to_vec())
                }
                _ => Cow::Borrowed(v),
            },
            _ => Cow::Borrowed(v),
        }
    }
}

/// The digest of namespace `k`'s rows: per keyspace, the count and a hash of
/// every key and value in walk order. Two groups that hold the same rows of
/// it answer the same digest.
pub fn digest<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    extra_kv: &[String],
    cut: &Cut,
) -> StoreResult<Digest> {
    use std::collections::BTreeMap;
    use xxhash_rust::xxh3::xxh3_64;
    let mut per: BTreeMap<u8, (u64, u64)> = BTreeMap::new();
    let others = k.namespace.is_empty().then(|| owner_rows(&k.tenant));
    owner::move_for_each_row(r, k, extra_kv, true, &mut |ks, key, v| {
        let v = cut.row(ks, key, v);
        let v: &[u8] = &v;
        let e = per.entry(ks.slot() as u8).or_insert((0, 0));
        e.0 += 1;
        let mut buf = Vec::with_capacity(16 + key.len() + v.len());
        buf.extend_from_slice(&e.1.to_le_bytes());
        buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
        buf.extend_from_slice(key);
        buf.extend_from_slice(&canonical(ks, key, v, others.as_deref()));
        e.1 = xxh3_64(&buf);
        true
    })?;
    Ok(Digest {
        per_keyspace: per.into_iter().map(|(ks, (n, h))| (ks, n, h)).collect(),
    })
}

/// A row in the one form both sides hold it: a dedup row without its hash
/// list (a checkpoint stores it so, and a restart reads the list back from
/// the queue logs, `rsm/txns_refill.rs`), and of another namespace of a home's
/// tenant (`others`: [`owner_rows`]) only where it lives: the group that has
/// it keeps its own row of it, and knows a later version than the home once a
/// move from there was called off.
fn canonical(ks: Keyspace, key: &[u8], v: &[u8], others: Option<&[u8]>) -> Vec<u8> {
    if ks == Keyspace::Txns {
        if let Some(bare) = crate::rsm::dedup::txns_without_hashes(v) {
            return bare;
        }
    }
    if others.is_some_and(|others| named(others, ks, key).is_some()) {
        if let Some((_, says)) = told(v) {
            return says.group.to_le_bytes().to_vec();
        }
    }
    v.to_vec()
}

/// What the keys of `tenant`'s owner rows start with: [`named`] tells whose
/// each is.
pub(crate) fn owner_rows(tenant: &str) -> Vec<u8> {
    keys::kv(tenant, crate::namespaces::CATALOG_KV_NS, "ns/")
}

/// The namespace whose owner row `key` is, one with a name: the home's own
/// row (`ns/`) does not go with it.
pub(crate) fn named<'k>(owner_rows: &[u8], ks: Keyspace, key: &'k [u8]) -> Option<&'k str> {
    if ks != Keyspace::Kv {
        return None;
    }
    let name = std::str::from_utf8(key.strip_prefix(owner_rows)?).ok()?;
    (!name.is_empty()).then_some(name)
}

/// What owner row `v` (as stored) says to another group, with the stored row:
/// where the namespace lives, and at which version. The rest is about the
/// group that holds the row: a copy it keeps, a move it takes part in. One
/// that arrives there lives where it comes from, at the version before the one
/// its move gives it.
pub(crate) fn told(v: &[u8]) -> Option<(rows::KvRow, OwnerRow)> {
    let row = rows::kv_decode(v).ok()?;
    let v: serde_json::Value = serde_json::from_slice(&row.value).ok()?;
    let o = OwnerRow::from_json(&v)?;
    let version = match o.state {
        Some(OwnerState::Arriving) => o.version.saturating_sub(1),
        _ => o.version,
    };
    Some((row, OwnerRow::active(o.group, version)))
}

/// What a source says of namespace `k` before a move ([`Survey`]), its
/// owner row and clock filled in by the caller.
pub fn survey<R: Reads + ?Sized>(r: &R, k: &NsKey, extra_kv: &[String]) -> StoreResult<Survey> {
    let queues = owner::move_queues_of(r, k)?;
    let mut partitions = Vec::new();
    let mut deleting = false;
    for q in &queues {
        let mut pids = Vec::new();
        r.scan_queue_partitions(&k.tenant, q, None, usize::MAX, &mut |p| {
            pids.push(p);
            true
        })?;
        for pid in pids {
            if r.is_garbage(pid)? {
                deleting = true;
                continue;
            }
            if let Some(p) = r.partition(pid)? {
                partitions.push(PartInfo {
                    pid,
                    queue: q.clone(),
                    partition: p.partition.clone(),
                    log_start: p.log_start,
                    last_offset: p.last_offset,
                });
            }
        }
    }
    let mut outside: Vec<String> = Vec::new();
    for q in &queues {
        if let Some(cfg) = r.queue(&k.tenant, q)? {
            if let Some(route) = cfg.route() {
                let named = route
                    .sources
                    .iter()
                    .map(|s| s.queue.clone())
                    .chain(route.readers.iter().cloned())
                    .chain(route.holders.iter().cloned());
                for n in named {
                    if !queues.contains(&n) && !outside.contains(&n) {
                        outside.push(n);
                    }
                }
            }
        }
    }
    let ids = query_ids_of(r, k, &queues)?;
    for id in &ids {
        if let Some(row) = r.streams_query(&k.tenant, id)? {
            if let Some(sink) = row.sink_queue {
                if !queues.contains(&sink) && !outside.contains(&sink) {
                    outside.push(sink);
                }
            }
        }
    }
    // A stream of another namespace that writes into this one: its cycles
    // commit in one group.
    let mut from: Vec<String> = Vec::new();
    r.scan_streams_queries(&k.tenant, usize::MAX, &mut |_, row| {
        let into = row.sink_queue.is_some_and(|sink| queues.contains(&sink));
        if into && !queues.contains(&row.source_queue) {
            from.push(row.source_queue);
        }
        true
    })?;
    for source in from {
        // One whose source is gone reads nothing any more.
        if !outside.contains(&source) && r.queue(&k.tenant, &source)?.is_some() {
            outside.push(source);
        }
    }
    let (mut rows_n, mut bytes) = (0u64, 0u64);
    owner::move_for_each_row(r, k, extra_kv, true, &mut |_ks, key, v| {
        rows_n += 1;
        bytes += (key.len() + v.len()) as u64;
        true
    })?;
    let aliases = if k.namespace.is_empty() {
        Vec::new()
    } else {
        owner::aliases_to(r, &k.tenant, &k.namespace)?
    };
    Ok(Survey {
        queues,
        partitions,
        rows: rows_n,
        row_bytes: bytes,
        outside_routes: outside,
        now_us: 0,
        cluster_version: r.cluster_version()?,
        deleting,
        owner: None,
        applied_index: r.applied_index()?,
        aliases,
    })
}

// ---------------------------------------------------------------------------
// Following a namespace's changes (part 4b)
// ---------------------------------------------------------------------------

/// What a source answers when it does not follow a move's changes (it never
/// did, or it lost them: a restart, a new leader, a snapshot installed). The
/// driver copies the rows again from the start.
pub const CHANGES_LOST: &str = "changes_lost";

type Labels = std::cell::RefCell<HashMap<(String, String), Option<Option<String>>>>;
type Parts = std::cell::RefCell<HashMap<Pid, Option<(String, String)>>>;
/// Alias lookups: (kind, tenant, name) -> the namespace an alias row gives.
type Aliases = std::cell::RefCell<HashMap<(&'static str, String, String), Option<String>>>;

/// The rows of one namespace that changed since its move started following
/// it, on the node that serves the move's reads ([`follow`]). Rows are judged
/// by the one owner function ([`owner::row_owner`]), before and after the
/// write: a queue relabelled away changed for the namespace it left.
/// Partition rows are not noted: the last pass reads every one of them.
pub struct MoveWatch {
    move_id: String,
    /// The whole copy it follows for.
    copy: u32,
    key: NsKey,
    changed: HashSet<(u8, Vec<u8>)>,
    /// The last answer: when it was given (µs, no two the same), and the keys
    /// in it, kept until the driver says that it has it.
    given: (u64, Vec<(u8, Vec<u8>)>),
    /// The driver's last call, and how long the watch stays without one.
    asked: Instant,
    stays: Duration,
    /// The owner function's lookups, kept as the rows they read change.
    labels: Labels,
    parts: Parts,
    aliases: Aliases,
}

/// [`owner::OwnerReads`] over a store, through a watch's lookups.
struct CachedOwner<'a> {
    r: &'a dyn Reads,
    labels: &'a Labels,
    parts: &'a Parts,
    aliases: &'a Aliases,
}

impl CachedOwner<'_> {
    /// An alias lookup, through the watch's cache.
    fn alias(
        &self,
        kind: &'static str,
        tenant: &str,
        name: &str,
        read: impl FnOnce() -> Option<String>,
    ) -> Option<String> {
        let k = (kind, tenant.to_string(), name.to_string());
        if let Some(v) = self.aliases.borrow().get(&k) {
            return v.clone();
        }
        let v = read();
        self.aliases.borrow_mut().insert(k, v.clone());
        v
    }
}

impl owner::OwnerReads for CachedOwner<'_> {
    fn queue_label(&self, tenant: &str, queue: &str) -> Option<Option<String>> {
        let k = (tenant.to_string(), queue.to_string());
        if let Some(v) = self.labels.borrow().get(&k) {
            return v.clone();
        }
        let v = owner::StoreOwner(self.r).queue_label(tenant, queue);
        self.labels.borrow_mut().insert(k, v.clone());
        v
    }

    fn partition_queue(&self, pid: Pid) -> Option<(String, String)> {
        if let Some(v) = self.parts.borrow().get(&pid) {
            return v.clone();
        }
        let v = owner::StoreOwner(self.r).partition_queue(pid);
        self.parts.borrow_mut().insert(pid, v.clone());
        v
    }

    // An aliased KV namespace or lock is the namespace's (part 5): its rows
    // written during a move are the move's to copy again.
    fn kv_alias(&self, tenant: &str, kv_ns: &str) -> Option<String> {
        self.alias(crate::namespaces::ALIAS_KV, tenant, kv_ns, || {
            owner::StoreOwner(self.r).kv_alias(tenant, kv_ns)
        })
    }

    fn lock_alias(&self, tenant: &str, name: &str) -> Option<String> {
        self.alias(crate::namespaces::ALIAS_LOCK, tenant, name, || {
            owner::StoreOwner(self.r).lock_alias(tenant, name)
        })
    }

    fn row_value(&self, ks: Keyspace, key: &[u8]) -> Option<Vec<u8>> {
        owner::StoreOwner(self.r).row_value(ks, key)
    }

    fn has_placement(&self, tenant: &str, ns: &str) -> bool {
        owner::StoreOwner(self.r).has_placement(tenant, ns)
    }
}

/// How long a node follows a move whose driver asks it nothing: the driver
/// died, or asks the leader that came after this one. A driver that still
/// comes has its rows copied again ([`CHANGES_LOST`]).
const WATCH_STAYS: Duration = Duration::from_secs(600);

impl MoveWatch {
    fn new(move_id: &str, copy: u32, key: NsKey, stays: Duration) -> MoveWatch {
        MoveWatch {
            move_id: move_id.to_string(),
            copy,
            key,
            changed: HashSet::new(),
            given: (0, Vec::new()),
            asked: Instant::now(),
            stays,
            labels: Default::default(),
            parts: Default::default(),
            aliases: Default::default(),
        }
    }
}

impl crate::rsm::store::watch::WriteWatch for MoveWatch {
    fn id(&self) -> &str {
        &self.move_id
    }

    fn as_any(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn over(&self) -> bool {
        self.asked.elapsed() > self.stays
    }

    fn note(&mut self, r: &dyn Reads, ks: Keyspace, key: &[u8], new: Option<&[u8]>) {
        if owner::keyspace_role(ks) != owner::KeyspaceRole::Row {
            return;
        }
        // Rows whose owner their value says: judged as they were and as
        // they will be.
        let by_value = matches!(
            ks,
            Keyspace::Queues
                | Keyspace::Groups
                | Keyspace::Partitions
                | Keyspace::StreamsQueries
                | Keyspace::EphConfig
        );
        let old = if by_value {
            r.get_raw(ks, key).ok().flatten().map(<[u8]>::to_vec)
        } else {
            None
        };
        let hit = {
            let c = CachedOwner {
                r,
                labels: &self.labels,
                parts: &self.parts,
                aliases: &self.aliases,
            };
            let is_home_cat = self.key.namespace.is_empty()
                && ks == Keyspace::Kv
                && keys::kv_parts(key).is_some_and(|(t, ns, kk)| {
                    t == self.key.tenant
                        && ns == crate::namespaces::CATALOG_KV_NS
                        && owner::is_home_catalog_key(&kk)
                });
            let ours = |v: &[u8]| match owner::row_owner(ks, key, v, &c) {
                Some(owner::Owner::Namespace(ref k)) if *k == self.key => true,
                Some(owner::Owner::Namespace(ref k))
                    if self.key.namespace.is_empty()
                        && k.tenant == self.key.tenant
                        && !owner::OwnerReads::has_placement(&c, &k.tenant, &k.namespace) =>
                {
                    true
                }
                _ => false,
            };
            is_home_cat
                || if by_value {
                    old.as_deref().is_some_and(ours) || new.is_some_and(ours)
                } else {
                    ours(new.unwrap_or(&[]))
                }
        };
        match ks {
            Keyspace::Queues => {
                if let Some((t, at)) = keys::read_name(key, 0) {
                    if let Some((q, _)) = keys::read_name(key, at) {
                        // A queue's timers are its namespace's, and the home's
                        // while it has no row: its row that comes or goes can
                        // change whose they are, and nothing writes them then.
                        let home = self.key.namespace.is_empty() && t == self.key.tenant;
                        if old.is_some() != new.is_some() && (hit || home) {
                            let (ks, of) = (Keyspace::Timers, keys::timers_prefix(&t, &q));
                            let _ = r.scan_raw(ks, &[], &of, usize::MAX, &mut |k, _| {
                                self.changed.insert((ks.slot() as u8, k.to_vec()));
                                true
                            });
                        }
                        let label = new
                            .and_then(|v| rows::queue_decode(v).ok())
                            .map(|c| c.namespace);
                        self.labels.get_mut().insert((t, q), label);
                    }
                }
            }
            Keyspace::Partitions => {
                if let Some(pid) = keys::pid_of(key) {
                    let tq = new
                        .and_then(|v| rows::partition_decode(v).ok())
                        .map(|p| (p.tenant, p.queue));
                    self.parts.get_mut().insert(pid, tq);
                }
            }
            // An alias row written or removed: the lookups start again.
            Keyspace::Kv => {
                if keys::kv_parts(key).is_some_and(|(_, ns, k)| {
                    ns == crate::namespaces::CATALOG_KV_NS && k.starts_with("alias/")
                }) {
                    self.aliases.get_mut().clear();
                }
            }
            _ => {}
        }
        if hit && ks != Keyspace::Partitions {
            self.changed.insert((ks.slot() as u8, key.to_vec()));
        }
    }
}

/// Follow the changes of namespace `k` on this node for whole copy number
/// `copy` of move `move_id`: from now on, or since a call for this copy that
/// came before.
pub fn follow(
    watches: &crate::rsm::store::watch::WriteWatches,
    move_id: &str,
    copy: u32,
    k: NsKey,
) {
    follow_for(watches, move_id, copy, k, WATCH_STAYS);
}

/// [`follow`], for `stays` without a call of the driver.
pub(crate) fn follow_for(
    watches: &crate::rsm::store::watch::WriteWatches,
    move_id: &str,
    copy: u32,
    k: NsKey,
    stays: Duration,
) {
    let does = watches.with(move_id, |any| match any.downcast_mut::<MoveWatch>() {
        Some(w) if w.copy >= copy => {
            w.asked = Instant::now();
            true
        }
        _ => false,
    });
    if does != Some(true) {
        watches.add(Box::new(MoveWatch::new(move_id, copy, k, stays)));
    }
}

/// A move of `tenant` asked this node for something: its driver lives.
pub fn asked(watches: &crate::rsm::store::watch::WriteWatches, tenant: &str) {
    if watches.on() {
        watches.each(|any| {
            if let Some(w) = any.downcast_mut::<MoveWatch>() {
                if w.key.tenant == tenant {
                    w.asked = Instant::now();
                }
            }
        });
    }
}

/// Stop following move `move_id`.
pub fn unfollow(watches: &crate::rsm::store::watch::WriteWatches, move_id: &str) {
    watches.remove(move_id);
}

fn now_us() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.map_or(0, |d| d.as_micros() as u64)
}

/// Keys of rows that changed, how many more did, and which answer this is.
pub type ChangedKeys = (Vec<(u8, Vec<u8>)>, usize, u64);

/// Up to `max` keys of the rows that changed for move `move_id`; `None` when
/// this node does not follow it. `got`: the last answer the driver has.
pub fn take_changes(
    watches: &crate::rsm::store::watch::WriteWatches,
    move_id: &str,
    got: u64,
    max: usize,
) -> Option<ChangedKeys> {
    watches
        .with(move_id, |any| {
            let w = any.downcast_mut::<MoveWatch>()?;
            w.asked = Instant::now();
            let (last, keys) = std::mem::take(&mut w.given);
            if got != last {
                w.changed.extend(keys);
            }
            let taken: Vec<(u8, Vec<u8>)> = w.changed.iter().take(max).cloned().collect();
            for t in &taken {
                w.changed.remove(t);
            }
            let answer = now_us().max(last + 1);
            w.given = (answer, taken.clone());
            Some((taken, w.changed.len(), answer))
        })
        .flatten()
}

/// Every partition id of namespace `k`, garbage included.
pub fn pids_of<R: Reads + ?Sized>(r: &R, k: &NsKey) -> StoreResult<Vec<Pid>> {
    let mut out = Vec::new();
    for q in owner::move_queues_of(r, k)? {
        r.scan_queue_partitions(&k.tenant, &q, None, usize::MAX, &mut |p| {
            out.push(p);
            true
        })?;
    }
    Ok(out)
}

/// The rows at `keys` as they are now (`None`: no row).
pub fn rows_at<R: Reads + ?Sized>(r: &R, at: Vec<(u8, Vec<u8>)>) -> StoreResult<Vec<WireRow>> {
    let mut out = Vec::with_capacity(at.len());
    for (ks, key) in at {
        let Some(space) = Keyspace::ALL.get(ks as usize).copied() else {
            continue;
        };
        let value = r
            .get_raw(space, &key)?
            .map(|v| serde_bytes::ByteBuf::from(v.to_vec()));
        out.push(WireRow { ks, key, value });
    }
    Ok(out)
}

/// [`rows_at`] for the move of `k`: the timers of a queue that has its row in
/// another namespace are gone from what the target is to hold.
///
/// A home takes along the timers of queues without a row
/// ([`owner::home_queues_of`]). One of these queues can be made while the home
/// is copied, in a namespace that stays: its timers fire here from then on.
/// Their copies would wait in the target, and fire a second time there once
/// the queue is deleted.
pub fn changed_rows<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    at: Vec<(u8, Vec<u8>)>,
) -> StoreResult<Vec<WireRow>> {
    let mut rows = rows_at(r, at)?;
    for row in &mut rows {
        if row.ks != Keyspace::Timers.slot() as u8 {
            continue;
        }
        let Some((tenant, queue, _)) = keys::timers_parts(&row.key) else {
            continue;
        };
        let Some(cfg) = r.queue(&tenant, &queue)? else {
            continue;
        };
        let ns = owner::namespace_of_config(&cfg);
        let stays = match k.namespace.is_empty() {
            true => owner::OwnerReads::has_placement(&owner::StoreOwner(r), &tenant, ns),
            false => ns != k.namespace,
        };
        if stays {
            row.value = None;
        }
    }
    Ok(rows)
}

// ---------------------------------------------------------------------------
// A tenant's directory, for its home restored from a backup
// ---------------------------------------------------------------------------

/// One call writes a queue's row in the directory and then makes the queue in
/// its group. No call runs longer than 60 s (`handlers/raft.rs`), and ten more
/// are for what it sent at its end, and for two nodes' clocks that differ: a
/// queue that is not there this long after its row is not being made.
pub const MAKING_US: i64 = 70_000_000;

/// Whether `key` of a directory is that of a queue, of an ephemeral
/// declaration or of an alias: its row names the namespace this is in. The
/// others are the namespaces' owner rows.
pub fn is_name(key: &str) -> bool {
    owner::is_home_catalog_key(key) && !key.starts_with("ns/")
}

/// One page of [`names_in`].
struct NamesPage<'a> {
    namespaces: HashSet<&'a str>,
    limit: usize,
    names: Vec<(String, String)>,
    looked: usize,
    last: String,
    more: bool,
}

impl NamesPage<'_> {
    /// Take in the row that has `key` in the directory, of something in
    /// namespace `ns`. `false`: the page is full, and there is more.
    fn look(&mut self, key: String, ns: &str) -> bool {
        self.more = self.looked == self.limit;
        if self.more {
            return false;
        }
        self.looked += 1;
        if self.namespaces.contains(ns) {
            self.names.push((key.clone(), ns.to_string()));
        }
        self.last = key;
        true
    }
}

/// The namespace that a row of the directory names.
fn named_by(value: &[u8]) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(value).ok()?;
    Some(v.get("namespace")?.as_str()?.to_string())
}

/// What the directory of `tenant` has to say of `namespaces`, by the rows of
/// this group: the key of each of their queues, ephemeral declarations and
/// aliases, with its namespace, in the order of the keys. The page after key
/// `after` (empty: the first), of at most `limit` rows looked at, whichever
/// namespace they are of; with the last key looked at, when there is more.
///
/// Hidden queues are among them: a give-away writes a row for each too.
pub fn names_in<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    namespaces: &[String],
    after: &str,
    limit: usize,
) -> StoreResult<(Vec<(String, String)>, Option<String>)> {
    let mut page = NamesPage {
        namespaces: namespaces.iter().map(String::as_str).collect(),
        limit: limit.max(1),
        names: Vec::new(),
        looked: 0,
        last: String::new(),
        more: false,
    };
    // The three kinds of keys are walked in the order they sort in: a kind
    // before the one of `after` was in the pages before.
    let to_walk = |kind: &str| after <= kind || after.starts_with(kind);
    if to_walk("alias/") {
        r.scan_kv(
            tenant,
            crate::namespaces::CATALOG_KV_NS,
            "alias/",
            after.starts_with("alias/").then_some(after),
            usize::MAX,
            &mut |key, row| {
                let ns = named_by(&row.value).unwrap_or_default();
                page.look(key.to_string(), &ns)
            },
        )?;
    }
    for (kind, ks) in [("eph/", Keyspace::EphConfig), ("q/", Keyspace::Queues)] {
        if page.more || !to_walk(kind) {
            continue;
        }
        let before = after.strip_prefix(kind).unwrap_or_default();
        // Both keyspaces hold one row a queue, by tenant and name.
        let prefix = keys::queues_prefix(tenant);
        let from = keys::queues(tenant, before);
        let mut bad = None;
        r.scan_raw(ks, &from, &prefix, usize::MAX, &mut |k, v| {
            let Some((queue, _)) = keys::read_name(k, prefix.len()) else {
                bad = Some("queue name in key".to_string());
                return false;
            };
            // The last one of the page before.
            if queue == before {
                return true;
            }
            let ns = match ks {
                Keyspace::EphConfig => rows::eph_config_decode(v)
                    .map(|row| owner::namespace_of_eph_options(&row.options)),
                _ => rows::queue_decode(v).map(|cfg| cfg.namespace.unwrap_or_default()),
            };
            match ns {
                Ok(ns) => page.look(format!("{kind}{queue}"), &ns),
                Err(e) => {
                    bad = Some(e.to_string());
                    false
                }
            }
        })?;
        if let Some(why) = bad {
            return Err(StoreError::corrupt(ks, why));
        }
    }
    Ok((page.names, page.more.then_some(page.last)))
}

/// The rows of `tenant`'s directory after key `after` (empty: from the
/// first), at most `limit`; with the last key, when there is more. `fresh`:
/// whether a row written at a time (µs) is [`DirectoryRow::fresh`].
pub fn directory_in<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    after: &str,
    limit: usize,
    fresh: &dyn Fn(i64) -> bool,
) -> StoreResult<(Vec<DirectoryRow>, Option<String>)> {
    let mut out: Vec<DirectoryRow> = Vec::new();
    let mut more = false;
    r.scan_kv(
        tenant,
        crate::namespaces::CATALOG_KV_NS,
        "",
        (!after.is_empty()).then_some(after),
        usize::MAX,
        &mut |key, row| {
            more = out.len() == limit.max(1);
            if !more {
                out.push(DirectoryRow {
                    key: key.to_string(),
                    value: String::from_utf8_lossy(&row.value).into_owned(),
                    version: row.version,
                    fresh: fresh(row.updated_at_us),
                });
            }
            !more
        },
    )?;
    let next = out.last().filter(|_| more).map(|row| row.key.clone());
    Ok((out, next))
}

/// An owner row on the wire of a move's calls (postcard) as its JSON text:
/// the row skips its empty fields, which only a self-describing format
/// reads back.
mod owner_json {
    use super::OwnerRow;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(row: &OwnerRow, s: S) -> Result<S::Ok, S::Error> {
        serde_json::to_string(row)
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<OwnerRow, D::Error> {
        let text = String::deserialize(d)?;
        serde_json::from_str(&text).map_err(serde::de::Error::custom)
    }
}

/// [`owner_json`] for an optional row.
mod owner_json_opt {
    use super::OwnerRow;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(row: &Option<OwnerRow>, s: S) -> Result<S::Ok, S::Error> {
        row.as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<OwnerRow>, D::Error> {
        let text = Option::<String>::deserialize(d)?;
        text.map(|t| serde_json::from_str(&t))
            .transpose()
            .map_err(serde::de::Error::custom)
    }
}
