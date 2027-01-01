//! Namespace routing for a node that runs namespace groups
//! (`QUEEN_NAMESPACE_GROUPS`, `crate::namespaces`, PLAN_NAMESPACES.md phase 1).
//!
//! Without namespace groups the router places every call on its tenant's
//! group, as it always did ([`GroupRouter::namespaces_on`] is false). With
//! them a call goes where the objects it names live:
//!
//! - a queue, to the group of its namespace: the one its configure named
//!   (`.namespace()`), when that namespace lives in another group (the
//!   queue's catalog row, written before the queue is made); else the
//!   default group. A queue's name says nothing about its namespace;
//! - a KV op, to the group of the namespace its KV namespace is;
//! - an ack item, to the group that gave out its lease
//!   ([`GroupRouter::group_of_lease_id`]), else to the one that made its
//!   partition; a renew, to its lease's;
//! - a discovery pop, to the group of the namespace it discovers;
//! - anything of none of these, to the tenant's default group.
//!
//! # The catalog cache
//!
//! Namespace placements and queue rows are read from the tenant's catalog
//! (in its default group) and kept here per tenant ([`Catalogs`]). A placement
//! changes when its namespace moves, and a queue's row goes when the queue is
//! deleted, so the cache can be old, by any age: it is used at once, and read
//! again in the background once it is older than [`CATALOG_TTL`]. What keeps
//! an answer true is the group: it serves what is there and refuses the rest
//! (`real/here.rs`), naming the group to ask when it knows it
//! ([`WrongGroup`]). The router learns from the refusal, or reads the catalog
//! when the group could not tell, and sends the call again ([`Way`],
//! [`REROUTES`] times at most).
//!
//! A thing no catalog names (a partition or a dead letter by its id, a lease)
//! is looked for: each group is asked until one has it (for acks: `acks.rs`).
//!
//! # Several groups in one call
//!
//! A push or an ack batch is a list of independent items: it is cut by group,
//! each part sent to its group, and the answers put back in item order. A KV
//! call, a timer call and a transaction are each one atomic unit: over
//! several groups they are refused with [`CROSS_NAMESPACE`] — phase 3 of the
//! plan is what commits across groups.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Map, Value};

use crate::namespaces::{self, PlacementRow, QueueRow, WrongGroup, CATALOG_KV_NS, CROSS_NAMESPACE};
use crate::rsm::facade::answer_permit::{self, RESERVE_WAIT};
use crate::rsm::facade::{
    ApiOut, ApiReq, ChangedAsk, ConnectorAt, ConnectorHome, Deadline, KvCaps, KvFailure, KvListReq,
    KvOut, KvReq, KvUsage, PartitionsChanged, PushOut, PushReq, RecordFetch, RecordPush,
    RecordPushed, RecordsFetched, RecordsHeld, RenewOut, RenewReq, ReqCtx, Rsm, RsmError,
    TimerReadOut, TimersAllReq, TimersOut, TimersReq, TxnOut, TxnReq,
};

use super::super::real::{
    PUSH_BINARY_FRAMES, PUSH_BINARY_MAGIC, PUSH_BINARY_SHORT, PUSH_BINARY_TXN, PUSH_BINARY_ZSTD,
};
use super::super::txn_body::{self, FrameGroup, TxnBody};
use super::series::{self, Joined};
use super::{GroupRouter, UNKNOWN};

mod acks;
mod names;

use acks::{lent_lease, Places, Stray};
use names::Named;

/// How long a tenant's cached catalog is used before it is read again (in
/// the background: the stale copy keeps routing meanwhile).
pub(super) const CATALOG_TTL: Duration = Duration::from_secs(10);

/// The catalog's row of a declared ephemeral queue is this, then its name.
const EPH_ROW: &str = "eph/";

/// A transaction across namespaces that a sub-cluster of one node would
/// take part in (PLAN_GROUPS_AND_MOVES.md, part 2).
pub const SINGLE_NODE_CROSS_STEP: &str = "single_node_cross_step";

/// The first key a KV op of a call names (`key`, `keys[0]` or `prefix`):
/// what a lock's alias is judged by.
fn op_first_key(op: &Value) -> Option<&str> {
    op.get("key")
        .and_then(Value::as_str)
        .or_else(|| {
            op.get("keys")
                .and_then(|k| k.get(0))
                .and_then(Value::as_str)
        })
        .or_else(|| op.get("prefix").and_then(Value::as_str))
}

/// A step whose decision would sit on a sub-cluster of one node while a
/// bigger one takes part: refused even where one-node sub-clusters may take
/// part, so a step's outcome is never on one disk when a safer place exists
/// (part 11). The decision group stays the lowest of the step's groups, the
/// rule every router and resolver shares.
pub const SINGLE_NODE_DECIDER: &str = "single_node_decider";

/// The group that decides step `step` across `groups`: one of them by the
/// step id's hash, so the decisions of the steps between the same
/// sub-clusters spread over all of them. Until 2026-12-20 the lowest decided
/// every step: sub-cluster 0 took all the decisions of every step between it
/// and sub-cluster 1, a raft commit each. A one-node sub-cluster decides only
/// when no bigger one takes part: its one copy would be the only record of
/// the outcome (`nodes_of`: `0` for not known, taken as bigger). `None` for
/// no groups.
pub(super) fn step_decider(
    step: &str,
    groups: &[usize],
    nodes_of: impl Fn(usize) -> usize,
) -> Option<usize> {
    let mut gs: Vec<usize> = groups.to_vec();
    gs.sort_unstable();
    gs.dedup();
    if gs.iter().any(|g| nodes_of(*g) != 1) {
        gs.retain(|g| nodes_of(*g) != 1);
    }
    if gs.is_empty() {
        return None;
    }
    let h = xxhash_rust::xxh3::xxh3_64(step.as_bytes());
    Some(gs[(h % gs.len() as u64) as usize])
}

/// Part 2's and part 11's refusals of a step over `groups`, decided in
/// `decider`, by how many nodes each sub-cluster has (`0`: not known, not
/// judged). `allowed`: `QUEEN_SINGLE_NODE_CROSS_STEPS=1`.
pub(crate) fn single_node_refusal(
    groups: &[usize],
    decider: usize,
    nodes_of: impl Fn(usize) -> usize,
    allowed: bool,
) -> Option<RsmError> {
    let one = groups.iter().copied().find(|g| nodes_of(*g) == 1)?;
    if !allowed {
        return Some(RsmError::Rejected {
            code: SINGLE_NODE_CROSS_STEP.into(),
            message: format!(
                "sub-cluster {one} has one node: it takes no part in a transaction across \
                 namespaces (QUEEN_SINGLE_NODE_CROSS_STEPS=1 allows it)"
            ),
        });
    }
    if nodes_of(decider) == 1 && groups.iter().any(|g| nodes_of(*g) > 1) {
        return Some(RsmError::Rejected {
            code: SINGLE_NODE_DECIDER.into(),
            message: format!(
                "this transaction would be decided in sub-cluster {decider}, which has one node, \
                 while a sub-cluster with more takes part: number the one-node sub-clusters above \
                 the others, or keep the namespaces together"
            ),
        });
    }
    None
}

/// How many prepared steps the resolver reads at a time ([`GroupRouter::resolve_cross_steps`]).
const RESOLVE_PAGE: usize = 1000;

/// How often the resolver looks for prepared steps past their deadline.
const RESOLVE_EVERY: Duration = Duration::from_secs(1);

/// How many prepared steps the resolver settles at once: a step whose
/// decision group does not answer holds up only itself.
const RESOLVE_AT_ONCE: usize = 32;

/// The deadline of one step's settling (its reads, decision and finish): a
/// call to a group that does not answer gives up soon, and the next look
/// tries again with what the router learned meanwhile.
const RESOLVE_BUDGET: Duration = Duration::from_secs(3);

/// A tenant's cached catalog no call used for this long is dropped.
pub(super) const CATALOG_IDLE: Duration = Duration::from_secs(600);

/// How many times a call refused for living in another group is sent again,
/// each time to the group the refusal named.
pub(super) const REROUTES: usize = 4;

/// How long a finished step's forget may take, once its caller has its answer
/// ([`GroupRouter::forget_step_later`]).
const FORGET_BUDGET: Duration = Duration::from_secs(10);

/// The text a refusal of the namespace fence carries (`WrongGroup::message`):
/// what a push answer's refused item is searched for.
const WRONG_MARK: &str = "wrong_group: not in this raft group; ";

// ---------------------------------------------------------------------------
// The catalog cache
// ---------------------------------------------------------------------------

/// One tenant's catalog as this node last read it.
#[derive(Clone, Debug, Default)]
pub(super) struct Catalog {
    /// Declared namespace → its group.
    namespaces: HashMap<String, usize>,
    /// KV namespace, and lock name, → the namespace an alias row gives it
    /// (part 5).
    kv_aliases: HashMap<String, String>,
    lock_aliases: HashMap<String, String>,
    /// Declared namespace → its placement's version (an owner row's; 1 for
    /// a row without one). A refusal naming an older one is not learned.
    versions: HashMap<String, u64>,
    /// Queue with a row → its home namespace.
    queues: HashMap<String, String>,
    /// Declared ephemeral queue with an `eph/<queue>` row → its home namespace.
    eph_queues: HashMap<String, String>,
}

impl Catalog {
    /// The catalog a page of rows of `queen-catalog` holds.
    fn add_rows(&mut self, rows: &[Value]) {
        for row in rows {
            let (Some(key), Some(value)) =
                (row.get("key").and_then(Value::as_str), row.get("value"))
            else {
                continue;
            };
            if let Some(rest) = key.strip_prefix("alias/") {
                let named = value.get("namespace").and_then(Value::as_str);
                match (rest.split_once('/'), named) {
                    (Some((namespaces::ALIAS_KV, name)), Some(ns)) => {
                        self.kv_aliases.insert(name.to_string(), ns.to_string());
                    }
                    (Some((namespaces::ALIAS_LOCK, name)), Some(ns)) => {
                        self.lock_aliases.insert(name.to_string(), ns.to_string());
                    }
                    _ => {}
                }
            } else if let Some(ns) = key.strip_prefix("ns/") {
                if let Some(p) = PlacementRow::from_json(value) {
                    self.namespaces.insert(ns.to_string(), p.group);
                    let v = value.get("version").and_then(Value::as_u64).unwrap_or(1);
                    self.versions.insert(ns.to_string(), v);
                }
            } else if let Some(q) = key.strip_prefix("q/") {
                if let Some(r) = QueueRow::from_json(value) {
                    self.queues.insert(q.to_string(), r.namespace);
                }
            } else if let Some(q) = key.strip_prefix(EPH_ROW) {
                if let Some(r) = QueueRow::from_json(value) {
                    self.eph_queues.insert(q.to_string(), r.namespace);
                }
            }
        }
    }

    /// What refusal `w`, which named the namespace's own group, teaches: the
    /// placement, and the queue's row when its home is not its name's.
    fn learn(&mut self, w: &WrongGroup) {
        let Some(ns) = &w.namespace else {
            return;
        };
        if let Some(v) = w.version {
            self.versions.insert(ns.clone(), v);
        }
        self.namespaces.insert(ns.clone(), w.group);
        if let Some(q) = w.queue.as_ref().filter(|_| !ns.is_empty()) {
            self.queues.insert(q.clone(), ns.clone());
        }
    }

    /// Whether `w` has nothing to teach: what it says is here, or it is older
    /// than what is here (rule 4: an older placement never replaces a newer
    /// one).
    fn knows(&self, w: &WrongGroup) -> bool {
        let Some(ns) = &w.namespace else {
            return true;
        };
        let have = self.versions.get(ns).copied();
        if w.version.is_some() && w.version < have {
            return true;
        }
        let queue = w.queue.as_ref().filter(|_| !ns.is_empty());
        self.namespaces.get(ns) == Some(&w.group)
            && (w.version.is_none() || w.version == have)
            && queue.is_none_or(|q| self.queues.get(q) == Some(ns))
    }

    /// The namespace a KV op of `kv_ns` (first key `key`) belongs to: an
    /// alias's for the KV namespace or the lock a key is a permit of; else
    /// the KV namespace's own.
    pub(super) fn kv_namespace<'a>(&'a self, kv_ns: &'a str, key: Option<&str>) -> &'a str {
        if let Some(ns) = self.kv_aliases.get(kv_ns) {
            return ns;
        }
        if kv_ns == namespaces::LOCKS_KV_NS {
            if let Some(ns) = key
                .and_then(namespaces::lock_name_of_key)
                .and_then(|name| self.lock_aliases.get(name))
            {
                return ns;
            }
        }
        namespaces::namespace_of_kv_ns(kv_ns)
    }

    /// The namespace of `queue`: the one its configure named, when that
    /// namespace lives in another group than the default (its row); else the
    /// default namespace. A queue's name says nothing about it.
    pub(super) fn home<'a>(&'a self, queue: &'a str) -> &'a str {
        self.queues
            .get(queue)
            .map(String::as_str)
            .unwrap_or(namespaces::DEFAULT)
    }

    /// The namespace of declared ephemeral queue `queue`, or default.
    fn eph_home<'a>(&'a self, queue: &'a str) -> &'a str {
        self.eph_queues
            .get(queue)
            .map(String::as_str)
            .unwrap_or(namespaces::DEFAULT)
    }
}

struct Cached {
    /// Swapped whole when the catalog is read again or a refusal teaches it
    /// something.
    catalog: arc_swap::ArcSwap<Catalog>,
    /// When it was last read off its group ([`now_ms`]); [`NEVER_READ`] for
    /// one made of what refusals taught.
    read_at: AtomicU64,
    refreshing: AtomicBool,
    /// When a call last used it ([`now_ms`], stored at most every
    /// [`USED_EVERY_MS`]: every call of every core reads it): a tenant unused
    /// for [`CATALOG_IDLE`] is dropped ([`Catalogs::drop_idle`]).
    used: AtomicU64,
}

/// [`Cached::read_at`] of a catalog no group was asked for yet.
const NEVER_READ: u64 = u64::MAX;

impl Cached {
    fn new(catalog: Arc<Catalog>, now: u64) -> Cached {
        Cached {
            catalog: arc_swap::ArcSwap::new(catalog),
            read_at: AtomicU64::new(now),
            refreshing: AtomicBool::new(false),
            used: AtomicU64::new(now),
        }
    }
}

/// How often a call stores that it used a tenant's catalog: often enough for
/// [`CATALOG_IDLE`], rarely enough that the cores reading it on nearly every
/// request do not fight over its cache line.
const USED_EVERY_MS: u64 = 10;

/// Milliseconds since this process first asked: the catalog cache's clock.
fn now_ms() -> u64 {
    static EPOCH: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
    EPOCH.elapsed().as_millis() as u64
}

/// Every tenant's cached catalog. Nearly every request reads it, on every
/// core, with no lock: the tenants are a map swapped whole when one is added
/// or dropped, and each tenant's catalog is swapped on its own. Writers are
/// rare (a read every [`CATALOG_TTL`], a refusal, an idle sweep) and take
/// `write` among themselves, so none loses another's change; readers never
/// take it.
#[derive(Default)]
pub(super) struct Catalogs {
    by_tenant: arc_swap::ArcSwap<HashMap<String, Arc<Cached>>>,
    /// Each tenant's learned home (`namespaces[""]` of its cached catalog,
    /// with its version), kept apart for [`Catalogs::home_of`].
    homes: arc_swap::ArcSwap<HashMap<String, (usize, u64)>>,
    write: std::sync::Mutex<()>,
}

/// The home a catalog names (`namespaces[""]`), with its version.
fn home_in(cat: &Catalog) -> Option<(usize, u64)> {
    let g = *cat.namespaces.get("")?;
    Some((g, cat.versions.get("").copied().unwrap_or(1)))
}

impl Catalogs {
    fn writing(&self) -> std::sync::MutexGuard<'_, ()> {
        self.write.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Keep `tenant`'s learned home in step with its cached catalog (under
    /// `write`): a new map only when it changed.
    fn set_home(&self, tenant: &str, home: Option<(usize, u64)>) {
        let cur = self.homes.load();
        if cur.get(tenant).copied() == home {
            return;
        }
        let mut next = (**cur).clone();
        match home {
            Some(h) => {
                next.insert(tenant.to_string(), h);
            }
            None => {
                next.remove(tenant);
            }
        }
        self.homes.store(Arc::new(next));
    }

    /// `tenant`'s cached catalog and how long ago it was read off its group.
    fn get(&self, tenant: &str) -> Option<(Arc<Catalog>, Duration)> {
        let map = self.by_tenant.load();
        let c = map.get(tenant)?;
        let now = now_ms();
        if now.saturating_sub(c.used.load(Ordering::Relaxed)) >= USED_EVERY_MS {
            c.used.store(now, Ordering::Relaxed);
        }
        let age = match c.read_at.load(Ordering::Relaxed) {
            NEVER_READ => Duration::MAX,
            at => Duration::from_millis(now.saturating_sub(at)),
        };
        Some((c.catalog.load_full(), age))
    }

    /// Drop the tenants no call used for `idle`: a tenant seen once is not
    /// kept, and read again every [`CATALOG_TTL`], for the life of the
    /// process (2026-12-17). Its next call reads its catalog again.
    pub(super) fn drop_idle(&self, idle: Duration) -> usize {
        let _w = self.writing();
        let cut = now_ms().saturating_sub(idle.as_millis() as u64);
        let cur = self.by_tenant.load_full();
        let (keep, gone): (Vec<_>, Vec<_>) = cur
            .iter()
            .partition(|(_, c)| c.used.load(Ordering::Relaxed) >= cut);
        if gone.is_empty() {
            return 0;
        }
        for (t, _) in &gone {
            self.set_home(t, None);
        }
        let next: HashMap<String, Arc<Cached>> = keep
            .into_iter()
            .map(|(t, c)| (t.clone(), c.clone()))
            .collect();
        self.by_tenant.store(Arc::new(next));
        gone.len()
    }

    fn put(&self, tenant: &str, catalog: Arc<Catalog>) {
        let _w = self.writing();
        let now = now_ms();
        let map = self.by_tenant.load();
        if let Some(c) = map.get(tenant) {
            c.catalog.store(catalog.clone());
            c.read_at.store(now, Ordering::Relaxed);
            c.refreshing.store(false, Ordering::Release);
            c.used.store(now, Ordering::Relaxed);
        } else {
            let mut next = (**map).clone();
            next.insert(
                tenant.to_string(),
                Arc::new(Cached::new(catalog.clone(), now)),
            );
            self.by_tenant.store(Arc::new(next));
        }
        self.set_home(tenant, home_in(&catalog));
    }

    /// Mark `tenant`'s copy as being read again: `false` when it already is.
    fn begin_refresh(&self, tenant: &str) -> bool {
        self.by_tenant.load().get(tenant).is_some_and(|c| {
            c.refreshing
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        })
    }

    fn end_refresh(&self, tenant: &str) {
        if let Some(c) = self.by_tenant.load().get(tenant) {
            c.refreshing.store(false, Ordering::Release);
        }
    }

    /// The tenant's learned home sub-cluster and version from its `ns/` row
    /// (or a `WrongGroup` home redirect), when known: no lock.
    pub(super) fn home_of(&self, tenant: &str) -> Option<(usize, u64)> {
        self.homes.load().get(tenant).copied()
    }

    /// [`Catalog::learn`] in `tenant`'s cached catalog.
    fn learn(&self, tenant: &str, w: &WrongGroup) -> Arc<Catalog> {
        self.learn_all(tenant, [w])
    }

    /// [`Catalogs::learn`] for a refusal of an ephemeral request: the queue it
    /// names, if it names one, is a declared ephemeral queue. In the default
    /// namespace: one that is not declared (any more).
    fn learn_ephemeral(&self, tenant: &str, w: &WrongGroup) {
        let place = WrongGroup {
            queue: None,
            ..w.clone()
        };
        self.learn(tenant, &place);
        let (Some(queue), Some(ns)) = (&w.queue, &w.namespace) else {
            return;
        };
        let _w = self.writing();
        let map = self.by_tenant.load();
        let Some(cached) = map.get(tenant) else {
            return;
        };
        let mut cat = cached.catalog.load_full();
        let named = (!ns.is_empty()).then_some(ns);
        if cat.eph_queues.get(queue) != named {
            let rows = &mut Arc::make_mut(&mut cat).eph_queues;
            match named {
                Some(ns) => rows.insert(queue.clone(), ns.clone()),
                None => rows.remove(queue),
            };
            cached.catalog.store(cat);
        }
    }

    /// [`Catalogs::learn`] for many refusals. The catalog is copied once for
    /// all of them, and not at all when they have nothing to teach: one move
    /// has many calls refused, and each message of a push on its own.
    fn learn_all<'w>(
        &self,
        tenant: &str,
        wrong: impl IntoIterator<Item = &'w WrongGroup>,
    ) -> Arc<Catalog> {
        let _w = self.writing();
        let map = self.by_tenant.load();
        let cached = match map.get(tenant) {
            Some(c) => c.clone(),
            None => {
                // Made of these rows only: due to be read whole.
                let c = Arc::new(Cached::new(Arc::new(Catalog::default()), now_ms()));
                c.read_at.store(NEVER_READ, Ordering::Relaxed);
                let mut next = (**map).clone();
                next.insert(tenant.to_string(), c.clone());
                self.by_tenant.store(Arc::new(next));
                c
            }
        };
        let had = cached.catalog.load_full();
        let mut cat = had.clone();
        for w in wrong {
            if !cat.knows(w) {
                // The first one makes the copy, the others go into it.
                Arc::make_mut(&mut cat).learn(w);
            }
        }
        if !Arc::ptr_eq(&had, &cat) {
            cached.catalog.store(cat.clone());
            self.set_home(tenant, home_in(&cat));
        }
        cat
    }
}

/// Read `tenant`'s whole catalog off its default group `d`: committed rows,
/// at the cluster's read index.
async fn read_catalog(d: &dyn Rsm, ctx: &ReqCtx) -> Result<Catalog, String> {
    let mut cat = Catalog::default();
    let mut after: Option<String> = None;
    loop {
        let page = d
            .kv_list(
                ctx.clone(),
                KvListReq {
                    namespace: CATALOG_KV_NS.to_string(),
                    prefix: String::new(),
                    after: after.clone(),
                    limit: Some(1000),
                    keys_only: false,
                    include_expired: false,
                },
            )
            .await
            .map_err(|e| format!("{e:?}"))?;
        let v: Value = serde_json::from_str(&page).map_err(|e| e.to_string())?;
        if let Some(rows) = v.get("rows").and_then(Value::as_array) {
            cat.add_rows(rows);
        }
        let next = v
            .get("nextAfter")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        match next {
            Some(n) if v.get("truncated").and_then(Value::as_bool) == Some(true) => after = Some(n),
            _ => return Ok(cat),
        }
    }
}

/// Whether the catalog off group `d` has the row `eph/<queue>`: at the
/// cluster's read index, as [`read_catalog`].
async fn has_eph_row(d: &dyn Rsm, ctx: &ReqCtx, queue: &str) -> Result<bool, String> {
    let key = format!("{EPH_ROW}{queue}");
    let page = d
        .kv_list(
            ctx.clone(),
            KvListReq {
                namespace: CATALOG_KV_NS.to_string(),
                // The first key with this prefix is the key itself, if it is
                // there.
                prefix: key.clone(),
                after: None,
                limit: Some(1),
                keys_only: true,
                include_expired: false,
            },
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    let v: Value = serde_json::from_str(&page).map_err(|e| e.to_string())?;
    let first = v
        .get("rows")
        .and_then(Value::as_array)
        .and_then(|rows| rows.first());
    Ok(first.is_some_and(|row| row.get("key").and_then(Value::as_str) == Some(key.as_str())))
}

// ---------------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------------

/// The namespace fence's refusal in a facade's error, if that is what it is.
pub(super) fn wrong_of_rsm(e: &RsmError) -> Option<WrongGroup> {
    match e {
        RsmError::Rejected { code, message } if code == namespaces::WRONG_GROUP => {
            WrongGroup::parse(message)
        }
        _ => None,
    }
}

/// The group that gave the position a feed read asks for, when the group the
/// namespace is in says that it is from before it came there.
fn feed_before(out: &Result<ApiOut, RsmError>) -> Option<usize> {
    match out {
        Err(RsmError::Rejected { code, message }) if code == namespaces::FEED_BEFORE => {
            WrongGroup::parse(message).map(|w| w.group)
        }
        _ => None,
    }
}

/// An error that can say that the call's objects live in another group.
pub(super) trait Elsewhere: From<RsmError> {
    fn elsewhere(&self) -> Option<WrongGroup>;
}

impl Elsewhere for RsmError {
    fn elsewhere(&self) -> Option<WrongGroup> {
        wrong_of_rsm(self)
    }
}

impl From<RsmError> for KvFailure {
    fn from(e: RsmError) -> KvFailure {
        KvFailure::Rsm(e)
    }
}

impl Elsewhere for KvFailure {
    fn elsewhere(&self) -> Option<WrongGroup> {
        wrong_of_kv(self)
    }
}

/// Why a call cut by group ends early: an error, or one group's answer that
/// is not a success, which is then the call's.
enum Stop {
    Error(RsmError),
    Answer(ApiOut),
}

impl From<RsmError> for Stop {
    fn from(e: RsmError) -> Stop {
        Stop::Error(e)
    }
}

impl Elsewhere for Stop {
    fn elsewhere(&self) -> Option<WrongGroup> {
        match self {
            Stop::Error(e) => wrong_of_rsm(e),
            Stop::Answer(_) => None,
        }
    }
}

fn wrong_of_kv(e: &KvFailure) -> Option<WrongGroup> {
    match e {
        KvFailure::Invalid { reason, detail, .. } if reason == namespaces::WRONG_GROUP => {
            WrongGroup::parse(detail)
        }
        KvFailure::Rsm(e) => wrong_of_rsm(e),
        _ => None,
    }
}

/// The refusal of an atomic call whose objects live in several groups.
fn cross_namespace(what: &str) -> RsmError {
    RsmError::Rejected {
        code: CROSS_NAMESPACE.to_string(),
        message: format!(
            "{what} names objects of namespaces that live in different raft groups: one call \
             commits in one group (steps across namespaces are a later release)"
        ),
    }
}

/// A call that was refused for living elsewhere every time it was sent.
fn lost_its_way() -> RsmError {
    RsmError::Retry { leader_hint: None }
}

// ---------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------

/// How long a call refused again waits before it is sent again (twice as long
/// the next time): while a namespace changes hands, a member that has not
/// applied it yet and the group the namespace left name each other.
const REROUTE_PAUSE: Duration = Duration::from_millis(20);

/// A call on its way to the group that serves it: what it goes by, and what
/// the refusals it met taught it.
struct Way<'r> {
    router: &'r GroupRouter,
    cat: Arc<Catalog>,
    /// What it is sent with: [`ReqCtx::placed_here`] once the catalog was
    /// read for it.
    ctx: ReqCtx,
    refused: usize,
}

impl Way<'_> {
    /// Groups refused the call, or parts of it: the placements they named go
    /// into its catalog. `true` when one of them could not tell, so the
    /// catalog must be read ([`Way::look_up`]). An error after [`REROUTES`]
    /// refusals.
    async fn learn(&mut self, wrong: &[WrongGroup]) -> Result<bool, RsmError> {
        self.refused += 1;
        if self.refused == REROUTES {
            return Err(lost_its_way());
        }
        if self.refused > 1 {
            tokio::time::sleep(REROUTE_PAUSE * (self.refused as u32 - 1)).await;
        }
        self.ctx.placed_here = false;
        let (placed, vague): (Vec<_>, Vec<_>) = wrong.iter().partition(|w| w.placed);
        if !placed.is_empty() {
            self.cat = self.router.catalogs.learn_all(&self.ctx.tenant, placed);
        }
        Ok(!vague.is_empty())
    }

    /// Read the catalog for this call: the group it names then is the one
    /// that says what exists. `false` when it cannot be read: the call keeps
    /// what it had, and nothing may be refused for good by that.
    async fn look_up(&mut self) -> bool {
        let read = self.router.read_home(&self.ctx).await;
        let found = read.is_some();
        if let Some(cat) = read {
            self.cat = cat;
            self.ctx.placed_here = true;
        }
        found
    }
}

impl GroupRouter {
    /// Whether this node runs namespace groups, or does not know yet whether it
    /// does ([`GroupRouter::knows_all`]): only then is a call placed by the
    /// objects it names rather than by its tenant.
    pub(super) fn namespaces_on(&self) -> bool {
        !self.knows_all() || self.group_count() > self.tenant_groups
    }

    /// `ctx.tenant`'s catalog: the cached copy, read again in the background
    /// once it is older than [`CATALOG_TTL`]; read now when there is none.
    pub(super) async fn catalog(&self, ctx: &ReqCtx) -> Arc<Catalog> {
        let d = self.default_group(&ctx.tenant);
        if let Some((cat, age)) = self.catalogs.get(&ctx.tenant) {
            if age >= CATALOG_TTL && self.catalogs.begin_refresh(&ctx.tenant) {
                let (group, cats, ctx) = (self.group(d), self.catalogs.clone(), ctx.clone());
                tokio::spawn(async move {
                    match read_catalog(&*group, &ctx).await {
                        Ok(cat) => cats.put(&ctx.tenant, Arc::new(cat)),
                        Err(e) => {
                            tracing::debug!(target: "rsm", tenant = %ctx.tenant, error = %e, "namespaces: the catalog was not read again; the cached copy stays");
                            cats.end_refresh(&ctx.tenant);
                        }
                    }
                });
            }
            return cat;
        }
        self.reload_catalog(ctx).await
    }

    /// [`GroupRouter::read_home`]; a read that fails leaves what was cached
    /// (or nothing: every call then goes to the default group, which refuses
    /// with the right group what it does not hold).
    pub(super) async fn reload_catalog(&self, ctx: &ReqCtx) -> Arc<Catalog> {
        match self.read_home(ctx).await {
            Some(cat) => cat,
            None => self
                .catalogs
                .get(&ctx.tenant)
                .map(|(c, _)| c)
                .unwrap_or_default(),
        }
    }

    /// Read `ctx.tenant`'s catalog now, following any `ns/` home redirect to
    /// the tenant's active home sub-cluster, and keep it. `None` when it
    /// cannot be read.
    async fn read_home(&self, ctx: &ReqCtx) -> Option<Arc<Catalog>> {
        let mut d = self.default_group(&ctx.tenant);
        for _ in 0..4 {
            match read_catalog(&*self.group(d), ctx).await {
                Ok(cat) => {
                    if let Some(&next) = cat
                        .namespaces
                        .get("")
                        .filter(|&&g| g != d && g < self.group_count())
                    {
                        d = next;
                        continue;
                    }
                    let cat = Arc::new(cat);
                    self.catalogs.put(&ctx.tenant, cat.clone());
                    return Some(cat);
                }
                Err(e) => {
                    tracing::debug!(target: "rsm", tenant = %ctx.tenant, error = %e, "namespaces: the catalog could not be read");
                    return None;
                }
            }
        }
        None
    }

    /// `ctx.tenant`'s catalog, read now, for what this node says by itself: a
    /// refusal, or where a namespace is. When it cannot be read, the call is to
    /// be sent again.
    ///
    /// Until 2026-12-25 the node then went by its old copy, or by none, and
    /// that was the answer for good. A stream's two queues, one of which this
    /// node had not heard of yet, were "in two sub-clusters" while the home had
    /// no leader (Jepsen mv-streams-lz-kill).
    pub(super) async fn catalog_now(&self, ctx: &ReqCtx) -> Result<Arc<Catalog>, RsmError> {
        self.read_home(ctx).await.ok_or_else(lost_its_way)
    }

    async fn way(&self, ctx: &ReqCtx) -> Way<'_> {
        Way {
            router: self,
            cat: self.catalog(ctx).await,
            ctx: ctx.clone(),
            refused: 0,
        }
    }

    /// What a [`WrongGroup`] refusal teaches, and the catalog to route with
    /// next: the named group when it is the namespace's own (read off a
    /// committed row), else a fresh read of the catalog.
    async fn learn(&self, ctx: &ReqCtx, w: &WrongGroup) -> Arc<Catalog> {
        if w.placed {
            self.catalogs.learn(&ctx.tenant, w)
        } else {
            self.reload_catalog(ctx).await
        }
    }

    /// [`GroupRouter::learn`] for all the refusals that one round of a call
    /// met. However many they are, the catalog is read once at most, for all
    /// that could not say where to go. Those that could go in after it: what
    /// was read can be older than they are.
    async fn learn_all(&self, ctx: &ReqCtx, wrong: &HashSet<WrongGroup>) -> Arc<Catalog> {
        let (placed, vague): (Vec<_>, Vec<_>) = wrong.iter().partition(|w| w.placed);
        if !vague.is_empty() {
            let cat = self.reload_catalog(ctx).await;
            if placed.is_empty() {
                return cat;
            }
        }
        self.catalogs.learn_all(&ctx.tenant, placed)
    }

    /// The group that namespace `ns` lives in, or [`UNKNOWN`] when this node has
    /// no way to it yet: a sub-cluster that has just joined.
    pub(super) fn group_of_ns(&self, cat: &Catalog, tenant: &str, ns: &str) -> usize {
        match cat.namespaces.get(ns).or_else(|| cat.namespaces.get("")) {
            Some(g) if *g < self.group_count() => *g,
            Some(_) => UNKNOWN,
            None => self.default_group(tenant),
        }
    }

    pub(super) fn group_of_queue(&self, cat: &Catalog, tenant: &str, queue: &str) -> usize {
        self.group_of_ns(cat, tenant, cat.home(queue))
    }

    pub(super) fn group_of_eph_queue(&self, cat: &Catalog, tenant: &str, queue: &str) -> usize {
        self.group_of_ns(cat, tenant, cat.eph_home(queue))
    }

    fn group_of_kv_ns(&self, cat: &Catalog, tenant: &str, kv_ns: &str, key: Option<&str>) -> usize {
        self.group_of_ns(cat, tenant, cat.kv_namespace(kv_ns, key))
    }

    /// Whether calls can be sent to group `g`: this node runs it, or the
    /// catalog lists it and it is not retired.
    pub(super) fn in_service(&self, g: usize) -> bool {
        match &self.cluster {
            _ if g >= self.group_count() => false,
            Some(view) if !self.is_local(g) => view.retired(g) == Some(false),
            _ => true,
        }
    }

    /// The group to ask first about a partition id as a client sends it (a
    /// decimal string): the one that made the partition, by the id's range. An
    /// id below every range was made by a tenant's own group, which can be any
    /// of them: the tenant's home of today is asked first, as it took the
    /// home's partitions along when it moved.
    pub(super) fn group_of_pid_text(&self, tenant: &str, pid: &str) -> usize {
        pid.trim()
            .parse::<u64>()
            .ok()
            .and_then(namespaces::group_of_pid)
            .filter(|g| self.in_service(*g))
            .unwrap_or_else(|| self.default_group(tenant))
    }

    /// The group to ask first about a lease id: the one that gave out the
    /// lease, by its tag. A lease without a tag is one of the group that the
    /// tenant's name places it in: a tenant's own group tags no lease
    /// (`RaftFacade::mint_lease_id`), and it stays that group when the
    /// tenant's home moves. Until 2026-12-23 the home of today was taken for
    /// it (`acks.rs`).
    pub(super) fn group_of_lease_id(&self, tenant: &str, lease: &str) -> usize {
        let own = || super::group_of(tenant, self.tenant_groups, &self.overrides);
        Some(namespaces::group_of_lease(lease).unwrap_or_else(own))
            .filter(|g| self.in_service(*g))
            .unwrap_or_else(|| self.default_group(tenant))
    }

    /// Send a call to the one group `route` names in the tenant's catalog;
    /// one refused for living elsewhere is sent again where the refusal
    /// points.
    pub(super) async fn routed<T, E, F, Fut>(
        &self,
        ctx: &ReqCtx,
        route: impl Fn(&GroupRouter, &Catalog) -> Result<usize, E>,
        call: F,
    ) -> Result<T, E>
    where
        E: Elsewhere,
        F: Fn(Arc<dyn Rsm>, ReqCtx) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let answered = self.routed_at(ctx, route, call).await;
        answered.map(|(_, out)| out)
    }

    /// [`GroupRouter::routed`] with the group that answered.
    async fn routed_at<T, E, F, Fut>(
        &self,
        ctx: &ReqCtx,
        route: impl Fn(&GroupRouter, &Catalog) -> Result<usize, E>,
        call: F,
    ) -> Result<(usize, T), E>
    where
        E: Elsewhere,
        F: Fn(Arc<dyn Rsm>, ReqCtx) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let mut way = self.way(ctx).await;
        loop {
            let g = match route(self, &way.cat) {
                // The cached catalog may be older than what the call names: a
                // queue made a moment ago, or moved, read as in two groups.
                Err(_) if !way.ctx.placed_here => {
                    if !way.look_up().await {
                        return Err(lost_its_way().into());
                    }
                    route(self, &way.cat)?
                }
                g => g?,
            };
            let out = call(self.group(g), way.ctx.clone()).await;
            let Some(w) = out.as_ref().err().and_then(Elsewhere::elsewhere) else {
                self.note(g);
                return out.map(|out| (g, out));
            };
            // What the refusal taught may not change this call's route (an
            // alias that gives its KV namespace to another namespace is new,
            // another of its queues moved): the whole catalog, then.
            let again = |cat: &Catalog| matches!(route(self, cat), Ok(h) if h == g);
            if way.learn(&[w]).await? || again(&way.cat) {
                way.look_up().await;
            }
        }
    }

    /// The one group of `queues`, and of namespace `ns`, or the refusal of a
    /// call that names objects of several ([`CROSS_NAMESPACE`]). The default
    /// group for a call that names nothing: of a feed, the tenant's home judges
    /// whether all that it selects is there (`real/phase2/feed.rs`, `Around`).
    fn one_group(
        &self,
        cat: &Catalog,
        tenant: &str,
        queues: &[String],
        ns: Option<&str>,
    ) -> Result<usize, RsmError> {
        let mut groups: Vec<usize> = queues
            .iter()
            .map(|q| self.group_of_queue(cat, tenant, q))
            .chain(ns.map(|ns| self.group_of_ns(cat, tenant, ns)))
            .collect();
        groups.sort_unstable();
        groups.dedup();
        match groups.as_slice() {
            [] => Ok(self.default_group(tenant)),
            [g] => Ok(*g),
            _ => Err(RsmError::Rejected {
                code: CROSS_NAMESPACE.to_string(),
                message: format!(
                    "this call names queues that live in different raft groups ({groups:?}): \
                     send one call per namespace"
                ),
            }),
        }
    }

    /// The entries `todo` (indexes into `queues`, each entry's queue) by the
    /// group `cat` places each one's queue in, in entry order within each
    /// group.
    fn by_group(
        &self,
        cat: &Catalog,
        tenant: &str,
        queues: &[&str],
        todo: &[usize],
    ) -> Vec<(usize, Vec<usize>)> {
        let mut by: Vec<(usize, Vec<usize>)> = Vec::new();
        for &i in todo {
            let g = self.group_of_queue(cat, tenant, queues[i]);
            match by.iter_mut().find(|(h, _)| *h == g) {
                Some((_, idx)) => idx.push(i),
                None => by.push((g, vec![i])),
            }
        }
        by
    }

    /// A call of entries that stand alone, each about one queue (`queues`):
    /// every entry to the group of its queue, all groups at once, and the
    /// entries a group refuses again where its refusal points. `call` sends
    /// the entries of the indexes it is given and gives one answer for each,
    /// and what else the group said. The answers in entry order, and all that
    /// else.
    async fn each_to_its_group<A, X, E, F, Fut>(
        &self,
        ctx: &ReqCtx,
        queues: &[&str],
        call: F,
    ) -> Result<(Vec<A>, Vec<X>), E>
    where
        E: Elsewhere,
        F: Fn(Arc<dyn Rsm>, ReqCtx, &[usize]) -> Fut,
        Fut: std::future::Future<Output = Result<(Vec<A>, X), E>>,
    {
        let mut way = self.way(ctx).await;
        let mut todo: Vec<usize> = (0..queues.len()).collect();
        let mut out: Vec<Option<A>> = queues.iter().map(|_| None).collect();
        let mut rest = Vec::new();
        loop {
            let by = self.by_group(&way.cat, &ctx.tenant, queues, &todo);
            let answers = futures_util::future::join_all(
                by.iter()
                    .map(|(g, idx)| call(self.group(*g), way.ctx.clone(), idx)),
            )
            .await;
            let (mut refused, mut wrong) = (Vec::new(), Vec::new());
            for ((g, idx), answer) in by.into_iter().zip(answers) {
                match answer {
                    Ok((entries, x)) => {
                        if entries.len() != idx.len() {
                            return Err(RsmError::Internal(format!(
                                "group {g} answered {} entries for the {} asked",
                                entries.len(),
                                idx.len()
                            ))
                            .into());
                        }
                        for (i, e) in idx.into_iter().zip(entries) {
                            out[i] = Some(e);
                        }
                        rest.push(x);
                    }
                    Err(e) => match e.elsewhere() {
                        Some(w) => {
                            refused.push((g, idx));
                            wrong.push(w);
                        }
                        None => return Err(e),
                    },
                }
            }
            if refused.is_empty() {
                return Ok((out.into_iter().flatten().collect(), rest));
            }
            let mut unknown = way.learn(&wrong).await?;
            for (g, idx) in &refused {
                unknown |= idx
                    .iter()
                    .any(|&i| self.group_of_queue(&way.cat, &ctx.tenant, queues[i]) == *g);
            }
            if unknown {
                way.look_up().await;
            }
            todo = refused.into_iter().flat_map(|(_, idx)| idx).collect();
            todo.sort_unstable();
        }
    }

    // -----------------------------------------------------------------------
    // KV, timers, transactions: one atomic unit, one group
    // -----------------------------------------------------------------------

    /// The one group every op of a KV call lives in.
    fn kv_group(&self, cat: &Catalog, tenant: &str, ops: &[Value]) -> Result<usize, KvFailure> {
        let mut group: Option<usize> = None;
        for op in ops {
            let ns = op.get("ns").and_then(Value::as_str).unwrap_or("");
            let g = self.group_of_kv_ns(cat, tenant, ns, op_first_key(op));
            match group {
                None => group = Some(g),
                Some(h) if h == g => {}
                Some(_) => {
                    return Err(KvFailure::Rsm(RsmError::Rejected {
                        code: CROSS_NAMESPACE.to_string(),
                        message: "this KV call names KV namespaces that live in different raft \
                                  groups: send its ops as the kv array of a transaction, which \
                                  commits across them as one step"
                            .into(),
                    }))
                }
            }
        }
        Ok(group.unwrap_or_else(|| self.default_group(tenant)))
    }

    pub(super) async fn ns_kv(
        &self,
        ctx: ReqCtx,
        req: KvReq,
        raw: bool,
    ) -> Result<KvOut, KvFailure> {
        let tenant = ctx.tenant.clone();
        self.routed(
            &ctx,
            |r, cat| r.kv_group(cat, &tenant, &req.ops),
            |g, ctx| {
                let req = req.clone();
                async move {
                    if raw {
                        g.kv_raw(ctx, req).await
                    } else {
                        g.kv(ctx, req).await
                    }
                }
            },
        )
        .await
    }

    pub(super) async fn ns_kv_list(
        &self,
        ctx: ReqCtx,
        req: KvListReq,
    ) -> Result<String, KvFailure> {
        let tenant = ctx.tenant.clone();
        self.routed(
            &ctx,
            |r, cat| Ok(r.group_of_kv_ns(cat, &tenant, &req.namespace, Some(req.prefix.as_str()))),
            |g, ctx| {
                let req = req.clone();
                async move { g.kv_list(ctx, req).await }
            },
        )
        .await
    }

    /// Every group's namespaces of the tenant: each KV namespace lives in one
    /// group, so the lists are joined, in name order.
    pub(super) async fn ns_kv_namespaces(&self, ctx: ReqCtx) -> Result<String, KvFailure> {
        let order = self.group_order(&ctx.tenant);
        let answers = futures_util::future::join_all(order.iter().map(|&g| {
            let (h, c) = (self.group(g), ctx.clone());
            async move { h.kv_namespaces(c).await }
        }))
        .await;
        let mut all: Vec<Value> = Vec::new();
        for a in answers {
            if let Ok(Value::Array(rows)) = serde_json::from_str::<Value>(&a?) {
                all.extend(rows);
            }
        }
        all.sort_by(|a, b| {
            let name = |v: &Value| {
                v.get("namespace")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            };
            name(a).cmp(&name(b))
        });
        all.dedup_by(|a, b| a.get("namespace") == b.get("namespace"));
        Ok(Value::Array(all).to_string())
    }

    /// What the tenant holds in every group it has a namespace in, added up:
    /// each group counts what it serves. A group that cannot be asked fails
    /// the whole count, as a sum without it would be too low.
    pub(super) async fn ns_kv_usage(&self, ctx: ReqCtx, caps: KvCaps) -> Result<KvUsage, RsmError> {
        // The tenant's catalog is read now: this node's copy of it can be older
        // than a move, and would name the group the namespace left.
        let cat = self.catalog_now(&next_ctx(&ctx)).await?;
        let mut numbers: Vec<usize> = cat.namespaces.values().copied().collect();
        numbers.push(self.default_group(&ctx.tenant));
        numbers.sort_unstable();
        numbers.dedup();
        let mut groups = Vec::with_capacity(numbers.len());
        for g in numbers {
            // A sub-cluster this node has not learned of yet.
            let Some(group) = self.group_opt(g) else {
                return Err(RsmError::Retry { leader_hint: None });
            };
            groups.push(group);
        }
        let counts = groups.iter().map(|g| g.kv_usage(next_ctx(&ctx), caps));
        let mut sum = KvUsage::default();
        for count in futures_util::future::join_all(counts).await {
            let count = count?;
            sum.rows = sum.rows.saturating_add(count.rows);
            sum.bytes = sum.bytes.saturating_add(count.bytes);
            sum.timers = sum.timers.saturating_add(count.timers);
            sum.took = sum.took.max(count.took);
        }
        Ok(sum)
    }

    /// The one group every op of a timer call lives in: its queue's.
    fn timers_group(&self, cat: &Catalog, tenant: &str, ops: &[Value]) -> Result<usize, RsmError> {
        let mut group: Option<usize> = None;
        for op in ops {
            let queue = op.get("queue").and_then(Value::as_str).unwrap_or("");
            let g = self.group_of_queue(cat, tenant, queue);
            match group {
                None => group = Some(g),
                Some(h) if h == g => {}
                Some(_) => return Err(cross_namespace("this timer call")),
            }
        }
        Ok(group.unwrap_or_else(|| self.default_group(tenant)))
    }

    pub(super) async fn ns_timers_apply(
        &self,
        ctx: ReqCtx,
        req: TimersReq,
    ) -> Result<TimersOut, RsmError> {
        let tenant = ctx.tenant.clone();
        self.routed(
            &ctx,
            |r, cat| r.timers_group(cat, &tenant, &req.ops),
            |g, ctx| {
                let req = req.clone();
                async move { g.timers_apply(ctx, req).await }
            },
        )
        .await
    }

    /// The one group a transaction lives in: every push's queue (JSON or
    /// binary `QTB1` group), every ack's partition (or lease), every KV op's
    /// namespace, every timer's queue, and every position's queue/partition in
    /// the same group, or [`CROSS_NAMESPACE`]. `None`: a body this reads no
    /// objects from (the default group answers it, and refuses what is wrong
    /// with it). A lease of `requiredLeases` is no object: it is the lease of
    /// the acks that name none ([`lent_lease`]).
    fn txn_group(
        &self,
        cat: &Catalog,
        tenant: &str,
        txn: &ParsedTxn<'_>,
        places: &Places,
    ) -> Result<Option<usize>, RsmError> {
        let body = &txn.head;
        let lent = lent_lease(body);
        let mut seen: Vec<usize> = Vec::new();
        let list = |k: &str| {
            body.get(k)
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        for op in list("operations") {
            match op.get("type").and_then(Value::as_str) {
                Some("push") => {
                    // An item goes to its queue. The ids that it may carry are
                    // of the message it was made from.
                    let items = op.get("items").and_then(Value::as_array);
                    for item in items.into_iter().flatten().chain([&op]) {
                        if let Some(q) = item.get("queue").and_then(Value::as_str) {
                            seen.push(self.group_of_queue(cat, tenant, q));
                        }
                    }
                }
                ty => {
                    let lent = lent.filter(|_| ty == Some("ack"));
                    seen.extend(self.element_group(cat, tenant, &op, places, lent));
                }
            }
        }
        for u in &txn.bin_groups {
            seen.push(self.group_of_queue(cat, tenant, &u.queue));
        }
        for pos in list("positions") {
            seen.extend(self.element_group(cat, tenant, &pos, places, None));
        }
        for op in list("kv") {
            let ns = op.get("ns").and_then(Value::as_str).unwrap_or("");
            seen.push(self.group_of_kv_ns(cat, tenant, ns, op_first_key(&op)));
        }
        for op in list("timers") {
            if let Some(q) = op.get("queue").and_then(Value::as_str) {
                seen.push(self.group_of_queue(cat, tenant, q));
            }
        }
        match seen.first() {
            None => Ok(None),
            Some(&g) if seen.iter().all(|h| *h == g) => Ok(Some(g)),
            Some(_) => Err(cross_namespace("this transaction")),
        }
    }

    /// The group of one element of a transaction: the one where its partition
    /// was found, else the one that its ids name
    /// ([`GroupRouter::group_of_ids`]), its lease's first (`lent`: the lease of
    /// an ack that names none), else its queue's. A partition id keeps naming
    /// the group that made it after its namespace moved, and an untagged lease
    /// is not "no group": the tenant's own group hands out untagged leases
    /// ([`GroupRouter::group_of_lease_id`]). Read the other way round, the
    /// acks of a namespace that came back to the tenant's group from the
    /// group that made its partitions went to that group's kept copy, which
    /// refused every one of them as not leased (Jepsen mv-pipe-step,
    /// 2026-12-20: 3,451 of 11,100 inputs never processed).
    fn element_group(
        &self,
        cat: &Catalog,
        tenant: &str,
        v: &Value,
        places: &Places,
        lent: Option<&str>,
    ) -> Option<usize> {
        let by_queue = || {
            let queue = v.get("queue").and_then(Value::as_str);
            queue.map(|q| self.group_of_queue(cat, tenant, q))
        };
        places
            .of(v)
            .or_else(|| self.group_of_ids(tenant, v, lent))
            .or_else(by_queue)
    }

    pub(super) async fn ns_transaction(
        &self,
        ctx: ReqCtx,
        req: TxnReq,
    ) -> Result<TxnOut, RsmError> {
        let parsed = parse_txn_body(&req.raw);
        let tenant = ctx.tenant.clone();
        let mut cat = self.catalog(&ctx).await;
        if let Some(txn) = &parsed {
            self.steps.add_touched(&tenant, &step_namespaces(&cat, txn));
        }
        let body = parsed.as_ref().map_or(&Value::Null, |txn| &txn.head);
        let mut places = Places::default();
        for _ in 0..REROUTES {
            let g = match &parsed {
                Some(txn) => match self.txn_group(&cat, &tenant, txn, &places) {
                    Ok(g) => g.unwrap_or_else(|| self.default_group(&tenant)),
                    // Objects of several groups: a step across namespaces.
                    Err(RsmError::Rejected { code, .. }) if code == CROSS_NAMESPACE => {
                        match self.cross_step(ctx.clone(), txn, &mut places).await? {
                            StepEnd::Answer(out) => return Ok(out),
                            StepEnd::OneGroup(g) => g,
                        }
                    }
                    Err(e) => return Err(e),
                },
                None => self.default_group(&tenant),
            };
            // The same body under the caller's request id, wherever it goes: a
            // group that carried it out answers with what came of it.
            let out = self.group(g).transaction(ctx.clone(), req.clone()).await;
            let Some(stray) = Stray::of_answer(&out) else {
                self.note_txn(&tenant, body, g);
                return out;
            };
            let strays = [(g, stray)];
            let again = self.place_again(&ctx, body, &mut places, &strays);
            match again.await? {
                Some(next) => cat = next,
                // No group has a partition that it acknowledges.
                None => {
                    self.note_txn(&tenant, body, g);
                    return out;
                }
            }
        }
        Err(lost_its_way())
    }
}

/// A JSON value a client may send as a number or as a string (a partition id).
fn text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Pushes: cut by group, answers put back in order
// ---------------------------------------------------------------------------

/// One piece of a push that goes to one group whole: a JSON item, or a binary
/// group (one queue and partition). `slots`: the answer positions of its
/// messages, from `first`.
struct Unit<'a> {
    queue: Cow<'a, str>,
    bytes: &'a [u8],
    first: usize,
    slots: usize,
}

/// The form of a push body.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Form {
    Json,
    /// A binary body's flags, its compression of the whole taken off.
    Binary(u8),
}

impl Form {
    /// The body of a push of `units`, in this form.
    fn body(self, units: &[&Unit<'_>]) -> Vec<u8> {
        match self {
            Form::Json => {
                let len: usize = units.iter().map(|u| u.bytes.len() + 1).sum();
                let mut out = Vec::with_capacity(len + 12);
                out.extend_from_slice(b"{\"items\":[");
                for (i, u) in units.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(u.bytes);
                }
                out.extend_from_slice(b"]}");
                out
            }
            Form::Binary(flags) => {
                let len: usize = units.iter().map(|u| u.bytes.len()).sum();
                let mut out = Vec::with_capacity(len + 9);
                out.extend_from_slice(PUSH_BINARY_MAGIC);
                out.push(flags);
                out.extend_from_slice(&(units.len() as u32).to_le_bytes());
                for u in units {
                    out.extend_from_slice(u.bytes);
                }
                out
            }
        }
    }

    fn short(self) -> bool {
        matches!(self, Form::Binary(f) if f & PUSH_BINARY_SHORT != 0)
    }
}

/// A JSON push body's items, as units: `None` when it is not one this reads
/// (the default group answers it, with the exact refusal).
fn json_units(raw: &[u8]) -> Option<Vec<Unit<'_>>> {
    #[derive(Deserialize)]
    struct Body<'a> {
        #[serde(borrow)]
        items: Vec<&'a RawValue>,
    }
    #[derive(Deserialize)]
    struct Item<'a> {
        #[serde(borrow)]
        queue: Cow<'a, str>,
    }
    let body: Body<'_> = serde_json::from_slice(raw).ok()?;
    let mut units = Vec::with_capacity(body.items.len());
    for (i, item) in body.items.iter().enumerate() {
        let parsed: Item<'_> = serde_json::from_str(item.get()).ok()?;
        units.push(Unit {
            queue: parsed.queue,
            bytes: item.get().as_bytes(),
            first: i,
            slots: 1,
        });
    }
    Some(units)
}

/// A binary push body's groups, as units, over `body` (the decompressed body
/// when the whole was compressed). `None` when it is not one this reads.
fn binary_units(body: &[u8], flags: u8) -> Option<Vec<Unit<'_>>> {
    if flags & PUSH_BINARY_FRAMES != 0 {
        let (groups, rest) = txn_body::frame_groups(body).ok()?;
        return rest.is_empty().then(|| framed_units(groups));
    }
    let mut at = 0usize;
    let take = |at: &mut usize, n: usize| -> Option<&[u8]> {
        let s = body.get(*at..at.checked_add(n)?)?;
        *at += n;
        Some(s)
    };
    let u16_at = |at: &mut usize| -> Option<usize> {
        let b = take(at, 2)?;
        Some(u16::from_le_bytes([b[0], b[1]]) as usize)
    };
    let u32_at = |at: &mut usize| -> Option<usize> {
        let b = take(at, 4)?;
        Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize)
    };
    let groups = u32_at(&mut at)?;
    let mut units = Vec::with_capacity(groups.min(4096));
    let mut first = 0usize;
    for _ in 0..groups {
        let start = at;
        let qlen = u16_at(&mut at)?;
        let queue = std::str::from_utf8(take(&mut at, qlen)?).ok()?;
        let plen = u16_at(&mut at)?;
        take(&mut at, plen)?;
        let n = u32_at(&mut at)?;
        for _ in 0..n {
            if flags & PUSH_BINARY_TXN != 0 {
                let tlen = u16_at(&mut at)?;
                take(&mut at, tlen)?;
            }
            let len = u32_at(&mut at)?;
            take(&mut at, len)?;
        }
        units.push(Unit {
            queue: Cow::Borrowed(queue),
            bytes: &body[start..at],
            first,
            slots: n,
        });
        first += n;
    }
    (at == body.len()).then_some(units)
}

/// The groups of a framed push or of a binary transaction, as units.
fn framed_units(groups: Vec<FrameGroup<'_>>) -> Vec<Unit<'_>> {
    let mut units = Vec::with_capacity(groups.len());
    let mut first = 0usize;
    for g in groups {
        units.push(Unit {
            queue: Cow::Borrowed(g.queue),
            bytes: g.bytes,
            first,
            slots: g.count,
        });
        first += g.count;
    }
    units
}

/// What one group answered for its part of a push.
enum PartAnswer {
    /// One object per message, in its part's order.
    Items(Vec<Map<String, Value>>),
    /// Counts, and the refused messages by their index in the part.
    Counts {
        queued: u64,
        duplicate: u64,
        error: u64,
        refused: Vec<(usize, String)>,
    },
}

fn part_answer(form: Form, body: &str) -> Option<PartAnswer> {
    if form.short() {
        let v: Value = serde_json::from_str(body).ok()?;
        let n = |k: &str| v.get(k).and_then(Value::as_u64).unwrap_or(0);
        let refused = v
            .get("refused")
            .and_then(Value::as_array)
            .map(|rs| {
                rs.iter()
                    .filter_map(|r| {
                        Some((
                            r.get("index")?.as_u64()? as usize,
                            r.get("error")?.as_str()?.to_string(),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default();
        return Some(PartAnswer::Counts {
            queued: n("queued"),
            duplicate: n("duplicate"),
            error: n("error"),
            refused,
        });
    }
    serde_json::from_str::<Vec<Map<String, Value>>>(body)
        .ok()
        .map(PartAnswer::Items)
}

impl GroupRouter {
    pub(super) async fn ns_push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        // The whole body as units, in its form.
        let inflated: Vec<u8>;
        let (form, units) = if req.raw.starts_with(PUSH_BINARY_MAGIC) {
            let Some(&flags) = req.raw.get(4) else {
                return self.serve(&ctx.tenant).push(ctx, req).await;
            };
            let body: &[u8] = if flags & PUSH_BINARY_ZSTD != 0 && flags & PUSH_BINARY_FRAMES == 0 {
                match req
                    .raw
                    .get(9..)
                    .and_then(|z| zstd::stream::decode_all(z).ok())
                {
                    Some(b) => {
                        inflated = b;
                        &inflated
                    }
                    None => return self.serve(&ctx.tenant).push(ctx, req).await,
                }
            } else {
                &req.raw[5..]
            };
            match binary_units(body, flags) {
                Some(u) if !u.is_empty() => (Form::Binary(flags & !PUSH_BINARY_ZSTD), u),
                _ => return self.serve(&ctx.tenant).push(ctx, req).await,
            }
        } else {
            match json_units(&req.raw) {
                Some(u) if !u.is_empty() => (Form::Json, u),
                _ => return self.serve(&ctx.tenant).push(ctx, req).await,
            }
        };
        let total: usize = units.iter().map(|u| u.slots).sum();
        let mut cat = self.catalog(&ctx).await;

        // One group for every unit, the common case: the body goes as it came.
        let first = self.group_of_queue(&cat, &ctx.tenant, &units[0].queue);
        let whole = units
            .iter()
            .all(|u| self.group_of_queue(&cat, &ctx.tenant, &u.queue) == first);
        // What the group answered for the body as it came, when it refused some
        // of it for living elsewhere: the first round's answer, below.
        let mut as_it_came: Option<Result<PushOut, RsmError>> = None;
        if whole && ctx.ordered.is_some() || whole && !form.short() {
            let out = self.group(first).push(ctx.clone(), req.clone()).await;
            match &out {
                // Nothing refused for living elsewhere: the answer as it is.
                Ok(o) if !o.body.contains(WRONG_MARK) => {
                    self.note(first);
                    return out;
                }
                Err(e) if wrong_of_rsm(e).is_none() => {
                    self.note(first);
                    return out;
                }
                _ if ctx.ordered.is_some() => {
                    // An ordered push is never sent twice (a part of it may be
                    // in the log already): its caller resends it in order.
                    return Err(RsmError::Rejected {
                        code: namespaces::WRONG_GROUP.into(),
                        message: "this push reached a raft group its queues do not live in; \
                                  send it again"
                            .into(),
                    });
                }
                _ => as_it_came = Some(out),
            }
        } else if ctx.ordered.is_some() {
            // An ordered push over several groups would settle before every
            // group had it: refused, so the caller keeps its order.
            return Err(cross_namespace("this ordered push"));
        }

        // Cut by group; send again what a group refused for living elsewhere.
        // A part that got no answer (a sub-cluster without a leader, short of
        // memory, a deadline) is the whole push's answer, as it would be of a
        // push to that part alone: the SDK sends the push again and the items
        // already written answer `duplicate`. Under a `201` its items would
        // read as refused for good.
        //
        // A request id names ONE command: a group that has recorded one
        // answers it again and runs nothing. So each group gets the caller's
        // id once, and a part that is cut again has an id of its own. Until
        // 2026-12-23 every round sent the caller's: a queue that had just
        // moved to a group which had written another part of the push was
        // answered `queued` for messages stored nowhere, or 500 when their
        // number was another. And a body refused in part went out a second
        // time as it came: its answer, the recorded one, named message ids
        // that no stored message had.
        let mut again: Option<RsmError> = None;
        let mut slots: Vec<Option<Map<String, Value>>> = vec![None; total];
        let mut counts = (0u64, 0u64, 0u64); // queued, duplicate, error (short)
        let mut pending: Vec<usize> = (0..units.len()).collect();
        let mut failure: Option<RsmError> = None;
        let mut answered_any = false;
        for round in 0..REROUTES {
            if pending.is_empty() {
                break;
            }
            let answers = match as_it_came.take() {
                Some(out) => vec![(first, std::mem::take(&mut pending), out)],
                None => {
                    let mut by_group: HashMap<usize, Vec<usize>> = HashMap::new();
                    for &u in &pending {
                        by_group
                            .entry(self.group_of_queue(&cat, &ctx.tenant, &units[u].queue))
                            .or_default()
                            .push(u);
                    }
                    let sends = by_group.into_iter().map(|(g, us)| {
                        let parts: Vec<&Unit<'_>> = us.iter().map(|&u| &units[u]).collect();
                        let body = form.body(&parts);
                        let own = match round {
                            0 => ctx.clone(),
                            _ => next_ctx(&ctx),
                        };
                        let sub = ReqCtx {
                            push_refusals: true,
                            ..own
                        };
                        let group = self.group(g);
                        async move { (g, us, group.push(sub, PushReq { raw: body }).await) }
                    });
                    futures_util::future::join_all(sends).await
                }
            };
            pending.clear();
            // What this round's refusals say, each thing once: every message
            // is refused on its own, and most refusals say the same. Until
            // 2026-12-23 the router learned from each of them in turn: 10,000
            // copies of the tenant's catalog, or reads of it, for a push of
            // 10,000 messages to a queue that had just moved.
            let mut learned: HashSet<WrongGroup> = HashSet::new();
            for (g, us, out) in answers {
                let out = match out {
                    Ok(o) => o,
                    Err(e) => {
                        if let Some(w) = wrong_of_rsm(&e) {
                            learned.insert(w);
                            pending.extend(us);
                        } else if e.retried_by_clients() {
                            self.note(g);
                            again.get_or_insert(e);
                        } else {
                            self.note(g);
                            failure.get_or_insert(e.clone());
                            for &u in &us {
                                let unit = &units[u];
                                for s in unit.first..unit.first + unit.slots {
                                    slots[s] = Some(error_item(s, &unit.queue, &e.to_string()));
                                }
                            }
                            counts.2 += us.iter().map(|&u| units[u].slots as u64).sum::<u64>();
                        }
                        continue;
                    }
                };
                answered_any = true;
                // The part's message positions, in its order.
                let positions: Vec<(usize, usize)> = us
                    .iter()
                    .flat_map(|&u| {
                        (units[u].first..units[u].first + units[u].slots).map(move |s| (u, s))
                    })
                    .collect();
                match part_answer(form, &out.body) {
                    Some(PartAnswer::Items(items)) => {
                        let mut astray: BTreeSet<usize> = BTreeSet::new();
                        for (k, mut item) in items.into_iter().enumerate() {
                            let Some(&(u, s)) = positions.get(k) else {
                                continue;
                            };
                            let error = item.get("error").and_then(Value::as_str).unwrap_or("");
                            if let Some(w) = WrongGroup::parse(error) {
                                learned.insert(w);
                                astray.insert(u);
                                continue;
                            }
                            item.insert("index".into(), json!(s));
                            slots[s] = Some(item);
                        }
                        // A group whose every item went elsewhere served none
                        // of the answer: only one that kept some is noted.
                        if astray.len() < us.len() {
                            self.note(g);
                        }
                        pending.extend(astray);
                    }
                    Some(PartAnswer::Counts {
                        queued,
                        duplicate,
                        error,
                        refused,
                    }) => {
                        let mut astray: BTreeSet<usize> = BTreeSet::new();
                        for (k, e) in &refused {
                            if let (Some(w), Some(&(u, _))) =
                                (WrongGroup::parse(e), positions.get(*k))
                            {
                                learned.insert(w);
                                astray.insert(u);
                            }
                        }
                        // A partition is refused whole: every message of what
                        // is sent again is among the errors, and is counted by
                        // the answer to come.
                        let later: u64 = astray.iter().map(|&u| units[u].slots as u64).sum();
                        counts.0 += queued;
                        counts.1 += duplicate;
                        counts.2 += error.saturating_sub(later);
                        if astray.len() < us.len() {
                            self.note(g);
                        }
                        pending.extend(astray);
                    }
                    None => {
                        // An answer this cannot read: whether its part was
                        // written is not known.
                        self.note(g);
                        again.get_or_insert(RsmError::Internal("push part answer".into()));
                    }
                }
            }
            if !learned.is_empty() {
                cat = self.learn_all(&ctx, &learned).await;
            }
            if let Some(e) = again {
                return Err(e);
            }
        }
        // Still refused after every reroute: to be sent again, once the
        // catalog has settled.
        if !pending.is_empty() {
            return Err(lost_its_way());
        }
        if !answered_any {
            if let Some(e) = failure {
                // Nothing of it reached any group: the error, as a push to one
                // group would have answered it.
                return Err(e);
            }
        }
        let body = if form.short() {
            format!(
                "{{\"count\":{total},\"queued\":{},\"duplicate\":{},\"error\":{}}}",
                counts.0, counts.1, counts.2
            )
        } else {
            Value::Array(
                slots
                    .into_iter()
                    .enumerate()
                    .map(|(s, item)| {
                        Value::Object(item.unwrap_or_else(|| error_item(s, "", "unanswered")))
                    })
                    .collect(),
            )
            .to_string()
        };
        Ok(PushOut { body })
    }

    /// [`Rsm::push_records`], cut by group; the answers in item order.
    pub(super) async fn ns_push_records(
        &self,
        ctx: ReqCtx,
        items: Vec<RecordPush>,
    ) -> Result<Vec<RecordPushed>, RsmError> {
        if items.is_empty() {
            return self.serve(&ctx.tenant).push_records(ctx, items).await;
        }
        let mut cat = self.catalog(&ctx).await;
        for _ in 0..REROUTES {
            let mut by_group: HashMap<usize, Vec<usize>> = HashMap::new();
            for (i, it) in items.iter().enumerate() {
                by_group
                    .entry(self.group_of_queue(&cat, &ctx.tenant, &it.queue))
                    .or_default()
                    .push(i);
            }
            let multi = by_group.len() > 1;
            if multi {
                // Multi-sub-cluster Kafka produce cannot pipeline via a single
                // local Raft log's `OrderedPush`: settle `in_log = false` so
                // the connection waits for every sub-cluster's push to finish
                // before reading the next request, preserving order without
                // refusing cross-sub-cluster batches.
                if let Some(o) = &ctx.ordered {
                    o.settle(false);
                }
            }
            let sends = by_group.into_iter().map(|(g, idx)| {
                let part: Vec<RecordPush> = idx.iter().map(|&i| items[i].clone()).collect();
                let mut sub = ctx.clone();
                if multi {
                    sub.ordered = None;
                    sub.ordered_group = None;
                }
                let group = self.group(g);
                async move { (idx, group.push_records(sub, part).await) }
            });
            let answers = futures_util::future::join_all(sends).await;
            let mut out: Vec<Option<RecordPushed>> = vec![None; items.len()];
            let mut wrong: Option<WrongGroup> = None;
            for (idx, a) in answers {
                match a {
                    Ok(pushed) => {
                        for (k, p) in pushed.into_iter().enumerate() {
                            if let Some(&i) = idx.get(k) {
                                out[i] = Some(p);
                            }
                        }
                    }
                    Err(e) => match wrong_of_rsm(&e) {
                        Some(w) => wrong = Some(w),
                        None => return Err(e),
                    },
                }
            }
            match wrong {
                // A part refused whole for living elsewhere wrote nothing; the
                // parts that were not refused are written. Sending everything
                // again would write those twice, so only a call whose every
                // part was refused is sent again.
                Some(w) if out.iter().all(Option::is_none) => {
                    cat = self.learn(&ctx, &w).await;
                }
                Some(w) => {
                    self.learn(&ctx, &w).await;
                    return Ok(out
                        .into_iter()
                        .map(|p| {
                            p.unwrap_or(RecordPushed {
                                status: "error",
                                offset: None,
                            })
                        })
                        .collect());
                }
                None => {
                    return Ok(out
                        .into_iter()
                        .map(|p| {
                            p.unwrap_or(RecordPushed {
                                status: "error",
                                offset: None,
                            })
                        })
                        .collect())
                }
            }
        }
        Err(lost_its_way())
    }
}

// ---------------------------------------------------------------------------
// The admin routes
// ---------------------------------------------------------------------------

/// The value of `key` in a query string (`a=1&b=2`), percent-decoded, a `+`
/// as the space it is there.
pub(super) fn query_value(query: Option<&str>, key: &str) -> Option<String> {
    query?.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (k == key).then(|| percent_decode(&v.replace('+', " ")))
    })
}

/// The queue a route names in its path or its query; `None` when it names
/// none there. One in the body is read by the route's handler.
pub(crate) fn queue_of_route(req: &ApiReq) -> Option<String> {
    let segs: Vec<&str> = req.path.trim_matches('/').split('/').collect();
    match (req.method.as_str(), segs.as_slice()) {
        (_, ["api", "v1", "resources", "queues", q, ..])
        | ("GET", ["api", "v1", "status", "queues", q])
        | (_, ["api", "v1", "consumer-groups", _, "queues", q, ..]) => Some(percent_decode(q)),
        ("GET", ["api", "v1", "messages"]) | (_, ["api", "v1", "dlq"]) => {
            query_value(req.query.as_deref(), "queue").filter(|q| !q.is_empty())
        }
        _ => None,
    }
}

/// `s` as one path segment: everything but unreserved characters escaped.
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// One path segment, decoded: a `+` in a path is a plus.
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => {
                let hex = std::str::from_utf8(&b[i + 1..i + 3]).ok();
                match hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    Some(v) => {
                        out.push(v);
                        i += 3;
                        continue;
                    }
                    None => out.push(b'%'),
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// What an admin route is about, for the router.
enum Target {
    /// The queue's group.
    Queue(String),
    /// The one group of the queues, and of the namespace, its body names; the
    /// tenant's default group when it names none.
    Body(Vec<String>, Option<String>),
    /// The body's `entries`, each of one of these queues and answered on its
    /// own.
    Entries(Vec<String>),
    /// Whichever group has the partition of this id.
    Partition(String),
    /// Every group: a list or an aggregate, joined.
    Read,
    /// Every group: a change of what may live in any of them.
    Write,
    /// A consumer group's subscription: two changes, each with its own groups
    /// ([`GroupRouter::api_subscription`]).
    Subscription,
    /// Whichever group has it (a dead letter by its id).
    Search,
    /// The tenant's default group, as before namespaces.
    Default,
}

/// The queues a body names: `queue` at its top, object entries with `queue`,
/// or literal queue strings in `queues` (like `POST /api/v1/feed`, skipping
/// glob patterns containing `*` or `?`).
fn body_queues(body: &[u8]) -> Vec<String> {
    let Ok(v) = serde_json::from_slice::<Value>(body) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if let Some(q) = v.get("queue").and_then(Value::as_str) {
        out.push(q.to_string());
    }
    for key in ["entries", "partitions", "queues", "positions", "asks"] {
        for e in v.get(key).and_then(Value::as_array).into_iter().flatten() {
            if let Some(q) = e.get("queue").and_then(Value::as_str) {
                out.push(q.to_string());
            } else if key == "queues" {
                if let Some(q) = e
                    .as_str()
                    .filter(|s| !s.is_empty() && !s.contains(['*', '?']))
                {
                    out.push(q.to_string());
                }
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Top-level non-empty `namespace` string in a JSON body (`POST /api/v1/feed`).
fn body_namespace(body: &[u8]) -> Option<String> {
    let v: Value = serde_json::from_slice(body).ok()?;
    v.get("namespace")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// The partition a trace's body names (`handlers`: `partitionId`, or
/// `partition_id`), its `data` skipped over.
fn body_partition(body: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    struct Of {
        #[serde(rename = "partitionId", default)]
        camel: Option<Value>,
        #[serde(rename = "partition_id", default)]
        snake: Option<Value>,
    }
    let of: Of = serde_json::from_slice(body).ok()?;
    let id = of.camel.or(of.snake)?;
    id.as_str().filter(|s| !s.is_empty()).map(str::to_string)
}

fn target_of(req: &ApiReq) -> Target {
    if let Some(queue) = queue_of_route(req) {
        return Target::Queue(queue);
    }
    let segs: Vec<&str> = req.path.trim_matches('/').split('/').collect();
    match (req.method.as_str(), segs.as_slice()) {
        // A partition id in the path.
        (_, ["api", "v1", "messages", pid, _, ..]) => Target::Partition(percent_decode(pid)),
        // No queue in the query (`queue_of_route`): all of them.
        ("GET", ["api", "v1", "messages"]) | (_, ["api", "v1", "dlq"]) => Target::Read,
        // Queues in the body, a namespace too for a feed.
        ("POST", ["api", "v1", "feed"]) => {
            Target::Body(body_queues(&req.body), body_namespace(&req.body))
        }
        ("POST", ["api", "v1", "partitions", "changed"]) => {
            Target::Body(body_queues(&req.body), None)
        }
        // Consumer-group positions: by queue when `entries` names queues;
        // across every sub-cluster when `entries` is absent (Kafka OffsetFetch
        // with topics = null).
        ("POST", ["api", "v1", "consumer-groups", "positions"]) => match body_queues(&req.body) {
            queues if queues.is_empty() => Target::Read,
            queues => Target::Entries(queues),
        },
        ("POST", ["api", "v1", "fetch"]) | ("POST", ["api", "v1", "fetch", "offsets"]) => {
            Target::Entries(body_queues(&req.body))
        }
        // A trace is kept where its partition is. The traces of one message
        // may be in two groups: those written before its namespace moved stay
        // where they were written.
        ("POST", ["api", "v1", "traces"]) => match body_partition(&req.body) {
            Some(pid) => Target::Partition(pid),
            None => Target::Default,
        },
        ("GET", ["api", "v1", "traces", _, _]) => Target::Read,
        ("POST", ["api", "v1", "dlq", _, "replay"]) => Target::Search,
        // Lists and aggregates of the tenant.
        ("GET", ["api", "v1", "resources", "queues"])
        | ("GET", ["api", "v1", "resources", "partitions"])
        | ("GET", ["api", "v1", "resources", "overview"])
        | ("GET", ["api", "v1", "resources", "namespaces"])
        | ("GET", ["api", "v1", "resources", "tasks"])
        | ("GET", ["api", "v1", "consumer-groups"])
        | ("GET", ["api", "v1", "consumer-groups", _])
        | ("GET", ["api", "v1", "status"])
        | ("GET", ["api", "v1", "status", "queues"])
        | ("GET", ["api", "v1", "status", "analytics"])
        | ("GET", ["api", "v1", "analytics", ..])
        | ("GET", ["api", "v1", "traces", "names"]) => Target::Read,
        // Changes of everything the tenant has, wherever it lives. (The removal
        // of a tenant is `groups/limits.rs`'s: the cluster's catalog has a part
        // in it.)
        ("DELETE", ["api", "v1", "consumer-groups", _]) => Target::Write,
        ("POST", ["api", "v1", "consumer-groups", _, "subscription"]) => Target::Subscription,
        _ => Target::Default,
    }
}

/// A delete of a queue itself (`DELETE /api/v1/resources/queues/<q>`), not of
/// something under it.
fn is_queue_delete(req: &ApiReq) -> bool {
    let segs: Vec<&str> = req.path.trim_matches('/').split('/').collect();
    req.method == "DELETE" && matches!(segs.as_slice(), ["api", "v1", "resources", "queues", _])
}

fn is_ok(status: u16) -> bool {
    (200..300).contains(&status)
}

/// `QUEEN_LIST_READ_TIMEOUT_MS` (default 20,000): the time a read of every
/// sub-cluster has, all of it. The console waits 30 s for an answer.
pub(crate) fn list_read_timeout() -> Duration {
    static MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    Duration::from_millis(
        *MS.get_or_init(|| crate::config::env_positive("QUEEN_LIST_READ_TIMEOUT_MS", 20_000)),
    )
}

/// Whether `req` is a read that every sub-cluster has a part of.
pub(crate) fn is_list_read(req: &ApiReq) -> bool {
    let streams = req.method == "GET" && req.path.trim_matches('/') == "streams/v1/queries";
    streams || matches!(target_of(req), Target::Read)
}

/// Whether `req` is one of the dashboard's reads, which pay for what they hold
/// (`real/phase2/dash.rs`). A sub-cluster's part of one can be megabytes long:
/// it is paid for from the answers budget of each node that holds it.
pub(crate) fn is_dashboard_read(req: &ApiReq) -> bool {
    const READS: [&str; 8] = [
        "api/v1/status",
        "api/v1/analytics/system-metrics",
        "api/v1/analytics/worker-metrics",
        "api/v1/analytics/queue-ops",
        "api/v1/analytics/workload",
        "api/v1/analytics/queue-lag",
        "api/v1/analytics/queue-parked-replicas",
        "api/v1/analytics/retention",
    ];
    req.method == "GET" && READS.contains(&req.path.trim_matches('/'))
}

/// Each sub-cluster's answer to a read of all of them, by its number.
pub(super) type Parts = Vec<(usize, Result<ApiOut, RsmError>)>;

/// How long a dashboard read waits, the first time, for the room that a part
/// of it did not find. Then twice as long each time.
const ROOM_WAIT: Duration = Duration::from_millis(50);

/// What `ctx` asks each sub-cluster for its part of a list with. The last tenth
/// of the time is for what comes after the parts.
pub(super) fn for_parts(ctx: &ReqCtx) -> ReqCtx {
    let time = ctx.deadline.remaining();
    ReqCtx {
        deadline: Deadline::after(time - time / 10),
        part_of_list: true,
        ..ctx.clone()
    }
}

/// The answer that `join` makes of the parts that `ask` brings.
///
/// The part of a dashboard read that finds no room on a node does not wait for
/// it: this node holds room for the parts it has. It gives them all back, and
/// asks again a little later. So a read that waits holds no room, and no two of
/// them wait for each other. After [`RESERVE_WAIT`] it answers what it has.
pub(super) async fn read_with_room<A, J>(
    req: &ApiReq,
    end: Deadline,
    ask: impl Fn() -> A,
    join: impl Fn(Parts) -> J,
) -> Result<ApiOut, RsmError>
where
    A: Future<Output = Parts>,
    J: Future<Output = Result<ApiOut, RsmError>>,
{
    let no_room = |a: &Result<ApiOut, RsmError>| matches!(a, Err(RsmError::Overloaded { .. }));
    let mut until: Option<Instant> = None;
    let mut wait = ROOM_WAIT;
    loop {
        let began = Instant::now();
        let parts = ask().await;
        let short = parts.iter().any(|(_, a)| no_room(a));
        let out = join(parts).await;
        let now = Instant::now();
        let until = *until.get_or_insert(now + RESERVE_WAIT);
        // A read that takes as long as this one would not end in time.
        let late = now + wait > until || now + wait + (now - began) > end.instant();
        if !is_dashboard_read(req) || late || !(short || no_room(&out)) {
            return out;
        }
        drop(out);
        tokio::time::sleep(wait).await;
        wait *= 2;
    }
}

/// A sub-cluster's word that it does not have what was asked for, which is an
/// answer as good as any. Not that of a node of a release without the route.
fn has_not(out: &ApiOut) -> bool {
    out.status == 404
        && serde_json::from_str::<Value>(&out.body).map_or(true, |v| v["code"] != "no_such_route")
}

/// Whether a sub-cluster said what it has, or that it has nothing.
fn is_answer(a: &Result<ApiOut, RsmError>) -> bool {
    a.as_ref()
        .is_ok_and(|out| is_ok(out.status) || has_not(out))
}

/// How long a list waits, each time, before it asks again for the parts that do
/// not fit together. The new sub-cluster takes a namespace a few milliseconds
/// after the old one gave it away, unless it has no leader or its node is behind.
const HANDOVER_WAITS: [Duration; 3] = [
    Duration::from_millis(20),
    Duration::from_millis(80),
    Duration::from_millis(300),
];

/// The sub-clusters whose answers do not fit together.
fn unsettled_in(answers: &[(usize, Result<ApiOut, RsmError>)]) -> crate::rsm::lives::Unsettled {
    let mut parts = Vec::with_capacity(answers.len());
    for (g, a) in answers.iter().filter(|(_, a)| is_answer(a)) {
        parts.push((*g, a.as_ref().ok().and_then(|out| out.lives.as_deref())));
    }
    crate::rsm::lives::unsettled(&parts)
}

/// A read that programs act on: to them a queue or a position that is not in
/// the answer is one that is gone. So it is answered whole, or not at all.
/// `partial=true` asks for the queues of the sub-clusters that answered.
fn is_whole_or_nothing(req: &ApiReq) -> bool {
    let of_query = |key| query_value(req.query.as_deref(), key);
    match (req.method.as_str(), req.path.trim_matches('/')) {
        ("GET", "api/v1/resources/queues") => {
            matches!(of_query("stats").as_deref(), Some("cached" | "lanes"))
                && of_query("partial").as_deref() != Some("true")
        }
        // Every position the group has, not those of the entries it names.
        ("POST", "api/v1/consumer-groups/positions") => {
            serde_json::from_slice::<Value>(&req.body).map_or(true, |v| v["entries"].is_null())
        }
        _ => false,
    }
}

/// An answer keyed by the names of the tenant's queues (`GET
/// /api/v1/consumer-groups/<group>`): a field of ours in it would be read as a
/// queue of that name.
fn is_keyed_by_name(req: &ApiReq) -> bool {
    let segs: Vec<&str> = req.path.trim_matches('/').split('/').collect();
    matches!(segs.as_slice(), ["api", "v1", "consumer-groups", g] if *g != "lagging" && *g != "positions")
}

/// How long the routing call waits for one group's membership.
const ROUTE_GROUP_WAIT: Duration = Duration::from_secs(2);

/// The routing call (`GET /api/v1/namespaces`, [`GroupRouter::routing_map`]):
/// the router's own on any node of several groups.
pub(super) fn is_routing_call(req: &ApiReq) -> bool {
    req.method == "GET" && req.path.trim_matches('/') == "api/v1/namespaces"
}

/// The leader and the nodes (`{id, address, voter}`, in id order) of a raft
/// membership answer (`{"engine":"raft","membership":{...}}`, the
/// `MembershipStatus` of `replicator/raft/admin.rs`). `address` is the
/// member's CLIENT address, as `QUEEN_RAFT_PEERS` gives it. A leader that is
/// not one of the members is not named.
fn route_of_membership(body: &str) -> (Option<u64>, Vec<Value>) {
    let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let m = &v["membership"];
    let mut nodes: Vec<(u64, Value)> = m["members"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| {
            let id = x.get("nodeId")?.as_u64()?;
            let address = x.get("http").and_then(Value::as_str).unwrap_or("");
            let voter = x.get("voter").and_then(Value::as_bool).unwrap_or(false);
            Some((id, json!({"id": id, "address": address, "voter": voter})))
        })
        .collect();
    nodes.sort_by_key(|(id, _)| *id);
    nodes.dedup_by_key(|(id, _)| *id);
    let leader = m["leader"]
        .as_u64()
        .filter(|l| nodes.iter().any(|(id, _)| id == l));
    (leader, nodes.into_iter().map(|(_, n)| n).collect())
}

/// The routing map's `version`: a hash of its text (keys in order, lists
/// sorted), so every node that reads the same map says the same version.
fn routing_version(map: &Value) -> String {
    format!(
        "{:016x}",
        xxhash_rust::xxh3::xxh3_64(map.to_string().as_bytes())
    )
}

impl GroupRouter {
    pub(super) async fn ns_api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        if req.path.trim_matches('/').starts_with("api/v1/namespaces") {
            return self.namespaces_api(ctx, req).await;
        }
        if req.path.trim_matches('/').starts_with("streams/v1/") {
            return self.streams_api(ctx, req).await;
        }
        if req.method == "POST" && req.path.trim_matches('/') == "api/v1/configure" {
            return self.ns_configure(ctx, req).await;
        }
        if req.method == "POST" && req.path.trim_matches('/') == "api/v1/ephemeral/configure" {
            return self.ns_ephemeral_configure(ctx, req).await;
        }
        if req.method == "DELETE" {
            let eph_q = req
                .path
                .trim_matches('/')
                .strip_prefix("api/v1/ephemeral/queue/")
                .filter(|q| !q.is_empty() && !q.contains('/'))
                .map(crate::util::pct_decode);
            if let Some(q) = eph_q {
                return self.ns_ephemeral_delete(ctx, req, &q).await;
            }
        }
        let tenant = ctx.tenant.clone();
        match target_of(&req) {
            Target::Queue(q) => self.api_of_queue(ctx, req, &q).await,
            Target::Body(queues, ns) => {
                let out = self
                    .routed(
                        &ctx,
                        |r, cat| r.one_group(cat, &tenant, &queues, ns.as_deref()),
                        |g, ctx| {
                            let req = req.clone();
                            async move { g.api(ctx, req).await }
                        },
                    )
                    .await;
                match feed_before(&out) {
                    Some(g) => self.feed_from_the_copy(ctx, req, g).await,
                    None => out,
                }
            }
            Target::Entries(queues) => self.api_entries(ctx, req, &queues).await,
            Target::Partition(id) => {
                let first = self.group_of_pid_text(&tenant, &id);
                self.api_where_found(ctx, req, first).await
            }
            Target::Search => {
                let first = self.default_group(&tenant);
                self.api_where_found(ctx, req, first).await
            }
            Target::Read => self.read_everywhere(ctx, req).await,
            Target::Write => self.api_everywhere(ctx, req).await,
            Target::Subscription => self.api_subscription(ctx, req).await,
            Target::Default => self.serve(&tenant).api(ctx, req).await,
        }
    }

    /// A feed read whose position is from before the namespace came where it
    /// is: group `g`, which gave the position, reads on from the copy it keeps,
    /// or names the group before it.
    async fn feed_from_the_copy(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
        mut g: usize,
    ) -> Result<ApiOut, RsmError> {
        let mut asked: Vec<usize> = Vec::new();
        while !asked.contains(&g) {
            if g >= self.group_count() {
                // It is there, and this node has no way to it yet.
                return Err(lost_its_way());
            }
            if !self.in_service(g) {
                break;
            }
            asked.push(g);
            let out = self.group(g).api(ctx.clone(), req.clone()).await;
            match feed_before(&out) {
                Some(before) => g = before,
                // The copy is gone.
                None if out.as_ref().err().and_then(wrong_of_rsm).is_some() => break,
                None => return out,
            }
        }
        Err(RsmError::Rejected {
            code: namespaces::FEED_GONE.to_string(),
            message: format!(
                "this position is from before the namespace moved to the sub-cluster it lives in, \
                 and the copy that sub-cluster {g} kept to read on from is gone \
                 (QUEEN_MOVE_KEEP_S). Nothing was skipped so far: start the reader over from \
                 \"earliest\", with `since` for a time"
            ),
        })
    }

    /// A call about one thing only its group can find: a partition, or a dead
    /// letter, by its id. Each group is asked, `first` before the others,
    /// until one has it. A group whose copy of it a move left there names the
    /// group that has it now, asked next, which then answers for good
    /// ([`ReqCtx::placed_here`]). Until 2026-12-22 a partition id went once to
    /// the group that numbered it, so after a move its messages were read from
    /// the copy, and not found once that was deleted.
    async fn api_where_found(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
        first: usize,
    ) -> Result<ApiOut, RsmError> {
        Ok(self.where_found(ctx, req, first).await?.1)
    }

    /// [`GroupRouter::api_where_found`] with the group that answered.
    pub(super) async fn where_found(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
        first: usize,
    ) -> Result<(usize, ApiOut), RsmError> {
        // `first` before the others. Not at all when it is not in service: a
        // caller may remember a group that has been retired since.
        let mut order = self.group_order(&ctx.tenant);
        order.sort_by_key(|g| *g != first);
        let mut left = std::collections::VecDeque::from(order);
        let mut way = Way {
            router: self,
            cat: Arc::default(),
            ctx,
            refused: 0,
        };
        let mut miss: Option<Result<(usize, ApiOut), RsmError>> = None;
        while let Some(g) = left.pop_front() {
            let out = self.api_in(g, way.ctx.clone(), req.clone()).await;
            if let Some(w) = out.as_ref().err().and_then(wrong_of_rsm) {
                way.learn(std::slice::from_ref(&w)).await?;
                way.ctx.placed_here = true;
                left.retain(|h| *h != w.group);
                if self.in_service(w.group) {
                    left.push_front(w.group);
                } else if w.group >= self.group_count() {
                    // It is there, and this node has no way to it yet.
                    miss = Some(Err(lost_its_way()));
                }
                continue;
            }
            let out = out.map(|o| (g, o));
            match &out {
                Ok((_, o)) if o.status != 404 => {
                    self.note(g);
                    return out;
                }
                // It may have run there, and must not run twice.
                Err(RsmError::Timeout | RsmError::InDoubt) => return out,
                // An error outlives a "not found": the thing may be there.
                Err(_) if !matches!(miss, Some(Err(_))) => miss = Some(out),
                _ => {
                    miss.get_or_insert(out);
                }
            }
        }
        miss.unwrap_or_else(|| Err(lost_its_way()))
    }

    /// A read answered entry by entry (`POST /api/v1/fetch`,
    /// `/api/v1/fetch/offsets`, `/api/v1/consumer-groups/positions`), its
    /// entries of `queues`: whole, as sent, to the one group they live in;
    /// else each group is asked for its own entries, the rest of the body as
    /// sent, and the answers' `entries` are put back in the order asked. The
    /// first group's answer that is not a success is the answer.
    async fn api_entries(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
        queues: &[String],
    ) -> Result<ApiOut, RsmError> {
        let cat = self.catalog(&ctx).await;
        if let Ok(g) = self.one_group(&cat, &ctx.tenant, queues, None) {
            let out = self.group(g).api(ctx.clone(), req.clone()).await;
            let Some(w) = out.as_ref().err().and_then(wrong_of_rsm) else {
                self.note(g);
                return out;
            };
            if w.placed {
                self.catalogs.learn(&ctx.tenant, &w);
            }
        }
        let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
        let entries = match req.path.trim_matches('/') {
            "api/v1/fetch" => crate::rsm::facade::real::distinct_fetch_entries(&body),
            _ => body
                .get("entries")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
        };
        let of: Vec<&str> = entries
            .iter()
            .map(|e| e.get("queue").and_then(Value::as_str).unwrap_or(""))
            .collect();
        let answered = self
            .each_to_its_group(&ctx, &of, |group, ctx, idx| {
                let mut part = body.clone();
                part["entries"] = idx.iter().map(|&i| entries[i].clone()).collect();
                let sub = ApiReq {
                    body: part.to_string().into_bytes(),
                    ..req.clone()
                };
                async move {
                    let out = group.api(ctx, sub).await?;
                    if !is_ok(out.status) {
                        return Err(Stop::Answer(out));
                    }
                    let mut v: Value = serde_json::from_str(&out.body).unwrap_or(Value::Null);
                    let got = match v.get_mut("entries").map(Value::take) {
                        Some(Value::Array(got)) => got,
                        _ => Vec::new(),
                    };
                    Ok((got, v))
                }
            })
            .await;
        match answered {
            Ok((entries, rest)) => {
                let mut v = rest.into_iter().next().unwrap_or_else(|| json!({}));
                v["entries"] = Value::Array(entries);
                Ok(joined(200, v))
            }
            Err(Stop::Answer(out)) => Ok(out),
            Err(Stop::Error(e)) => Err(e),
        }
    }

    /// The groups in the order a fan-out reads them: the tenant's default
    /// group first (its answer is the one whose fields are kept), then the
    /// others in service. One that is down is among them: a write that did not
    /// reach it is not done. Until 2026-12-23 it was every number of the
    /// router's table, which keeps the sub-clusters that are retired and has a
    /// place for each number up to the last: once one was retired, no consumer
    /// group could be deleted. [`UNKNOWN`] is among them, at the end, while this
    /// node may not know them all.
    fn group_order(&self, tenant: &str) -> Vec<usize> {
        let unknown = (!self.knows_all()).then_some(UNKNOWN);
        let d = self.default_group(tenant);
        std::iter::once(d)
            .chain((0..self.group_count()).filter(|g| *g != d && self.in_service(*g)))
            .chain(unknown.filter(|g| *g != d))
            .collect()
    }

    /// The groups that take namespaces beside the tenants' own.
    fn namespace_groups(&self) -> Vec<usize> {
        (self.tenant_groups..self.group_count())
            .filter(|g| self.in_service(*g))
            .collect()
    }

    /// An admin route of one queue: to its group, again where a refusal
    /// points; and a `404` from a group the cached catalog chose is checked
    /// against a fresh read of the catalog once (a member of the default group
    /// that has not applied the queue's row yet says that too).
    async fn api_of_queue(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
        queue: &str,
    ) -> Result<ApiOut, RsmError> {
        let (mut g, mut out) = self.api_at_queue(&ctx, &req, queue).await?;
        if out.status == 404 {
            let fresh = self.reload_catalog(&ctx).await;
            if self.group_of_queue(&fresh, &ctx.tenant, queue) != g {
                (g, out) = self.api_at_queue(&ctx, &req, queue).await?;
            }
        }
        // The home deletes a queue of its own with its row, in one entry. A 202
        // is of a delete that goes on: the queue is there, and keeps its row.
        let gone = out.status == 200 && is_queue_delete(&req);
        if gone && g != self.default_group(&ctx.tenant) {
            out = self.queue_deleted(&ctx, queue, out).await;
        }
        Ok(out)
    }

    /// `req` sent to the group of `queue`, with the group that answered.
    async fn api_at_queue(
        &self,
        ctx: &ReqCtx,
        req: &ApiReq,
        queue: &str,
    ) -> Result<(usize, ApiOut), RsmError> {
        self.routed_at(
            ctx,
            |r, cat| Ok(r.group_of_queue(cat, &ctx.tenant, queue)),
            |g, ctx| {
                let req = req.clone();
                async move { g.api(ctx, req).await }
            },
        )
        .await
    }

    /// `POST /api/v1/consumer-groups/<g>/subscription` is two changes. `where`
    /// is what the group takes of the one queue that the body names: it goes to
    /// that queue's group. `subscriptionTimestamp` is where the group starts in
    /// each of its queues: it goes to every group. A body with both is two
    /// calls, the `where` first: when that is refused, the refusal is the
    /// answer, and the group's start stays as it is.
    ///
    /// Until 2026-12-23 every group was sent the whole body. The ones without
    /// the queue answered `404`, and so did the route, although the `where` was
    /// set. With both in the body only the queue's group set the start.
    async fn api_subscription(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        // Read as a group reads it.
        let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
        let queue = body.get("where").and(body.get("queue"));
        let Some(queue) = queue.and_then(Value::as_str) else {
            // No `where`, or a body that every group refuses.
            return self.api_everywhere(ctx, req).await;
        };
        let Some(start) = body.get("subscriptionTimestamp") else {
            return self.api_of_queue(ctx, req, queue).await;
        };
        // The rest of the body stays as it was sent: a number that is read and
        // written again can come out as another one.
        let filter = {
            let mut rest: HashMap<String, &RawValue> =
                serde_json::from_slice(&req.body).unwrap_or_default();
            rest.remove("subscriptionTimestamp");
            serde_json::to_vec(&rest).unwrap_or_default()
        };
        let filter = ApiReq {
            body: filter,
            ..req.clone()
        };
        let out = self.api_of_queue(ctx.clone(), filter, queue).await?;
        if !is_ok(out.status) {
            return Ok(out);
        }
        let start = json!({ "subscriptionTimestamp": start }).to_string();
        let start = ApiReq {
            body: start.into_bytes(),
            ..req
        };
        self.api_everywhere(next_ctx(&ctx), start).await
    }

    /// `POST /api/v1/ephemeral/configure`: to the sub-cluster of the namespace
    /// it names, after the row that says so in the tenant's home
    /// ([`GroupRouter::configure_named`]).
    async fn ns_ephemeral_configure(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let tenant = ctx.tenant.clone();
        let Ok(body) = serde_json::from_slice::<Value>(&req.body) else {
            return self.serve(&tenant).api(ctx, req).await;
        };
        let Some(queue) = body
            .get("queue")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return self.serve(&tenant).api(ctx, req).await;
        };
        let label = body
            .get("namespace")
            .and_then(Value::as_str)
            .or_else(|| {
                body.get("options")
                    .and_then(|o| o.get("namespace"))
                    .and_then(Value::as_str)
            })
            .map(str::trim)
            .filter(|s| !s.is_empty());
        self.configure_named(ctx, req, Named::Ephemeral, queue, label)
            .await
    }

    /// HTTP base URLs of the sub-cluster that owns ephemeral queue `queue`
    /// (or explicit `namespace`) of `tenant`, when it is not THIS node's
    /// sub-cluster; `None` when this node's sub-cluster owns it.
    pub(super) async fn ephemeral_sub_cluster_addrs_impl(
        &self,
        tenant: &str,
        queue: &str,
        namespace: Option<&str>,
    ) -> Option<Vec<String>> {
        let view = self.cluster.as_ref()?;
        if !self.namespaces_on() {
            return None;
        }
        let ctx = ReqCtx::new(
            tenant,
            crate::rsm::facade::Deadline::after(Duration::from_secs(3)),
        );
        let mut cat = self.catalog(&ctx).await;
        let g = match namespace.filter(|s| !s.is_empty()) {
            Some(ns) => {
                if !cat.namespaces.contains_key(ns) {
                    cat = self.reload_catalog(&ctx).await;
                }
                self.group_of_ns(&cat, tenant, ns)
            }
            None if !queue.is_empty() => {
                if let Some(ns) = cat.eph_queues.get(queue) {
                    self.group_of_ns(&cat, tenant, ns)
                } else {
                    // Fast local check: if this node's own sub-cluster already
                    // holds an active `EphConfig` row for `(tenant, queue)`,
                    // it owns this queue regardless of catalog cache age.
                    if self.declares_ephemeral(view.me.sub_cluster, tenant, queue) {
                        return None;
                    }
                    // On a node of the tenant's default group, refreshing the
                    // catalog is a local read, so a newly declared ephemeral
                    // queue configured through another node is seen immediately.
                    let d = self.default_group(tenant);
                    if self.is_local(d) {
                        cat = self.reload_catalog(&ctx).await;
                    }
                    self.group_of_eph_queue(&cat, tenant, queue)
                }
            }
            None => self.default_group(tenant),
        };
        if self.is_local(g) {
            return None;
        }
        // None, when this node has no way to it yet: the call is then sent to
        // nobody, and not served. Until 2026-12-25 this node took it for its
        // own, and what it took in found no consumer.
        Some(view.copy().http_addrs_of(g))
    }

    /// Whether group `g`'s own rows have the declaration of ephemeral queue
    /// `queue`.
    fn declares_ephemeral(&self, g: usize, tenant: &str, queue: &str) -> bool {
        self.group(g).ephemeral_control().is_some_and(|ctl| {
            ctl.configs
                .iter()
                .any(|(t, q, _)| t == tenant && q == queue)
        })
    }

    /// [`crate::rsm::facade::Rsm::ephemeral_declared_elsewhere`].
    ///
    /// Until 2026-12-31 this was not asked. A queue just declared in a
    /// namespace of another sub-cluster is unknown to a node whose copy is
    /// older (up to 10 s), and to a follower of its own sub-cluster that has
    /// not applied the declaration yet. That node sent a push to the tenant's
    /// home, and the home, whose rows did not know the queue either, took the
    /// message into its rings: acknowledged, and read by nobody.
    pub(super) async fn ephemeral_declared_elsewhere_impl(
        &self,
        tenant: &str,
        queue: &str,
    ) -> Option<WrongGroup> {
        let view = self.cluster.as_ref()?;
        if !self.namespaces_on() || self.declares_ephemeral(view.me.sub_cluster, tenant, queue) {
            return None;
        }
        let ctx = ReqCtx::new(
            tenant,
            crate::rsm::facade::Deadline::after(Duration::from_secs(3)),
        );
        // Most calls that come here are for an inbox nobody declared, at the
        // tenant's home: one row answers for them, whatever the catalog holds.
        let home = self.default_group(tenant);
        if self.is_local(home)
            && matches!(
                has_eph_row(&*self.group(home), &ctx, queue).await,
                Ok(false)
            )
        {
            return None;
        }
        let cat = self.reload_catalog(&ctx).await;
        let ns = cat.eph_home(queue);
        let g = self.group_of_ns(&cat, tenant, ns);
        if self.is_local(g) {
            return None;
        }
        let known = g != UNKNOWN;
        Some(WrongGroup {
            // A sub-cluster this node has no way to yet: the caller reads the
            // catalog itself.
            group: if known { g } else { home },
            namespace: Some(ns.to_string()),
            queue: Some(queue.to_string()),
            placed: known,
            version: cat.versions.get(ns).copied(),
        })
    }

    /// What this node's own sub-cluster's rows say of ephemeral queue
    /// `queue`'s namespace ([`crate::rsm::facade::Rsm::ephemeral_home`]),
    /// with the HTTP addresses of the sub-cluster that holds it when that is
    /// another one. Without sub-clusters, served here.
    pub(super) fn ephemeral_home_impl(
        &self,
        tenant: &str,
        queue: &str,
        namespace: Option<&str>,
    ) -> crate::rsm::facade::EphHome {
        use crate::rsm::facade::EphHome;
        let Some(view) = self.cluster.as_ref() else {
            return EphHome::Here;
        };
        if !self.namespaces_on() {
            return EphHome::Here;
        }
        match self
            .group(view.me.sub_cluster)
            .ephemeral_home(tenant, queue, namespace)
        {
            EphHome::Elsewhere { at, .. } => {
                let addrs = view.copy().http_addrs_of(at.group);
                EphHome::Elsewhere { at, addrs }
            }
            other => other,
        }
    }

    /// A namespace's home as a refusal named it, into `tenant`'s cached
    /// catalog ([`crate::rsm::facade::Rsm::learn_placement`]). With nothing
    /// cached there is nothing to correct: the next call reads the catalog
    /// whole (a copy made of the one row would hide every other row).
    pub(super) fn learn_placement_impl(&self, tenant: &str, at: &WrongGroup) {
        if self.catalogs.get(tenant).is_none() {
            return;
        }
        if at.placed {
            self.catalogs.learn_ephemeral(tenant, at);
        } else {
            self.catalogs.forget(tenant);
        }
    }

    /// Ensure the fixed Kafka hash-bucket namespace `kafka-<bucket>` is placed
    /// ONCE in `tenant`'s catalog across active sub-clusters. Once recorded,
    /// adding or retiring sub-clusters never rehashes existing topics, and an
    /// operator can rebalance any bucket via `/api/v1/cluster/moves`.
    pub(super) async fn ensure_kafka_bucket_impl(
        &self,
        tenant: &str,
        bucket: u32,
    ) -> Result<Option<(String, usize)>, RsmError> {
        if !self.knows_all() {
            return Err(RsmError::Retry { leader_hint: None });
        }
        if !self.namespaces_on() || self.group_count() <= 1 {
            return Ok(None);
        }
        let ns = format!("kafka-{bucket}");
        let ctx = ReqCtx::new(
            tenant,
            crate::rsm::facade::Deadline::after(Duration::from_secs(10)),
        );
        let cat = self.catalog(&ctx).await;
        if let Some(&g) = cat.namespaces.get(&ns) {
            return Ok(Some((ns, g)));
        }
        let cat = self.catalog_now(&ctx).await?;
        if let Some(&g) = cat.namespaces.get(&ns) {
            return Ok(Some((ns, g)));
        }
        // Not in a sub-cluster that this node has no way to: the bucket's first
        // topic waits for that one's answer.
        let subs: Vec<usize> = match &self.cluster {
            Some(view) => {
                let active = view.copy().active_subs().into_iter();
                active.filter(|g| self.in_service(*g)).collect()
            }
            None => (0..self.group_count()).collect(),
        };
        if subs.is_empty() {
            // The catalog has not answered this node yet.
            return Err(RsmError::Retry { leader_hint: None });
        }
        let target = subs[(bucket as usize) % subs.len()];
        let d = self.default_group(tenant);
        let place = crate::rsm::planner::catalog::CatalogOp::Place {
            namespace: ns.clone(),
            group: target as u32,
        };
        if target != d {
            // Retired since this node's last report: the next report names the
            // sub-clusters to choose from.
            if !self.takes(target).await? {
                return Err(RsmError::Retry { leader_hint: None });
            }
            match self
                .group(target)
                .catalog_change(next_ctx(&ctx), place)
                .await
            {
                Ok(()) => {}
                Err(RsmError::Rejected { code, .. })
                    if code == crate::rsm::planner::catalog::CATALOG_CONFLICT =>
                {
                    let fresh = self.catalog_now(&ctx).await?;
                    let g = self.group_of_ns(&fresh, tenant, &ns);
                    return Ok(Some((ns, g)));
                }
                Err(e) => return Err(e),
            }
            // A retirement that has not seen the acceptance is seen here.
            if !self.takes(target).await? {
                return Err(RsmError::Retry { leader_hint: None });
            }
        }
        match self.place_by_home(&ctx, &ns, target, d).await {
            Ok(()) => {}
            Err(RsmError::Rejected { code, .. })
                if code == crate::rsm::planner::catalog::CATALOG_CONFLICT =>
            {
                let fresh = self.catalog_now(&ctx).await?;
                let g = self.group_of_ns(&fresh, tenant, &ns);
                return Ok(Some((ns, g)));
            }
            Err(e) => return Err(e),
        }
        self.catalogs.learn(
            tenant,
            &WrongGroup {
                group: target,
                namespace: Some(ns.clone()),
                queue: None,
                placed: true,
                version: None,
            },
        );
        Ok(Some((ns, target)))
    }

    /// Probe remote active sub-clusters whose Raft leader is not yet known in
    /// `ClusterView::leaders`, updating `view.note_leader` so Kafka `Metadata`
    /// advertises their leaders without waiting for the next catalog report.
    pub(super) async fn refresh_kafka_leaders_impl(&self, tenant: &str) {
        let Some(view) = self.cluster.as_ref() else {
            return;
        };
        let me = view.me.sub_cluster;
        let known = view.leaders();
        let active = view.copy().active_subs();
        let ctx = ReqCtx::new(
            tenant,
            crate::rsm::facade::Deadline::after(Duration::from_secs(3)),
        );
        for sc in active {
            if sc == me || known.contains_key(&sc) || !self.in_service(sc) {
                continue;
            }
            let r = self.group_route(&ctx, sc).await;
            if let Some(leader) = r.get("leader").and_then(Value::as_u64) {
                view.note_leader(sc, Some(leader));
            }
        }
    }

    /// A change asked of every group: `200` when all of them succeeded, their
    /// answers joined. Otherwise the first group that did not succeed answers
    /// for the whole: a write repeated after it carries on (each part is
    /// idempotent).
    pub(super) async fn api_everywhere(
        &self,
        ctx: ReqCtx,
        req: ApiReq,
    ) -> Result<ApiOut, RsmError> {
        let order = self.group_order(&ctx.tenant);
        let answers = futures_util::future::join_all(order.iter().map(|&g| {
            let (h, c, r) = (self.group(g), ctx.clone(), req.clone());
            async move { h.api(c, r).await }
        }))
        .await;
        let mut outs = Vec::with_capacity(answers.len());
        for a in answers {
            outs.push(a?);
        }
        if let Some(i) = outs.iter().position(|out| !is_ok(out.status)) {
            return Ok(outs.swap_remove(i));
        }
        let status = outs.first().map_or(200, |out| out.status);
        let v = super::series::merge_answers(outs.iter().map(json_of).collect());
        Ok(joined(status, v.unwrap_or_else(|| json!({}))))
    }

    /// A read asked of every group, the answers joined: `200` when one group
    /// answered with success, its body merged with every other successful one
    /// ([`merge_answers`](super::series::merge_answers)): of a dashboard read as
    /// text ([`join_texts`](super::series::join_texts)). It says which
    /// sub-clusters it lacks ([`ApiOut::missing`]): those that failed, were
    /// refused, did not end in time, or are not known to this node yet. Until
    /// 2026-12-28 it did not, and what lives there read as gone.
    ///
    /// A namespace on its way from one sub-cluster to another can be in nobody's
    /// answer, or in both ([`crate::rsm::lives`]). The one that should have it,
    /// or should not, is asked again ([`HANDOVER_WAITS`]), and is missing when
    /// its answer still does not fit.
    ///
    /// All of it ends within [`list_read_timeout`], and what is not read by then
    /// is missing. The walks end too, on this node and on the others. The last
    /// tenth of the time is for the marking of the Kafka groups.
    pub(super) async fn read_everywhere(
        &self,
        mut ctx: ReqCtx,
        req: ApiReq,
    ) -> Result<ApiOut, RsmError> {
        ctx.deadline = Deadline::after(ctx.deadline.remaining().min(list_read_timeout()));
        let parts = for_parts(&ctx);
        let ask = || self.ask_everywhere(&parts, &req);
        let join = |parts| self.join_everywhere(&ctx, &req, parts);
        read_with_room(&req, parts.deadline, ask, join).await
    }

    /// Every sub-cluster's part of a list. One whose part does not fit the
    /// others is asked again.
    async fn ask_everywhere(&self, parts: &ReqCtx, req: &ApiReq) -> Parts {
        let order = self.group_order(&parts.tenant);
        use futures_util::future::join_all;
        let ask = |g: usize| {
            let (h, c, r) = (self.group(g), parts.clone(), req.clone());
            async move {
                let answer = tokio::time::timeout_at(c.deadline.instant().into(), h.api(c, r));
                (g, answer.await.unwrap_or(Err(RsmError::Timeout)))
            }
        };
        let mut answers = join_all(order.into_iter().map(&ask)).await;
        let mut unsettled = unsettled_in(&answers);
        for wait in HANDOVER_WAITS {
            // One that gave no answer is missing already.
            let answered = |g: &usize| answers.iter().any(|(of, a)| of == g && is_answer(a));
            let again: Vec<usize> = unsettled.groups.iter().copied().filter(answered).collect();
            if again.is_empty() || parts.deadline.remaining() <= wait {
                break;
            }
            tokio::time::sleep(wait).await;
            for (g, answer) in join_all(again.into_iter().map(&ask)).await {
                let part = answers.iter_mut().find(|(of, _)| *of == g);
                if let (Some(part), true) = (part, is_answer(&answer)) {
                    part.1 = answer;
                }
            }
            unsettled = unsettled_in(&answers);
        }
        answers
    }

    /// One answer made of every sub-cluster's part of a list.
    async fn join_everywhere(
        &self,
        ctx: &ReqCtx,
        req: &ApiReq,
        answers: Parts,
    ) -> Result<ApiOut, RsmError> {
        let unsettled = unsettled_in(&answers);
        let mut status: Option<u16> = None;
        // Of a dashboard read, whose long lists stay text.
        let mut texts: Vec<ApiOut> = Vec::new();
        let mut bodies: Vec<Value> = Vec::new();
        let mut missing: Vec<usize> = Vec::new();
        let mut refused: Option<ApiOut> = None;
        let mut first_error: Option<RsmError> = None;
        let mut not_found: Option<ApiOut> = None;
        for (g, a) in answers {
            match a {
                // It has what is another's by now: what it says is old.
                Ok(_) if unsettled.behind.contains(&g) => continue,
                Ok(out) if is_ok(out.status) => {
                    status.get_or_insert(out.status);
                    if is_dashboard_read(req) {
                        texts.push(out);
                    } else {
                        bodies.push(json_of(&out));
                    }
                    continue;
                }
                Ok(out) if has_not(&out) => {
                    not_found.get_or_insert(out);
                    continue;
                }
                Ok(out) => {
                    refused.get_or_insert(out);
                }
                Err(e) => {
                    first_error.get_or_insert(e);
                }
            }
            missing.push(g);
        }
        missing.extend(unsettled.groups);
        let not_whole = || {
            json!({
                "error": "a part of this list is missing: a sub-cluster did not answer, or a \
                          namespace is moving to another one. Retry",
                "code": "list_incomplete",
            })
        };
        let whole = if is_dashboard_read(req) {
            let budget = answer_permit::budget_of(ctx);
            Some(series::join_texts(&texts, &budget)?)
        } else {
            series::merge_answers(bodies).map(Joined::from)
        };
        let (Some(status), Some(mut whole)) = (status, whole) else {
            // Nobody has it. "Not found" only when everybody said so: a group
            // that did not answer may have it.
            return match (refused, first_error, not_found) {
                (Some(out), _, _) => Ok(out),
                (None, Some(e), _) => Err(e),
                // Or the namespace that is on its way may have it.
                (None, None, _) if !missing.is_empty() => Ok(joined(503, not_whole())),
                (None, None, Some(out)) => Ok(out),
                (None, None, None) => Ok(ApiOut::json(200, "{}")),
            };
        };
        let v = &mut whole.rest;
        if !self.enrich_kafka_groups(ctx, req, v).await {
            // The home did not say which of these groups are Kafka's.
            missing.push(self.default_group(&ctx.tenant));
        }
        let incomplete = !missing.is_empty();
        missing.retain(|g| *g != UNKNOWN && ctx.sees_sub_clusters);
        missing.sort_unstable();
        missing.dedup();
        let refuse = incomplete && is_whole_or_nothing(req);
        if refuse {
            *v = not_whole();
        }
        if let Some(o) = v.as_object_mut().filter(|_| !is_keyed_by_name(req)) {
            o.insert("incomplete".into(), json!(incomplete));
            if ctx.sees_sub_clusters {
                o.insert("subClustersMissing".into(), json!(missing));
            }
        }
        let mut out = ApiOut::json(if refuse { 503 } else { status }, whole.text());
        drop(whole);
        answer_permit::attach(&mut out, answer_permit::of_all(texts));
        out.missing = incomplete.then_some(missing);
        Ok(out)
    }

    /// Enrich merged consumer-group console reads with Kafka group index and
    /// presence rows stored in `queen-kafka` on the tenant's default group
    /// (sub-cluster 0), so Kafka groups whose topics live on sub-clusters
    /// `1..N` report `kind: "kafka"` and live presence/state instead of `Dead`.
    ///
    /// `false`: the home did not answer for all of them in the time of `ctx`.
    /// Those it did not answer for have `kind: null`, as nobody can say here
    /// whose they are. Until 2026-12-28 they stayed Queen groups.
    async fn enrich_kafka_groups(&self, ctx: &ReqCtx, req: &ApiReq, merged: &mut Value) -> bool {
        if self.group_count() <= 1 || req.method != "GET" {
            return true;
        }
        let segs: Vec<&str> = req.path.trim_matches('/').split('/').collect();
        enum Shape {
            List,
            Lagging,
            Detail(String),
        }
        let shape = match segs.as_slice() {
            ["api", "v1", "consumer-groups"] => Shape::List,
            ["api", "v1", "consumer-groups", "lagging"] => Shape::Lagging,
            ["api", "v1", "consumer-groups", g] => Shape::Detail(percent_decode(g)),
            _ => return true,
        };
        let mut candidates: Vec<String> = Vec::new();
        match (&shape, &*merged) {
            (Shape::List, Value::Array(rows)) => {
                for r in rows {
                    if r.get("kind").and_then(Value::as_str) == Some("queen") {
                        if let Some(name) = r.get("name").and_then(Value::as_str) {
                            if name != "__QUEUE_MODE__" {
                                candidates.push(name.to_string());
                            }
                        }
                    }
                }
            }
            (Shape::Lagging, Value::Array(rows)) => {
                for r in rows {
                    if r.get("kind").and_then(Value::as_str) == Some("queen") {
                        if let Some(name) = r.get("consumer_group").and_then(Value::as_str) {
                            if name != "__QUEUE_MODE__" {
                                candidates.push(name.to_string());
                            }
                        }
                    }
                }
            }
            (Shape::Detail(g), Value::Object(map)) if g != "__QUEUE_MODE__" => {
                if map
                    .values()
                    .any(|e| e.get("kind").and_then(Value::as_str) == Some("queen"))
                {
                    candidates.push(g.clone());
                }
            }
            _ => return true,
        }
        candidates.sort();
        candidates.dedup();
        if candidates.is_empty() {
            return true;
        }

        use crate::rsm::facade::real::{iso_ms, kafka_groups};
        let mut kafka: HashMap<String, kafka_groups::KafkaGroup> = HashMap::new();
        // How many of the candidates the home answered for.
        let mut told = 0;
        for chunk in candidates.chunks(100) {
            let mut keys: Vec<String> = Vec::with_capacity(chunk.len() * 2);
            let mut idx_map: HashMap<String, String> = HashMap::with_capacity(chunk.len());
            let mut live_map: HashMap<String, String> = HashMap::with_capacity(chunk.len());
            for g in chunk {
                let ik = kafka_groups::index_key(g);
                let pk = kafka_groups::presence_key(g);
                keys.push(ik.clone());
                keys.push(pk.clone());
                idx_map.insert(ik, g.clone());
                live_map.insert(pk, g.clone());
            }
            let kv_req = KvReq {
                ops: vec![json!({
                    "op": "getMany",
                    "ns": namespaces::KAFKA_KV_NS,
                    "keys": keys,
                })],
            };
            // Wherever the home is now: this node may know it from before a move.
            let asked = self.kv(next_ctx(ctx), kv_req);
            let Ok(Ok(out)) = tokio::time::timeout_at(ctx.deadline.instant().into(), asked).await
            else {
                break;
            };
            let rows = out.results.first().and_then(|r| r.get("rows"));
            let Some(rows) = rows.and_then(Value::as_array) else {
                break;
            };
            told += chunk.len();
            for row in rows {
                let Some(key) = row.get("key").and_then(Value::as_str) else {
                    continue;
                };
                if let Some(g) = idx_map.get(key) {
                    kafka.entry(g.clone()).or_default();
                } else if let Some(g) = live_map.get(key) {
                    let entry = kafka.entry(g.clone()).or_default();
                    let updated_us = row
                        .get("updatedAt")
                        .and_then(Value::as_str)
                        .and_then(crate::rsm::dashboard::model::parse_ts_us)
                        .unwrap_or_else(|| crate::util::now_epoch_ms().saturating_mul(1_000));
                    if let Some(v) = row.get("value") {
                        entry.presence = kafka_groups::Presence::parse_value(v, updated_us);
                    }
                }
            }
        }
        let untold: HashSet<String> = candidates.split_off(told).into_iter().collect();
        if kafka.is_empty() && untold.is_empty() {
            return true;
        }
        let now = crate::util::now_epoch_ms().saturating_mul(1_000);
        let apply_readers =
            |o: &mut Map<String, Value>, k: &kafka_groups::KafkaGroup, queue: &str| {
                let live = k.on(queue, now);
                o.insert("kind".into(), json!("kafka"));
                o.insert(
                    "liveMembers".into(),
                    live.map_or(Value::Null, |l| json!(l.live_members)),
                );
                o.insert(
                    "lastSeenAt".into(),
                    live.and_then(|l| l.last_seen_us)
                        .map_or(Value::Null, |us| json!(iso_ms(us))),
                );
                o.insert(
                    "inactiveSeconds".into(),
                    live.and_then(|l| l.inactive_seconds(now))
                        .map_or(Value::Null, |s| json!(s)),
                );
                live
            };
        match (shape, merged) {
            (Shape::List, Value::Array(rows)) => {
                for r in rows {
                    let Some(o) = r.as_object_mut() else {
                        continue;
                    };
                    if o.get("kind").and_then(Value::as_str) != Some("queen") {
                        continue;
                    }
                    let Some(name) = o.get("name").and_then(Value::as_str).map(str::to_string)
                    else {
                        continue;
                    };
                    if untold.contains(&name) {
                        o.insert("kind".into(), Value::Null);
                    }
                    let Some(k) = kafka.get(&name) else {
                        continue;
                    };
                    let queue = o
                        .get("queueName")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let live = apply_readers(o, k, &queue);
                    if let Some(l) = live {
                        let max_time_lag = o.get("maxTimeLag").and_then(Value::as_i64).unwrap_or(0);
                        let state = if !l.live {
                            "Empty"
                        } else if max_time_lag > 300 {
                            "Lagging"
                        } else {
                            "Stable"
                        };
                        o.insert("state".into(), json!(state));
                    }
                }
            }
            (Shape::Lagging, Value::Array(rows)) => {
                for r in rows {
                    let Some(o) = r.as_object_mut() else {
                        continue;
                    };
                    if o.get("kind").and_then(Value::as_str) != Some("queen") {
                        continue;
                    }
                    if let Some(name) = o.get("consumer_group").and_then(Value::as_str) {
                        if kafka.contains_key(name) {
                            o.insert("kind".into(), json!("kafka"));
                        } else if untold.contains(name) {
                            o.insert("kind".into(), Value::Null);
                        }
                    }
                }
            }
            (Shape::Detail(g), Value::Object(map)) => {
                for (queue, entry) in map.iter_mut() {
                    let Some(o) = entry.as_object_mut() else {
                        continue;
                    };
                    if o.get("kind").and_then(Value::as_str) != Some("queen") {
                        continue;
                    }
                    if let Some(k) = kafka.get(&g) {
                        let _ = apply_readers(o, k, queue);
                    } else if untold.contains(&g) {
                        o.insert("kind".into(), Value::Null);
                    }
                }
            }
            _ => {}
        }
        untold.is_empty()
    }

    // -----------------------------------------------------------------------
    // Configure: the queue goes to its home's group
    // -----------------------------------------------------------------------

    /// `POST /api/v1/configure`. A queue that is made in another group than
    /// the tenant's home has its row there first: so no router, and no first
    /// contact, makes the queue anywhere else meanwhile (the home refuses to,
    /// and the routers learn where it is; [`GroupRouter::configure_named`]).
    async fn ns_configure(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let tenant = ctx.tenant.clone();
        let Ok(body) = serde_json::from_slice::<Value>(&req.body) else {
            return self.serve(&tenant).api(ctx, req).await;
        };
        let Some(queue) = body.get("queue").and_then(Value::as_str) else {
            return self.serve(&tenant).api(ctx, req).await;
        };
        let label = body
            .get("options")
            .and_then(|o| o.get("namespace"))
            .or_else(|| body.get("namespace"))
            .and_then(Value::as_str)
            .filter(|l| !l.is_empty());
        self.configure_named(ctx, req, Named::Queue, queue, label)
            .await
    }

    // -----------------------------------------------------------------------
    // The namespace routes
    // -----------------------------------------------------------------------

    /// `GET /api/v1/namespaces`, `GET /api/v1/namespaces/:name` and
    /// `PUT /api/v1/namespaces/:name` (`{"group": g}`): the tenant's
    /// namespaces, one of them, and placing one in a group.
    async fn namespaces_api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let tenant = ctx.tenant.clone();
        let rest = req
            .path
            .trim_matches('/')
            .trim_start_matches("api/v1/namespaces")
            .trim_matches('/')
            .to_string();
        let name = percent_decode(&rest);
        // `<ns>/aliases` (part 5).
        if let Some(ns) = name.strip_suffix("/aliases") {
            return match req.method.as_str() {
                "PUT" => {
                    let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                    self.put_aliases(&ctx, ns, &body).await
                }
                _ => Ok(joined(
                    405,
                    json!({"code": "method_not_allowed", "error": "PUT"}),
                )),
            };
        }
        let d = self.default_group(&tenant);
        if d == UNKNOWN {
            return Err(lost_its_way());
        }
        let groups = json!({
            "default": d,
            "tenantGroups": self.tenant_groups,
            "namespaceGroups": self.namespace_groups(),
        });
        match (req.method.as_str(), name.is_empty()) {
            ("GET", true) => Ok(self.routing_map(&ctx, groups).await),
            ("GET", false) => {
                let cat = self.catalog_now(&ctx).await?;
                let placed = cat.namespaces.get(&name).copied();
                let version = cat.versions.get(&name).copied();
                let named = |m: &HashMap<String, String>| -> Vec<String> {
                    let mut v: Vec<String> = m
                        .iter()
                        .filter(|(_, ns)| **ns == name)
                        .map(|(k, _)| k.clone())
                        .collect();
                    v.sort();
                    v
                };
                let aliases =
                    json!({"kv": named(&cat.kv_aliases), "locks": named(&cat.lock_aliases)});
                Ok(joined(
                    200,
                    json!({
                        "namespace": name,
                        "group": placed.unwrap_or(d),
                        "subCluster": placed.unwrap_or(d),
                        "placementVersion": version,
                        "aliases": aliases,
                        "declared": placed.is_some(),
                    }),
                ))
            }
            ("PUT", false) => {
                let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                // A cluster of sub-clusters places by a move (part 5): a
                // number, or "auto" for the one with the most room, picked
                // once.
                if body.get("subCluster").is_some() {
                    let skip = body["skipConsumed"].as_bool().unwrap_or(false);
                    return self
                        .place_by_move(&ctx, &name, &body["subCluster"], skip)
                        .await;
                }
                let Some(group) = body
                    .get("group")
                    .and_then(Value::as_u64)
                    .map(|g| g as usize)
                else {
                    return Ok(joined(
                        400,
                        json!({"code": "bad_request", "error": "group is required"}),
                    ));
                };
                if !namespaces::valid_name(&name) {
                    return Ok(joined(
                        400,
                        json!({"code": "bad_request", "error": format!(
                            "namespace {name:?} does not match ^[a-z0-9][a-z0-9._-]*$ (at most {} bytes, no queen- prefix)",
                            namespaces::MAX_NAME_LEN
                        )}),
                    ));
                }
                let taking = self.namespace_groups();
                if group != d && !taking.contains(&group) {
                    return Ok(joined(
                        400,
                        json!({"code": "bad_request", "error": format!(
                            "group {group} is not a namespace group of this cluster (they are {taking:?}), nor the tenant's default group {d}"
                        )}),
                    ));
                }
                // In a cluster of sub-clusters a namespace that lives in
                // `group` already is placed as by `{"subCluster": group}`: a
                // move can be about to take it away, or its home with it. So
                // is one whose place cannot be read now, and one whose home
                // has left `group` and this node did not know it yet.
                if self.cluster.is_some() {
                    let lives = self.lives_in(&ctx, &name).await;
                    let elsewhere =
                        lives.is_some_and(|(at, placed)| at != group && (placed || group != d));
                    if !elsewhere {
                        return self.place_by_move(&ctx, &name, &json!(group), false).await;
                    }
                }
                // The acceptance first, in the namespace's group; then the
                // catalog's row, which every router reads.
                let place = crate::rsm::planner::catalog::CatalogOp::Place {
                    namespace: name.clone(),
                    group: group as u32,
                };
                if group != d {
                    if let Some(out) = self.takes_none(group).await {
                        return Ok(out);
                    }
                    if let Err(e) = self
                        .group(group)
                        .catalog_change(next_ctx(&ctx), place)
                        .await
                    {
                        return Ok(catalog_refused(&e));
                    }
                    // A retirement of it that has not seen the acceptance is
                    // seen here. Until 2026-12-23 a namespace could be placed
                    // in a sub-cluster that was retired, or about to be, and
                    // what it got there went with the disks. The acceptance
                    // stays: a retirement that still looks has to find it.
                    if let Some(out) = self.takes_none(group).await {
                        return Ok(out);
                    }
                }
                if let Err(e) = self.place_by_home(&ctx, &name, group, d).await {
                    return Ok(catalog_refused(&e));
                }
                self.catalogs.learn(
                    &tenant,
                    &WrongGroup {
                        group,
                        namespace: Some(name.clone()),
                        queue: None,
                        placed: true,
                        version: None,
                    },
                );
                Ok(joined(
                    200,
                    json!({"namespace": name, "group": group, "declared": true}),
                ))
            }
            _ => Ok(joined(
                405,
                json!({"code": "method_not_allowed", "error": "GET or PUT"}),
            )),
        }
    }

    /// The routing call, `GET /api/v1/namespaces`: what a client needs to
    /// send each request straight to the leader of its namespace's group,
    /// read now (the catalog at its group's read index, each group's
    /// membership from the group itself), from any node:
    ///
    /// - `namespaces`: every placed namespace and its group;
    /// - `queues`: every queue configured into a namespace of another group
    ///   than the tenant's default (its catalog row). Every other queue is in
    ///   the default namespace, in `groups.default`, whatever its name;
    /// - `groups`: the tenant's default group, how many groups place
    ///   tenants, the namespace groups;
    /// - `routes`: each group's nodes (`id`, client `address`, `voter`, in id
    ///   order) and its `leader` (null while not known);
    /// - `version`: a hash of all the rest, the same from every node that
    ///   reads the same, another as soon as any of it changes (a placement, a
    ///   queue's row, a member, a leader).
    ///
    /// The map only saves a client a hop: the router still routes and fences
    /// every call. A catalog that cannot be read is a `503` (a client keeps
    /// the map it has); a group whose membership does not come back within
    /// [`ROUTE_GROUP_WAIT`] is listed with no node and no leader.
    async fn routing_map(&self, ctx: &ReqCtx, groups: Value) -> ApiOut {
        let d = self.default_group(&ctx.tenant);
        let cat = match read_catalog(&*self.group(d), ctx).await {
            Ok(cat) => {
                let cat = Arc::new(cat);
                self.catalogs.put(&ctx.tenant, cat.clone());
                cat
            }
            Err(e) => {
                return joined(
                    503,
                    json!({"code": "unavailable", "error": format!(
                        "the tenant's namespace catalog could not be read from group {d}: {e}"
                    )}),
                )
            }
        };
        let mut ns: Vec<Value> = cat
            .namespaces
            .iter()
            .map(|(n, g)| json!({"namespace": n, "group": g}))
            .collect();
        ns.sort_by(|a, b| a["namespace"].as_str().cmp(&b["namespace"].as_str()));
        let mut qs: Vec<Value> = cat
            .queues
            .iter()
            .map(|(q, n)| json!({"queue": q, "namespace": n}))
            .collect();
        qs.sort_by(|a, b| a["queue"].as_str().cmp(&b["queue"].as_str()));
        // By number, so that every node makes the same map.
        let mut order = self.group_order(&ctx.tenant);
        order.retain(|g| *g != UNKNOWN);
        order.sort_unstable();
        let asks = order.into_iter().map(|g| self.group_route(ctx, g));
        let routes: Vec<Value> = futures_util::future::join_all(asks).await;
        let mut map = json!({"namespaces": ns, "queues": qs, "groups": groups, "routes": routes});
        map["version"] = json!(routing_version(&map));
        joined(200, map)
    }

    /// Group `g`'s route: its members as its raft membership lists them and
    /// its leader, asked of the group itself (this node's member of it, which
    /// asks its leader, or a member over the network). Bounded by
    /// [`ROUTE_GROUP_WAIT`]: no answer is no node and no leader.
    async fn group_route(&self, ctx: &ReqCtx, g: usize) -> Value {
        let wait = ctx.deadline.remaining().min(ROUTE_GROUP_WAIT);
        let sub = ReqCtx {
            deadline: crate::rsm::facade::Deadline::after(wait),
            ..next_ctx(ctx)
        };
        let answer = tokio::time::timeout(
            wait + Duration::from_secs(1),
            self.group(g).raft_membership(sub),
        )
        .await;
        let (leader, nodes) = match answer {
            Ok(Ok(out)) if is_ok(out.status) => route_of_membership(&out.body),
            _ => (None, Vec::new()),
        };
        json!({"group": g, "leader": leader, "nodes": nodes})
    }

    // -----------------------------------------------------------------------
    // Reads of one queue, pops, renews
    // -----------------------------------------------------------------------

    /// The group of a queue, by the cached catalog (for calls that cannot be
    /// refused for living elsewhere, and whose stale answer is only empty).
    pub(super) async fn queue_group(&self, ctx: &ReqCtx, queue: &str) -> usize {
        let cat = self.catalog(ctx).await;
        self.group_of_queue(&cat, &ctx.tenant, queue)
    }

    /// The group of a namespace, by the cached catalog.
    pub(super) async fn namespace_group(&self, ctx: &ReqCtx, ns: &str) -> usize {
        let cat = self.catalog(ctx).await;
        self.group_of_ns(&cat, &ctx.tenant, ns)
    }

    /// [`Rsm::connectors_at`]: one call to each sub-cluster that runs some of
    /// them, all at the same time. One that does not answer within the call's
    /// deadline leaves its own connectors without a status, and no others.
    pub(super) async fn ask_connectors(
        &self,
        ctx: ReqCtx,
        asks: Vec<(ConnectorHome, String)>,
    ) -> Vec<ConnectorAt> {
        let mut out = Vec::with_capacity(asks.len());
        // By group: where its connectors are in `asks`, and their names.
        let mut elsewhere: BTreeMap<usize, (Vec<usize>, Vec<String>)> = BTreeMap::new();
        for (i, (home, name)) in asks.into_iter().enumerate() {
            let g = match &home {
                _ if !self.namespaces_on() => self.default_group(&ctx.tenant),
                ConnectorHome::Namespace(ns) => self.namespace_group(&ctx, ns).await,
                ConnectorHome::Queue(queue) => self.queue_group(&ctx, queue).await,
            };
            if self.is_local(g) {
                out.push(ConnectorAt::Here);
                continue;
            }
            out.push(ConnectorAt::NoAnswer);
            let (at, names) = elsewhere.entry(g).or_default();
            at.push(i);
            names.push(name);
        }
        let calls = elsewhere.into_iter().map(|(g, (at, names))| {
            let (group, ctx) = (self.group(g), next_ctx(&ctx));
            async move {
                let wait = ctx.deadline.remaining();
                let said = tokio::time::timeout(wait, group.connector_statuses(ctx, names)).await;
                (at, said)
            }
        });
        for (at, said) in futures_util::future::join_all(calls).await {
            let Ok(Ok(said)) = said else { continue };
            for (i, status) in at.into_iter().zip(said) {
                out[i] = ConnectorAt::There(status);
            }
        }
        out
    }

    /// The group of namespace `ns` by its tenant's catalog, read now, and
    /// whether a row of its own places it there: without one it is a part of
    /// the tenant's home, and goes where the home goes. `None` when the
    /// catalog cannot be read, or names a group this node has not learned yet.
    pub(super) async fn lives_in(&self, ctx: &ReqCtx, ns: &str) -> Option<(usize, bool)> {
        let cat = self.read_home(&next_ctx(ctx)).await?;
        let placed = cat.namespaces.get(ns).copied();
        let at = placed
            .or_else(|| cat.namespaces.get(namespaces::DEFAULT).copied())
            .unwrap_or_else(|| self.default_group(&ctx.tenant));
        (at < self.group_count()).then_some((at, placed.is_some()))
    }

    /// Place namespace `ns` in group `home`, its tenant's home, which it is a
    /// part of (`CatalogOp::PlaceHere`): `true` once it has a row there.
    /// `false` when that group says it lives elsewhere by now: the caller
    /// reads the catalog again ([`GroupRouter::lives_in`]).
    pub(super) async fn place_here(
        &self,
        ctx: &ReqCtx,
        ns: &str,
        home: usize,
    ) -> Result<bool, RsmError> {
        let op = crate::rsm::planner::catalog::CatalogOp::PlaceHere {
            namespace: ns.to_string(),
        };
        let placed = WrongGroup {
            group: home,
            namespace: Some(ns.to_string()),
            queue: None,
            placed: true,
            version: None,
        };
        match self.group(home).catalog_change(next_ctx(ctx), op).await {
            Ok(()) => {
                self.catalogs.learn(&ctx.tenant, &placed);
                Ok(true)
            }
            Err(e) => match wrong_of_rsm(&e) {
                Some(w) => {
                    self.learn(ctx, &w).await;
                    Ok(false)
                }
                None => Err(e),
            },
        }
    }

    /// The second half of placing namespace `ns` in group `group`, which has
    /// accepted it: the tenant's home, group `d`, names it there.
    ///
    /// When the home refuses for good, as the namespace has data there or lives
    /// elsewhere, the acceptance goes again (`CatalogOp::Unplace`). Until
    /// 2026-12-23 it stayed, and no call took it away: the sub-cluster could
    /// not be retired any more, and a restored home was told that the namespace
    /// lives there. After any other error it is not known what the home did:
    /// the acceptance stays, and the same call sent again places the namespace
    /// or clears it.
    ///
    /// Another call can place `ns` there at that moment, once the home has lost
    /// what it had of it. So a call that was refused asks the home afterwards,
    /// and one that was not has `group` accept it once more: whichever of the
    /// two is the last leaves the acceptance there.
    async fn place_by_home(
        &self,
        ctx: &ReqCtx,
        ns: &str,
        group: usize,
        d: usize,
    ) -> Result<(), RsmError> {
        use crate::rsm::planner::catalog::{CatalogOp, CATALOG_CONFLICT, NAMESPACE_HAS_DATA};
        let place = CatalogOp::Place {
            namespace: ns.to_string(),
            group: group as u32,
        };
        let placed = self
            .group(d)
            .catalog_change(next_ctx(ctx), place.clone())
            .await;
        let refused = matches!(&placed, Err(RsmError::Rejected { code, .. })
            if code == NAMESPACE_HAS_DATA || code == CATALOG_CONFLICT);
        if group == d || !(refused || placed.is_ok()) {
            return placed;
        }
        let there = self.group(group);
        if refused {
            let back = CatalogOp::Unplace {
                namespace: ns.to_string(),
            };
            if let Err(e) = there.catalog_change(next_ctx(ctx), back).await {
                tracing::debug!(target: "rsm", tenant = %ctx.tenant, namespace = ns, group, error = %e, "namespaces: the acceptance of a refused placement stays");
            }
            if self.lives_in(ctx, ns).await != Some((group, true)) {
                return placed;
            }
        }
        if let Err(e) = there.catalog_change(next_ctx(ctx), place).await {
            tracing::debug!(target: "rsm", tenant = %ctx.tenant, namespace = ns, group, error = %e, "namespaces: a placement was not accepted once more");
        }
        placed
    }
}

impl Catalogs {
    /// Drop `tenant`'s cached catalog: the next call reads it again.
    pub(super) fn forget(&self, tenant: &str) {
        let _w = self.writing();
        let map = self.by_tenant.load();
        if map.contains_key(tenant) {
            let mut next = (**map).clone();
            next.remove(tenant);
            self.by_tenant.store(Arc::new(next));
        }
        self.set_home(tenant, None);
    }
}

/// A sub-call's context: the same call, a request id of its own.
pub(super) fn next_ctx(ctx: &ReqCtx) -> ReqCtx {
    ReqCtx {
        request_id: crate::util::uuidv7_bytes(),
        ..ctx.clone()
    }
}

/// A catalog change a group refused, as the route's answer.
impl GroupRouter {
    /// `PUT /api/v1/namespaces/<ns>/aliases` with `{"kv": [...], "locks":
    /// [...]}`: those KV namespaces, and the locks of those names, belong to
    /// `ns` (part 5), so a move takes them with it. Refused (`409
    /// alias_elsewhere`) when one holds data in another group than `ns`'s:
    /// an alias moves no data. Written in `ns`'s group first, then in the
    /// catalog; each row once.
    async fn put_aliases(&self, ctx: &ReqCtx, ns: &str, body: &Value) -> Result<ApiOut, RsmError> {
        let tenant = ctx.tenant.clone();
        let names = |k: &str| -> Vec<String> {
            body.get(k)
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };
        let (kv, locks) = (names("kv"), names("locks"));
        if !namespaces::valid_name(ns) || ns.is_empty() {
            return Ok(joined(
                400,
                json!({"code": "bad_request", "error": format!("namespace {ns:?} is not a valid name")}),
            ));
        }
        let cat = self.catalog_now(ctx).await?;
        let g = self.group_of_ns(&cat, &tenant, ns);
        let d = self.default_group(&tenant);
        // Where each named thing holds data today.
        for x in &kv {
            let gx = self.group_of_kv_ns(&cat, &tenant, x, None);
            if gx != g && self.holds_kv(ctx, gx, x, "").await? {
                return Ok(joined(
                    409,
                    json!({"code": "alias_elsewhere", "kvNamespace": x, "subCluster": gx,
                           "error": format!("KV namespace {x:?} holds data in sub-cluster {gx}, \
                                             not in {ns:?}'s ({g}): an alias moves no data")}),
                ));
            }
        }
        for l in &locks {
            let gl = self.group_of_kv_ns(
                &cat,
                &tenant,
                namespaces::LOCKS_KV_NS,
                Some(&format!("{l}#")),
            );
            if gl != g
                && self
                    .holds_kv(
                        ctx,
                        gl,
                        namespaces::LOCKS_KV_NS,
                        &format!("{l}{}", crate::locks::SLOT_SEP),
                    )
                    .await?
            {
                return Ok(joined(
                    409,
                    json!({"code": "alias_elsewhere", "lock": l, "subCluster": gl,
                           "error": format!("lock {l:?} is held in sub-cluster {gl}, not in \
                                             {ns:?}'s ({g}): release it first")}),
                ));
            }
        }
        let ops = kv
            .iter()
            .map(|x| (namespaces::ALIAS_KV, x))
            .chain(locks.iter().map(|l| (namespaces::ALIAS_LOCK, l)))
            .map(
                |(kind, name)| crate::rsm::planner::catalog::CatalogOp::Alias {
                    kind: kind.to_string(),
                    name: name.clone(),
                    namespace: ns.to_string(),
                },
            );
        for op in ops {
            for group in if g != d { vec![g, d] } else { vec![d] } {
                if let Err(e) = self
                    .group(group)
                    .catalog_change(next_ctx(ctx), op.clone())
                    .await
                {
                    return Ok(catalog_refused(&e));
                }
            }
        }
        self.catalogs.forget(&tenant);
        Ok(joined(
            200,
            json!({"namespace": ns, "aliases": {"kv": kv, "locks": locks}}),
        ))
    }

    /// Whether group `g` holds a key of KV namespace `kv_ns` under `prefix`.
    async fn holds_kv(
        &self,
        ctx: &ReqCtx,
        g: usize,
        kv_ns: &str,
        prefix: &str,
    ) -> Result<bool, RsmError> {
        let page = self
            .group(g)
            .kv_list(
                next_ctx(ctx),
                KvListReq {
                    namespace: kv_ns.to_string(),
                    prefix: prefix.to_string(),
                    after: None,
                    limit: Some(1),
                    keys_only: true,
                    include_expired: false,
                },
            )
            .await
            .map_err(|e| match e {
                KvFailure::Rsm(e) => e,
                other => RsmError::Internal(format!("an alias's check: {other:?}")),
            })?;
        let v: Value = serde_json::from_str(&page).unwrap_or(Value::Null);
        Ok(v.get("rows")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty()))
    }
}

fn catalog_refused(e: &RsmError) -> ApiOut {
    let (status, code) = match e {
        RsmError::Rejected { code, .. }
            if code == crate::rsm::planner::catalog::NAMESPACE_HAS_DATA =>
        {
            (409, code.clone())
        }
        RsmError::Rejected { code, .. }
            if code == crate::rsm::planner::catalog::CATALOG_CONFLICT =>
        {
            (409, code.clone())
        }
        RsmError::Rejected { code, .. }
            if code == crate::rsm::planner::catalog::NEEDS_VERSION_9 =>
        {
            (503, code.clone())
        }
        RsmError::Rejected { code, .. } => (400, code.clone()),
        other => (503, other.code().to_string()),
    };
    joined(status, json!({"code": code, "error": e.to_string()}))
}

// ---------------------------------------------------------------------------
// Record reads: cut by group, the answers put back in entry order
// ---------------------------------------------------------------------------

impl GroupRouter {
    /// A record read: each entry to the group its queue's namespace lives
    /// in; the entries a group refuses as living elsewhere go again where
    /// the refusal points. Until 2026-12-21 a fetch went once to the group
    /// the router's catalog named, and that group answered from what it held
    /// of a namespace a move took away (Jepsen mv-dedup-part, 2026-12-20).
    ///
    /// When a waiting fetch (`max_wait_ms > 0 && min_bytes > 0`) spans
    /// multiple sub-clusters, run an immediate non-blocking pass first; if
    /// enough bytes are already available, return without stalling on idle
    /// sub-clusters. Otherwise race the waiting passes across sub-clusters
    /// so the first sub-cluster to deliver records wakes the fetch and sweeps
    /// the others without waiting out their full `max_wait_ms`.
    pub(super) async fn ns_fetch_records(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<RecordsHeld, RsmError> {
        if entries.is_empty() {
            return Ok(RecordsHeld {
                entries: Vec::new(),
                held: None,
                waited: false,
                no_room: None,
            });
        }
        if max_wait_ms > 0 && min_bytes > 0 && entries.len() > 1 {
            let cat = self.catalog(&ctx).await;
            let g = self.group_of_queue(&cat, &ctx.tenant, &entries[0].queue);
            if entries
                .iter()
                .any(|e| self.group_of_queue(&cat, &ctx.tenant, &e.queue) != g)
            {
                let first = self.ns_fetch_records_pass(&ctx, &entries, 0, 0).await?;
                let first_bytes = Self::fetched_payload_bytes(&first.entries);
                if first_bytes >= min_bytes {
                    return Ok(first);
                }
                return self
                    .ns_fetch_records_race(
                        &ctx,
                        &entries,
                        first,
                        first_bytes,
                        max_wait_ms,
                        min_bytes,
                    )
                    .await;
            }
        }
        self.ns_fetch_records_pass(&ctx, &entries, max_wait_ms, min_bytes)
            .await
    }

    async fn ns_fetch_records_race(
        &self,
        ctx: &ReqCtx,
        entries: &[RecordFetch],
        first: RecordsHeld,
        first_bytes: usize,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<RecordsHeld, RsmError> {
        use futures_util::stream::{FuturesUnordered, StreamExt};
        let cat = self.catalog(ctx).await;
        let todo: Vec<usize> = (0..entries.len()).collect();
        let queues: Vec<&str> = entries.iter().map(|e| e.queue.as_str()).collect();
        let by = self.by_group(&cat, &ctx.tenant, &queues, &todo);
        if by.len() <= 1 {
            return self
                .ns_fetch_records_pass(ctx, entries, max_wait_ms, min_bytes)
                .await;
        }
        let mut futs = FuturesUnordered::new();
        for (g, idx) in by {
            let part: Vec<RecordFetch> = idx.iter().map(|&i| entries[i].clone()).collect();
            let already: usize = idx
                .iter()
                .map(|&i| {
                    first.entries[i]
                        .records
                        .iter()
                        .map(|r| r.payload.len())
                        .sum::<usize>()
                })
                .sum();
            let g_min = if already > 0 {
                min_bytes
            } else {
                min_bytes.saturating_sub(first_bytes).max(1)
            };
            let (group, sub) = (self.group(g), ctx.clone());
            futs.push(async move {
                (
                    idx,
                    group.fetch_records(sub, part, max_wait_ms, g_min).await,
                )
            });
        }
        let mut out: Vec<Option<RecordsFetched>> = (0..entries.len()).map(|_| None).collect();
        let mut held: Option<crate::membudget::Permit> = None;
        let (mut waited, mut no_room) = (false, None::<Duration>);
        while let Some((idx, res)) = futs.next().await {
            let a = match res {
                Ok(a) => a,
                Err(e) => match wrong_of_rsm(&e) {
                    // Where it went is found by the pass.
                    Some(_) => {
                        drop(futs);
                        return self.ns_fetch_records_pass(ctx, entries, 0, 0).await;
                    }
                    None => return Err(e),
                },
            };
            let got = Self::fetched_payload_bytes(&a.entries);
            for (k, e) in a.entries.into_iter().enumerate() {
                if let Some(&i) = idx.get(k) {
                    out[i] = Some(e);
                }
            }
            if let Some(p) = a.held {
                match held.as_mut() {
                    Some(h) => h.absorb(p),
                    None => held = Some(p),
                }
            }
            waited |= a.waited;
            no_room = no_room.max(a.no_room);
            if got > 0 {
                // Cancel waiting on the other sub-clusters and sweep them once
                // with zero wait so any concurrently-arrived records come along.
                drop(futs);
                let rest_idx: Vec<usize> = out
                    .iter()
                    .enumerate()
                    .filter_map(|(i, slot)| slot.is_none().then_some(i))
                    .collect();
                if !rest_idx.is_empty() {
                    let rest_entries: Vec<RecordFetch> =
                        rest_idx.iter().map(|&i| entries[i].clone()).collect();
                    let swept = self.ns_fetch_records_pass(ctx, &rest_entries, 0, 0).await?;
                    for (k, e) in swept.entries.into_iter().enumerate() {
                        if let Some(&i) = rest_idx.get(k) {
                            out[i] = Some(e);
                        }
                    }
                    if let Some(p) = swept.held {
                        match held.as_mut() {
                            Some(h) => h.absorb(p),
                            None => held = Some(p),
                        }
                    }
                    waited |= swept.waited;
                    no_room = no_room.max(swept.no_room);
                }
                break;
            }
        }
        Ok(RecordsHeld {
            entries: out.into_iter().map(Option::unwrap_or_default).collect(),
            held,
            waited,
            no_room,
        })
    }

    async fn ns_fetch_records_pass(
        &self,
        ctx: &ReqCtx,
        entries: &[RecordFetch],
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<RecordsHeld, RsmError> {
        let queues: Vec<&str> = entries.iter().map(|e| e.queue.as_str()).collect();
        let (fetched, parts) = self
            .each_to_its_group(ctx, &queues, |group, ctx, idx| {
                let part: Vec<RecordFetch> = idx.iter().map(|&i| entries[i].clone()).collect();
                async move {
                    let asked = part.len();
                    let mut a = group
                        .fetch_records(ctx, part, max_wait_ms, min_bytes)
                        .await?;
                    let mut got = std::mem::take(&mut a.entries);
                    got.resize_with(asked, RecordsFetched::default);
                    Ok::<_, RsmError>((got, a))
                }
            })
            .await?;
        let mut all = RecordsHeld {
            entries: fetched,
            held: None,
            waited: false,
            no_room: None,
        };
        for a in parts {
            if let Some(p) = a.held {
                match all.held.as_mut() {
                    Some(h) => h.absorb(p),
                    None => all.held = Some(p),
                }
            }
            all.waited |= a.waited;
            all.no_room = all.no_room.max(a.no_room);
        }
        Ok(all)
    }

    /// Total payload bytes across a slice of fetched entries.
    fn fetched_payload_bytes(entries: &[RecordsFetched]) -> usize {
        entries
            .iter()
            .map(|e| e.records.iter().map(|r| r.payload.len()).sum::<usize>())
            .sum()
    }

    /// [`GroupRouter::ns_fetch_records`] for the log's records.
    pub(super) async fn ns_fetch_log(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<Vec<RecordsFetched>, RsmError> {
        let queues: Vec<&str> = entries.iter().map(|e| e.queue.as_str()).collect();
        let (fetched, _) = self
            .each_to_its_group(&ctx, &queues, |group, ctx, idx| {
                let part: Vec<RecordFetch> = idx.iter().map(|&i| entries[i].clone()).collect();
                async move {
                    let asked = part.len();
                    let mut got = group.fetch_log(ctx, part, max_wait_ms, min_bytes).await?;
                    got.resize_with(asked, RecordsFetched::default);
                    Ok::<_, RsmError>((got, ()))
                }
            })
            .await?;
        Ok(fetched)
    }

    pub(super) async fn ns_partitions_changed(
        &self,
        ctx: ReqCtx,
        asks: Vec<ChangedAsk>,
    ) -> Result<PartitionsChanged, RsmError> {
        if asks.is_empty() {
            return self.serve(&ctx.tenant).partitions_changed(ctx, asks).await;
        }
        let queues: Vec<&str> = asks.iter().map(|a| a.queue.as_str()).collect();
        let (entries, safe) = self
            .each_to_its_group(&ctx, &queues, |group, ctx, idx| {
                let part: Vec<ChangedAsk> = idx.iter().map(|&i| asks[i].clone()).collect();
                async move {
                    let a = group.partitions_changed(ctx, part).await?;
                    Ok::<_, RsmError>((a.entries, a.safe_time_us))
                }
            })
            .await?;
        Ok(PartitionsChanged {
            // A window is complete everywhere only up to the least of the
            // groups' safe times.
            safe_time_us: safe.into_iter().min().unwrap_or(0),
            entries,
        })
    }

    /// A renew: the group that gave out the lease, then the others when that
    /// one renewed nothing. A lease moves with its namespace and keeps the id
    /// it was given where it was taken.
    pub(super) async fn ns_renew(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError> {
        let renewed = |out: &RenewOut| {
            serde_json::from_str::<Value>(&out.body)
                .is_ok_and(|v| v["renewed"].as_u64().unwrap_or(0) > 0)
        };
        let tagged = self.group_of_lease_id(&ctx.tenant, &req.lease_id);
        self.note_ids(&ctx.tenant, [(Some(req.lease_id.as_str()), None)], tagged);
        let first = self.group(tagged).renew(ctx.clone(), req.clone()).await?;
        if renewed(&first) {
            return Ok(first);
        }
        let others = self.group_order(&ctx.tenant);
        let others = others.into_iter().filter(|g| *g != tagged);
        let answers = futures_util::future::join_all(others.map(|g| {
            let (h, c, r) = (self.group(g), ctx.clone(), req.clone());
            async move { (g, h.renew(c, r).await) }
        }))
        .await;
        let mut failed = None;
        for (g, answer) in answers {
            match answer {
                Ok(out) if renewed(&out) => {
                    self.note(g);
                    return Ok(out);
                }
                Ok(_) => {}
                Err(e) => failed = Some(e),
            }
        }
        // A group that did not answer may have it.
        failed.map_or(Ok(first), Err)
    }

    /// Every queue's timers, from every group, joined.
    pub(super) async fn ns_timers_list_all(
        &self,
        ctx: ReqCtx,
        req: TimersAllReq,
    ) -> Result<TimerReadOut, RsmError> {
        let order = self.group_order(&ctx.tenant);
        let answers = futures_util::future::join_all(order.iter().map(|&g| {
            let (h, c, r) = (self.group(g), ctx.clone(), req.clone());
            async move { h.timers_list_all(c, r).await }
        }))
        .await;
        let mut merged: Option<Value> = None;
        for a in answers {
            let v: Value = serde_json::from_str(&a?.body).unwrap_or(Value::Null);
            merged = Some(match merged.take() {
                None => v,
                Some(m) => merge_json(m, v, ""),
            });
        }
        Ok(TimerReadOut {
            body: merged.unwrap_or(Value::Null).to_string(),
        })
    }
}

/// A push answer's object for a message the push could not place.
fn error_item(index: usize, queue: &str, error: &str) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("index".into(), json!(index));
    m.insert("queueName".into(), json!(queue));
    m.insert("status".into(), json!("error"));
    m.insert("error".into(), json!(error));
    m
}

/// Merge two JSON answers of the same route from two groups: arrays joined,
/// objects merged key by key, counts added, and for any other value the
/// first group's (the tenant's default group comes first).
pub(super) fn merge_json(a: Value, b: Value, key: &str) -> Value {
    match (a, b) {
        // One point for each step of time, the same steps in every group.
        (Value::Array(x), Value::Array(y)) if key == "dataPoints" && x.len() == y.len() => {
            Value::Array(
                x.into_iter()
                    .zip(y)
                    .map(|(p, q)| merge_json(p, q, ""))
                    .collect(),
            )
        }
        (Value::Array(mut x), Value::Array(y)) => {
            x.extend(y);
            Value::Array(x)
        }
        (Value::Object(mut x), Value::Object(y)) => {
            for (k, v) in y {
                // `requests` holds a count for each verb.
                let of = if key == "requests" {
                    "count"
                } else {
                    k.as_str()
                };
                let merged = match x.remove(&k) {
                    Some(old) => merge_json(old, v, of),
                    None => v,
                };
                x.insert(k, merged);
            }
            Value::Object(x)
        }
        // A list cut short in one group is cut short.
        (Value::Bool(x), Value::Bool(y)) if key == "truncated" || key == "hasMore" => {
            Value::Bool(x || y)
        }
        (Value::Bool(x), Value::Bool(y)) if key == "complete" => Value::Bool(x && y),
        (Value::Number(x), Value::Number(y)) if is_count_key(key) => {
            match (x.as_u64(), y.as_u64(), x.as_i64(), y.as_i64()) {
                (Some(p), Some(q), _, _) => json!(p.saturating_add(q)),
                (_, _, Some(p), Some(q)) => json!(p.saturating_add(q)),
                _ => json!(x.as_f64().unwrap_or(0.0) + y.as_f64().unwrap_or(0.0)),
            }
        }
        (Value::Number(x), Value::Number(y)) if is_max_key(key) => {
            if y.as_f64().unwrap_or(f64::MIN) > x.as_f64().unwrap_or(f64::MIN) {
                Value::Number(y)
            } else {
                Value::Number(x)
            }
        }
        (Value::Null, b) => b,
        (a, _) => a,
    }
}

/// A field of a fan-out answer that counts something, added across groups.
fn is_count_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    const COUNTS: [&str; 30] = [
        "count",
        "total",
        "depth",
        "pending",
        "messages",
        "bytes",
        "partitions",
        "queues",
        "groups",
        "consumers",
        "inflight",
        "leased",
        "dlq",
        "pushed",
        "popped",
        "acked",
        "processing",
        "completed",
        "failed",
        "rows",
        "keys",
        "timers",
        "deadletter",
        "unread",
        "namespaces",
        "walked",
        "sample",
        "errors",
        "msgs",
        "active",
    ];
    !is_max_key(key) && COUNTS.iter().any(|c| k.contains(c))
}

/// A field of a fan-out answer whose greatest value across groups is the
/// answer: a lag, an age, a latest stamp. Told by the whole words of its name:
/// until 2026-12-22 every count of messages was taken for an age.
fn is_max_key(key: &str) -> bool {
    let mut words = vec![String::new()];
    let mut before = ' ';
    for c in key.chars() {
        if !c.is_ascii_alphanumeric() || (c.is_ascii_uppercase() && !before.is_ascii_uppercase()) {
            words.push(String::new());
        }
        if c.is_ascii_alphanumeric() {
            words.last_mut().expect("one").push(c.to_ascii_lowercase());
        }
        before = c;
    }
    ["lag", "age", "oldest", "newest", "latest", "max", "last"]
        .iter()
        .any(|w| words.iter().any(|x| x == w))
}

fn json_of(out: &ApiOut) -> Value {
    serde_json::from_str(&out.body).unwrap_or(Value::Null)
}

/// An [`ApiOut`] for an answer joined from every group's.
pub(super) fn joined(status: u16, v: Value) -> ApiOut {
    ApiOut::json(status, v.to_string())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_one_node_sub_cluster_never_holds_a_decision_a_bigger_one_could() {
        let nodes = |g: usize| match g {
            0 => 3,
            1 => 1,
            2 => 3,
            _ => 0,
        };
        let code = |r: Option<RsmError>| match r {
            Some(RsmError::Rejected { code, .. }) => Some(code),
            Some(other) => panic!("{other:?}"),
            None => None,
        };
        // Off: no one-node sub-cluster in a step.
        assert_eq!(
            code(single_node_refusal(&[0, 1], 0, nodes, false)).as_deref(),
            Some(SINGLE_NODE_CROSS_STEP)
        );
        // On: decided in a three-node sub-cluster, fine.
        assert_eq!(code(single_node_refusal(&[0, 1], 0, nodes, true)), None);
        // On, but the lowest is the one-node one and a bigger one takes part.
        assert_eq!(
            code(single_node_refusal(&[1, 2], 1, nodes, true)).as_deref(),
            Some(SINGLE_NODE_DECIDER)
        );
        // Only three-node sub-clusters: nothing to judge.
        assert_eq!(code(single_node_refusal(&[0, 2], 0, nodes, false)), None);
        // Not known yet (0 nodes in the copy): not judged.
        assert_eq!(code(single_node_refusal(&[0, 7], 0, nodes, false)), None);
    }

    /// An ack goes to the group that leased it. A partition id keeps naming
    /// the group that made the partition after its namespace moved, so a
    /// lease decides first, tagged or not: the tenant's own group tags none.
    /// Until 2026-12-20 an untagged lease went by the partition id, and a
    /// namespace that came back to the tenant's group from the group that
    /// made its partitions had every ack sent to that group's kept copy,
    /// refused as not leased at every delivery (Jepsen mv-pipe-step: 3,451 of
    /// 11,100 inputs never processed).
    #[test]
    fn an_ack_goes_to_the_group_that_leased_it_tagged_or_not() {
        use crate::rsm::facade::{NotReady, Rsm};
        let groups: Vec<Arc<dyn Rsm>> = vec![Arc::new(NotReady::new()), Arc::new(NotReady::new())];
        let r = GroupRouter::with_namespaces(groups, 1, HashMap::new());
        let cat = Catalog::default();
        let made_in_1 = (1u64 << namespaces::PID_GROUP_SHIFT) + 7;
        assert_eq!(namespaces::group_of_pid(made_in_1), Some(1));
        let lease = "0193b1c2-7f3a-7c11-9a2b-3c4d5e6f7a8b";
        let ack = |lease: &str| {
            json!({"type": "ack", "transactionId": "t", "partitionId": made_in_1.to_string(),
                   "leaseId": lease, "consumerGroup": "w"})
        };
        let group = |v: &Value| r.element_group(&cat, "acme", v, &Places::default(), None);
        // Leased by the tenant's group (0), untagged: there, not by the id.
        assert_eq!(group(&ack(lease)), Some(0));
        // Leased by group 1, tagged.
        assert_eq!(group(&ack(&namespaces::tag_lease(1, lease))), Some(1));
        // No lease: the id's group.
        assert_eq!(group(&ack("")), Some(1));
        assert_eq!(group(&json!({"partitionId": made_in_1})), Some(1));
    }

    #[test]
    fn a_step_is_decided_in_one_of_its_groups_by_its_id_never_a_lone_node() {
        let ids: Vec<String> = (0..400)
            .map(|_| crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes()))
            .collect();
        let known = |_: usize| 3;
        let mut by = HashMap::new();
        for id in &ids {
            let d = super::step_decider(id, &[1, 0], known).unwrap();
            // The same for every order of the groups, and every time.
            assert_eq!(super::step_decider(id, &[0, 1, 1], known), Some(d));
            *by.entry(d).or_insert(0u32) += 1;
        }
        for g in [0, 1] {
            let n = by.get(&g).copied().unwrap_or(0);
            assert!((120..=280).contains(&n), "group {g} decides {n} of 400");
        }
        // A one-node sub-cluster never decides while a bigger one takes part.
        let nodes = |g: usize| if g == 0 { 1 } else { 3 };
        for id in &ids {
            assert_eq!(super::step_decider(id, &[0, 1], nodes), Some(1));
        }
        // Only one-node sub-clusters: one of them.
        assert!(super::step_decider(&ids[0], &[0, 2], |_| 1).is_some());
        assert_eq!(super::step_decider(&ids[0], &[], known), None);
    }

    #[test]
    fn a_router_never_learns_an_older_placement() {
        let cats = Catalogs::default();
        let w = |group: usize, version: Option<u64>| WrongGroup {
            group,
            namespace: Some("billing".into()),
            queue: None,
            placed: true,
            version,
        };
        assert_eq!(
            cats.learn("acme", &w(2, Some(3))).namespaces.get("billing"),
            Some(&2)
        );
        assert_eq!(
            cats.learn("acme", &w(1, Some(2))).namespaces.get("billing"),
            Some(&2),
            "an older view is not learned"
        );
        assert_eq!(
            cats.learn("acme", &w(5, Some(4))).namespaces.get("billing"),
            Some(&5)
        );
        assert_eq!(
            cats.learn("acme", &w(6, None)).namespaces.get("billing"),
            Some(&6),
            "a refusal without a version is learned as before"
        );
    }

    /// Every message of a push to queues that have moved is refused on its
    /// own. The router learns from all the refusals at once, in any order, and
    /// one that has nothing to teach leaves its catalog as it is. Until
    /// 2026-12-23 each of them made a copy of the tenant's whole catalog.
    #[test]
    fn many_refusals_are_learned_at_once_and_a_known_one_copies_nothing() {
        let w = |i: usize, group: usize, version: u64| WrongGroup {
            group,
            namespace: Some("billing".into()),
            queue: Some(format!("orders-{i}")),
            placed: true,
            version: Some(version),
        };
        let cats = Catalogs::default();
        let wrong: HashSet<WrongGroup> = (0..10_000).map(|i| w(i, 2, 3)).collect();
        let cat = cats.learn_all("acme", &wrong);
        assert_eq!(cat.namespaces.get("billing"), Some(&2));
        for i in 0..10_000 {
            assert_eq!(cat.home(&format!("orders-{i}")), "billing");
        }
        // One of them again, and one from before the move.
        for known in [w(7, 2, 3), w(7, 1, 2)] {
            let after = cats.learn("acme", &known);
            assert!(Arc::ptr_eq(&after, &cat), "copied for {known:?}");
        }
        let (old, new) = (w(7, 1, 2), w(8, 2, 3));
        for both in [[&old, &new], [&new, &old]] {
            let cat = Catalogs::default().learn_all("acme", both);
            assert_eq!(cat.namespaces.get("billing"), Some(&2), "{both:?}");
        }
    }

    #[test]
    fn a_step_counts_every_pair_of_its_namespaces_up_to_a_cap() {
        let c = super::StepCounters::default();
        let set = |ns: &[&str]| ns.iter().map(|s| s.to_string()).collect();
        c.add_pairs(&set(&["billing", "shop", ""]));
        let text = c.exposition();
        for pair in ["billing,shop", "default,billing", "default,shop"] {
            assert!(
                text.contains(&format!(
                    "queen_cross_step_pairs_total{{namespaces=\"{pair}\"}} 1"
                )),
                "{pair}: {text}"
            );
        }
        for i in 0..super::STEP_PAIRS_MAX {
            c.add_pairs(&set(&["x", &format!("n{i:03}")]));
        }
        let text = c.exposition();
        let named = text
            .lines()
            .filter(|l| l.starts_with("queen_cross_step_pairs_total{") && !l.contains("\"other\""))
            .count();
        assert_eq!(named, super::STEP_PAIRS_MAX, "named pairs are capped");
        assert!(
            text.contains("queen_cross_step_pairs_total{namespaces=\"other\"}"),
            "{text}"
        );
    }

    #[test]
    fn a_tenant_no_call_used_for_a_while_is_dropped_from_the_cache() {
        let cats = super::Catalogs::default();
        cats.put("busy", std::sync::Arc::new(super::Catalog::default()));
        cats.put("gone", std::sync::Arc::new(super::Catalog::default()));
        std::thread::sleep(std::time::Duration::from_millis(40));
        assert!(cats.get("busy").is_some());
        assert_eq!(cats.drop_idle(std::time::Duration::from_millis(20)), 1);
        assert!(cats.get("gone").is_none(), "an idle tenant goes");
        assert!(cats.get("busy").is_some(), "a used one stays");
    }

    use super::*;

    #[test]
    fn a_json_push_is_cut_into_items_and_put_back_together() {
        let raw = br#"{"items":[{"queue":"a.x","payload":1},{"queue":"b","payload":{"k":[1,2]}}]}"#;
        let units = json_units(raw).expect("units");
        assert_eq!(units.len(), 2);
        assert_eq!(
            (units[0].queue.as_ref(), units[1].queue.as_ref()),
            ("a.x", "b")
        );
        let body = Form::Json.body(&[&units[1]]);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"items":[{"queue":"b","payload":{"k":[1,2]}}]})
        );
        assert!(json_units(b"{\"items\":[{\"payload\":1}]}").is_none());
        assert!(json_units(b"not json").is_none());
    }

    #[test]
    fn a_binary_push_is_cut_into_its_groups() {
        // Two groups, transaction ids on.
        let mut body = Vec::new();
        body.extend_from_slice(&2u32.to_le_bytes());
        for (q, n) in [("a.x", 2u32), ("b", 1)] {
            body.extend_from_slice(&(q.len() as u16).to_le_bytes());
            body.extend_from_slice(q.as_bytes());
            body.extend_from_slice(&2u16.to_le_bytes());
            body.extend_from_slice(b"p0");
            body.extend_from_slice(&n.to_le_bytes());
            for i in 0..n {
                let t = format!("t{i}");
                body.extend_from_slice(&(t.len() as u16).to_le_bytes());
                body.extend_from_slice(t.as_bytes());
                body.extend_from_slice(&1u32.to_le_bytes());
                body.push(b'1');
            }
        }
        let units = binary_units(&body, PUSH_BINARY_TXN).expect("units");
        assert_eq!(units.len(), 2);
        assert_eq!((units[0].first, units[0].slots), (0, 2));
        assert_eq!((units[1].first, units[1].slots), (2, 1));
        // A part is a whole body of its own.
        let part = Form::Binary(PUSH_BINARY_TXN).body(&[&units[1]]);
        let again = binary_units(&part[5..], PUSH_BINARY_TXN).expect("part units");
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].queue, "b");
        // A body cut short, or with bytes after its groups, is not read.
        assert!(binary_units(&body[..body.len() - 1], PUSH_BINARY_TXN).is_none());
        let mut longer = body.clone();
        longer.push(0);
        assert!(binary_units(&longer, PUSH_BINARY_TXN).is_none());
    }

    /// A framed push and a binary transaction carry their groups in one layout
    /// (`txn_body`), cut here without inflating any. What a raft group refuses
    /// as malformed is not cut: the default group refuses it, whole.
    #[test]
    fn framed_groups_are_cut_alike_and_a_malformed_one_is_not() {
        let group = |queue: &str, partition: &[u8], count: u32| {
            let mut g = (queue.len() as u16).to_le_bytes().to_vec();
            g.extend_from_slice(queue.as_bytes());
            g.extend_from_slice(&(partition.len() as u16).to_le_bytes());
            g.extend_from_slice(partition);
            g.extend_from_slice(&count.to_le_bytes());
            g.extend_from_slice(&2u32.to_le_bytes());
            g.extend_from_slice(b"zz");
            g
        };
        let push = |groups: &[&[u8]]| {
            let n = (groups.len() as u32).to_le_bytes();
            [&n[..], &groups.concat()].concat()
        };
        let (a, b, bad) = (
            group("a.x", b"p0", 2),
            group("b", b"p1", 1),
            group("b", b"\xff", 1),
        );
        let at = |units: &[Unit<'_>]| -> Vec<(String, usize, usize)> {
            let place = |u: &Unit<'_>| (u.queue.to_string(), u.first, u.slots);
            units.iter().map(place).collect()
        };
        let want = [("a.x".to_string(), 0, 2), ("b".to_string(), 2, 1)];
        let pushed = push(&[&a, &b]);
        let units = binary_units(&pushed, PUSH_BINARY_FRAMES).expect("a framed push");
        assert_eq!(at(&units), want);
        assert_eq!((units[0].bytes, units[1].bytes), (&a[..], &b[..]));
        let whole = txn_body::write(2, b"{}", &[&a, &b]);
        let txn = parse_txn_body(&whole).expect("a binary transaction");
        assert_eq!((at(&txn.bin_groups), txn.short), (want.to_vec(), true));
        // A part is a whole body of its own.
        let part = Part {
            bin_flags: txn.bin_flags,
            bin_groups: vec![b.clone()],
            ..Default::default()
        }
        .body();
        let part = parse_txn_body(&part).expect("a part");
        assert_eq!(at(&part.bin_groups), [("b".to_string(), 0, 1)]);
        assert!(part.short);

        for (what, groups) in [
            ("a partition that is not UTF-8", &bad[..]),
            ("a cut", &b[1..]),
        ] {
            assert!(
                binary_units(&push(&[&a, groups]), PUSH_BINARY_FRAMES).is_none(),
                "push: {what}"
            );
            assert!(
                parse_txn_body(&txn_body::write(0, b"{}", &[&a, groups])).is_none(),
                "transaction: {what}"
            );
        }
        let longer = push(&[&a, &b, b"x"]);
        assert!(binary_units(&longer, PUSH_BINARY_FRAMES).is_none());
        let (n, longer) = longer.split_first_chunk::<4>().unwrap();
        assert_eq!(n, &3u32.to_le_bytes());
        let longer = [&2u32.to_le_bytes()[..], longer].concat();
        assert!(binary_units(&longer, PUSH_BINARY_FRAMES).is_none());
    }

    #[test]
    fn fan_out_answers_add_counts_and_keep_the_rest() {
        let a = json!({"queues":[{"name":"a"}],"total":2,"limit":100,"maxLagMs":5,"node":"n1"});
        let b = json!({"queues":[{"name":"b"}],"total":3,"limit":100,"maxLagMs":9,"node":"n1"});
        let m = merge_json(a, b, "");
        assert_eq!(m["queues"].as_array().map(Vec::len), Some(2));
        assert_eq!(m["total"], 5);
        assert_eq!(m["limit"], 100);
        assert_eq!(m["maxLagMs"], 9);
        assert_eq!(m["node"], "n1");
        // The console's overview: what lives outside the tenant's default
        // group counts too.
        let a = json!({"namespaces": 1, "messages": {"total": 9, "deadLetter": 0, "unread": 2},
                       "deadLetterQueue": {"currentMessages": 3, "oldestAgeSeconds": 5},
                       "messages2": {"requests": {"push": 4}, "batchEfficiency": {"push": 2}},
                       "stats_age": 7, "truncated": false, "complete": true});
        let b = json!({"namespaces": 2, "messages": {"total": 1, "deadLetter": 6, "unread": 1},
                       "deadLetterQueue": {"currentMessages": 2, "oldestAgeSeconds": 8},
                       "messages2": {"requests": {"push": 5}, "batchEfficiency": {"push": 3}},
                       "stats_age": 6, "truncated": true, "complete": false});
        assert_eq!(
            merge_json(a, b, ""),
            json!({"namespaces": 3, "messages": {"total": 10, "deadLetter": 6, "unread": 3},
                   "deadLetterQueue": {"currentMessages": 5, "oldestAgeSeconds": 8},
                   "messages2": {"requests": {"push": 9}, "batchEfficiency": {"push": 2}},
                   "stats_age": 7, "truncated": true, "complete": false})
        );
    }

    #[test]
    fn a_queue_in_a_path_keeps_its_plus_and_one_in_a_query_has_a_space() {
        let of = |method: &str, path: &str, query: Option<&str>| {
            queue_of_route(&ApiReq {
                method: method.into(),
                path: path.into(),
                query: query.map(str::to_string),
                body: Vec::new(),
            })
        };
        let some = |s: &str| Some(s.to_string());
        assert_eq!(
            of("GET", "/api/v1/resources/queues/a+b%2Fc", None),
            some("a+b/c")
        );
        assert_eq!(
            of("DELETE", "/api/v1/resources/queues/q/depth", None),
            some("q")
        );
        assert_eq!(of("GET", "/api/v1/status/queues/q", None), some("q"));
        assert_eq!(
            of(
                "POST",
                "/api/v1/consumer-groups/g/queues/q%20r/partitions/p/seek",
                None
            ),
            some("q r")
        );
        assert_eq!(
            of("GET", "/api/v1/messages", Some("limit=1&queue=a+b%2Bc")),
            some("a b+c")
        );
        assert_eq!(of("DELETE", "/api/v1/dlq", Some("queue=q")), some("q"));
        for (path, query) in [
            ("/api/v1/messages", None),
            ("/api/v1/messages", Some("queue=")),
            ("/api/v1/resources/queues", None),
            ("/api/v1/consumer-groups/g", Some("queue=q")),
            ("/api/v1/messages/7/t1", Some("queue=q")),
        ] {
            assert_eq!(of("GET", path, query), None, "{path} {query:?}");
        }
    }

    #[test]
    fn a_catalog_made_of_one_refusal_is_read_whole_soon() {
        let c = Catalogs::default();
        let wrong = WrongGroup {
            group: 2,
            namespace: Some("billing".into()),
            queue: Some("billing.orders".into()),
            placed: true,
            version: Some(3),
        };
        c.learn("acme", &wrong);
        let (cat, age) = c.get("acme").expect("cached");
        assert_eq!(cat.namespaces.get("billing"), Some(&2));
        assert!(age >= CATALOG_TTL, "due to be read: {age:?}");
        // One that was read keeps its age.
        c.put("acme", Arc::new(Catalog::default()));
        c.learn("acme", &wrong);
        let (cat, age) = c.get("acme").expect("cached");
        assert_eq!(cat.namespaces.get("billing"), Some(&2));
        assert!(age < CATALOG_TTL, "{age:?}");
    }

    #[test]
    fn a_trace_goes_where_its_partition_is() {
        let of = |body: Value| match target_of(&ApiReq {
            method: "POST".into(),
            path: "/api/v1/traces".into(),
            query: None,
            body: body.to_string().into_bytes(),
        }) {
            Target::Partition(id) => Some(id),
            _ => None,
        };
        let id = Some("1099511627777".to_string());
        assert_eq!(
            of(json!({"transactionId": "t", "partitionId": "1099511627777", "data": {}})),
            id
        );
        assert_eq!(
            of(json!({"transaction_id": "t", "partition_id": "1099511627777"})),
            id
        );
        assert_eq!(
            of(json!({"transactionId": "t", "data": {"partitionId": "7"}})),
            None
        );
    }

    #[test]
    fn a_groups_route_is_its_members_client_addresses_and_its_leader() {
        let body = json!({"engine": "raft", "membership": {
            "nodeId": 3, "source": "leader", "leader": 5, "term": 4,
            "voters": [4, 5, 6], "learners": [7],
            "members": [
                {"nodeId": 6, "voter": true, "raft": "10.0.0.6:7400", "http": "10.0.0.6:6632", "live": true},
                {"nodeId": 4, "voter": true, "raft": "10.0.0.4:7400", "http": "10.0.0.4:6632", "live": true},
                {"nodeId": 7, "voter": false, "raft": "10.0.0.7:7400", "http": "10.0.0.7:6632", "live": true},
                {"nodeId": 5, "voter": true, "raft": "10.0.0.5:7400", "http": "10.0.0.5:6632", "live": true},
            ]}})
        .to_string();
        let (leader, nodes) = route_of_membership(&body);
        assert_eq!(leader, Some(5));
        // In id order, the CLIENT address, never the raft one.
        assert_eq!(
            Value::Array(nodes),
            json!([
                {"id": 4, "address": "10.0.0.4:6632", "voter": true},
                {"id": 5, "address": "10.0.0.5:6632", "voter": true},
                {"id": 6, "address": "10.0.0.6:6632", "voter": true},
                {"id": 7, "address": "10.0.0.7:6632", "voter": false},
            ])
        );
        // No leader known, a leader that is no member, an answer that is not
        // a membership (a node without the raft replicator): no leader.
        let none =
            json!({"membership": {"leader": null, "members": [{"nodeId": 1, "http": "h:1"}]}});
        assert_eq!(route_of_membership(&none.to_string()).0, None);
        let stray = json!({"membership": {"leader": 9, "members": [{"nodeId": 1, "http": "h:1"}]}});
        assert_eq!(route_of_membership(&stray.to_string()).0, None);
        let other = json!({"ok": false, "code": "unsupported"}).to_string();
        assert_eq!(route_of_membership(&other), (None, Vec::new()));
    }

    #[test]
    fn the_routing_version_changes_with_any_part_of_the_map_and_only_then() {
        let map = |leader: u64, queue: &str| {
            json!({
                "namespaces": [{"namespace": "billing", "group": 1}],
                "queues": [{"queue": queue, "namespace": "billing"}],
                "groups": {"default": 0, "tenantGroups": 1, "namespaceGroups": [1]},
                "routes": [{"group": 0, "leader": 1, "nodes": []}, {"group": 1, "leader": leader, "nodes": []}],
            })
        };
        let v = routing_version(&map(4, "invoices"));
        assert_eq!(v.len(), 16, "{v}");
        assert_eq!(v, routing_version(&map(4, "invoices")), "the same map");
        assert_ne!(v, routing_version(&map(5, "invoices")), "another leader");
        assert_ne!(v, routing_version(&map(4, "refunds")), "another queue row");
        // Only `GET /api/v1/namespaces` itself is the routing call.
        let req = |m: &str, p: &str| ApiReq {
            method: m.into(),
            path: p.into(),
            query: None,
            body: Vec::new(),
        };
        assert!(is_routing_call(&req("GET", "/api/v1/namespaces")));
        assert!(is_routing_call(&req("GET", "/api/v1/namespaces/")));
        assert!(!is_routing_call(&req("GET", "/api/v1/namespaces/billing")));
        assert!(!is_routing_call(&req("PUT", "/api/v1/namespaces")));
    }

    #[test]
    fn a_catalog_reads_its_rows_and_homes_a_queue() {
        let mut cat = Catalog::default();
        cat.add_rows(&[
            json!({"key":"ns/billing","value":{"group":2}}),
            json!({"key":"q/orders","value":{"namespace":"billing"}}),
            json!({"key":"junk","value":1}),
        ]);
        assert_eq!(cat.namespaces.get("billing"), Some(&2));
        assert_eq!(cat.home("orders"), "billing");
        // A name says nothing: without a row, the default namespace.
        assert_eq!(cat.home("billing.invoices"), "");
        assert_eq!(cat.home("shop.x"), "");
    }

    type Vote = Result<TxnOut, RsmError>;

    fn answered(status: u16, body: Value) -> Vote {
        Ok(TxnOut {
            status,
            committed: false,
            body: body.to_string(),
        })
    }

    /// A NO of this release: the leader's code and words, and `answer`.
    fn voted(error: &str, answer: Value) -> Vote {
        let vote = json!({"vote": "no", "reason": "cross_vote_no", "error": error,
                          "answer": answer, "later": "a field of a later release"});
        answered(200, vote)
    }

    /// The part's condition at `index` of its results does not hold.
    fn lost(ns: &str, key: &str, index: u64) -> Vote {
        let answer = json!({"transactionId": "the part's", "success": false,
                            "reason": "kv_precondition", "error": "QKV", "results": [],
                            "ok": false, "failedIndex": index, "kvReason": "exists",
                            "version": 7, "value": {"by": "w1"}});
        let mut vote = voted("kv_precondition: it does not hold", answer);
        let out = vote.as_mut().expect("a vote");
        let mut body: Value = serde_json::from_str(&out.body).expect("json");
        body["kvKey"] = json!([ns, key]);
        out.body = body.to_string();
        vote
    }

    fn refused(reason: &str) -> Vote {
        let answer = json!({"transactionId": "the part's", "success": false,
                            "reason": reason, "error": "why", "results": []});
        voted(&format!("{reason}: why"), answer)
    }

    fn busy() -> Vote {
        let body = json!({"vote": "no", "reason": "cross_vote_busy",
                          "error": "key a/b is held by step s across namespaces"});
        answered(200, body)
    }

    /// The part's messages are the whole transaction's 1 and 3, its KV
    /// operations the ones at 4 and 6.
    fn a_part() -> Part {
        Part {
            places: vec![(1, None), (3, None), (4, Some(1)), (6, Some(0))],
            ..Part::default()
        }
    }

    /// What a client reads when the parts of a step voted `votes`.
    fn told(votes: Vec<Vote>) -> Result<(u16, Value), RsmError> {
        let nos = votes.into_iter().filter_map(|v| no_of("s-1", &a_part(), v));
        let out = told_first(nos.collect()).expect("a NO").answer?;
        assert!(!out.committed);
        Ok((out.status, serde_json::from_str(&out.body).expect("json")))
    }

    /// A step that did not commit is answered as the whole transaction: its
    /// id, and the index of the operation in the client's own transaction.
    #[test]
    fn a_parts_no_is_told_as_the_whole_transactions() {
        let yes = answered(200, json!({"vote": "yes"}));
        assert!(no_of("s-1", &a_part(), yes).is_none());

        for (in_part, whole) in [(2, 4), (3, 6)] {
            let (status, body) = told(vec![lost("n", "k", in_part)]).expect("told");
            assert_eq!(status, 200);
            assert_eq!(
                body,
                json!({"transactionId": "s-1", "success": false,
                       "reason": "kv_precondition", "error": "QKV", "results": [],
                       "ok": false, "failedIndex": whole, "kvReason": "exists",
                       "version": 7, "value": {"by": "w1"}})
            );
        }
        // Past the end, and the place of a message: no index is told, and
        // nothing that goes with it.
        for wrong in [4, 0] {
            let (_, body) = told(vec![lost("n", "k", wrong)]).expect("told");
            assert_eq!(
                body,
                json!({"transactionId": "s-1", "success": false,
                       "reason": "kv_precondition", "error": "QKV", "results": [],
                       "ok": false})
            );
        }
        // The member, or its leader, is of an older release: the vote's own
        // code and words, as that release's router answers.
        let error = "duplicate: QDUP a pushed message is there";
        let old = json!({"vote": "no", "reason": "cross_vote_no", "error": error});
        // The same for an `answer` that is not one.
        for vote in [answered(200, old), voted(error, json!("later"))] {
            let (status, body) = told(vec![vote]).expect("told");
            assert_eq!(status, 200);
            assert_eq!(
                body,
                json!({"transactionId": "s-1", "success": false,
                       "reason": "cross_vote_no", "error": error, "results": []})
            );
        }
    }

    /// What a part's member refuses by itself keeps its status, as in one
    /// sub-cluster, and so does an error the caller has to change something
    /// for. One that passes is a rollback that says so.
    #[test]
    fn a_part_its_member_refused_keeps_its_status() {
        let bad = json!({"transactionId": "the part's", "success": false,
                         "reason": "kv_expiry_not_specified", "error": "op at index 0",
                         "results": []});
        let (status, body) = told(vec![answered(400, bad)]).expect("told");
        assert_eq!((status, &body["transactionId"]), (400, &json!("s-1")));
        assert_eq!(body["reason"], "kv_expiry_not_specified");

        let long = RsmError::NameTooLong {
            field: "queue",
            len: 600,
            limit: 511,
        };
        let e = told(vec![Err(long)]).expect_err("the error itself");
        assert!(matches!(e, RsmError::NameTooLong { len: 600, .. }), "{e:?}");

        let (status, body) = told(vec![Err(RsmError::Timeout)]).expect("told");
        assert_eq!((status, &body["reason"]), (200, &json!("timeout")));
        assert_eq!(body["error"], json!(RsmError::Timeout.to_string()));

        // The part's namespace moved: the router makes the step again where it
        // went, and another part's reason is told before this one.
        let w = WrongGroup {
            group: 2,
            namespace: None,
            queue: None,
            placed: true,
            version: None,
        };
        let moved = RsmError::Rejected {
            code: namespaces::WRONG_GROUP.into(),
            message: w.message(),
        };
        let no = no_of("s-1", &a_part(), Err(moved)).expect("a NO");
        assert!(matches!(no.stray, Some(Stray::Wrong(_))));
        assert_eq!(no.order.0, NOT_NOW);

        // An ack of a partition that is in another sub-cluster, as far as the
        // member can tell: the router looks for it before it answers.
        let unknown = json!({"transactionId": "the part's", "success": false,
                             "reason": "rejected_ack", "error": "QTXN no partition",
                             "code": namespaces::UNKNOWN_PARTITION, "results": []});
        let no = no_of("s-1", &a_part(), answered(200, unknown.clone())).expect("a NO");
        assert!(matches!(no.stray, Some(Stray::Unknown)));
        let (_, body) = told(vec![answered(200, unknown)]).expect("told");
        assert_eq!(body["code"], namespaces::UNKNOWN_PARTITION);
    }

    /// Of several NOs the one told is the one that one sub-cluster comes to
    /// first, whichever part is the first of the step.
    #[test]
    fn of_several_nos_one_is_told_as_one_sub_cluster_would() {
        let itself = |status: u16, reason: &str| {
            let body = json!({"success": false, "reason": reason, "error": "", "results": []});
            answered(status, body)
        };
        let late_ack = || {
            let vote = json!({"vote": "no", "reason": "rejected_ack", "error": "QTXN"});
            answered(200, vote)
        };
        // In the order one sub-cluster checks them.
        type No<'a> = (&'a str, Box<dyn Fn() -> Vote + 'a>);
        let mut nos: Vec<No<'_>> = vec![
            ("bad_request", Box::new(|| itself(400, "bad_request"))),
            ("rejected_ack", Box::new(late_ack)),
        ];
        for reason in [
            "queue_not_found",
            "kv_reserved_namespace",
            "queue_not_configured",
            "kv_precondition",
            "timers_bad_request",
            "cross_step_too_large",
        ] {
            nos.push((reason, Box::new(move || refused(reason))));
        }
        let old = json!({"vote": "no", "reason": "cross_vote_no", "error": "duplicate: QDUP"});
        nos.push((
            "cross_vote_no",
            Box::new(move || answered(200, old.clone())),
        ));
        let stay = nos.len();
        // These may pass, and say nothing of a step that cannot commit.
        nos.push(("cross_vote_busy", Box::new(busy)));
        nos.push(("timeout", Box::new(|| Err(RsmError::Timeout))));
        nos.push(("kv_not_yet", Box::new(|| itself(503, "kv_not_yet"))));
        for (i, (first, no)) in nos[..stay].iter().enumerate() {
            for (_, later) in &nos[i + 1..] {
                for votes in [vec![no(), later()], vec![later(), no()]] {
                    let (_, body) = told(votes).expect("told");
                    assert_eq!(body["reason"], *first);
                }
            }
        }
        // The reasons that share a place with one of those.
        for (first, second) in [
            ("queue_not_configured", "kv_key_too_large"),
            ("kv_key_too_large", "timers_bad_request"),
            ("timers_bad_request", "cross_step_unsupported"),
            ("cross_step_unsupported", "cross_vote_no"),
        ] {
            let (a, b) = (|| refused(first), || refused(second));
            for votes in [vec![a(), b()], vec![b(), a()]] {
                assert_eq!(told(votes).expect("told").1["reason"], first);
            }
        }
        let (_, body) = told(vec![busy(), busy()]).expect("told");
        assert_eq!(body["reason"], "cross_vote_busy");
        // An ack that reaches no lease can be the member's own finding: it
        // comes after what is wrong with the form of any part.
        let (form, ack) = (
            || itself(400, "bad_request"),
            || itself(200, "rejected_ack"),
        );
        for votes in [vec![form(), ack()], vec![ack(), form()]] {
            assert_eq!(told(votes).expect("told").1["reason"], "bad_request");
        }

        // Two conditions: by their namespaces, then by their keys.
        let index = |votes| told(votes).expect("told").1["failedIndex"].take();
        for (a, b) in [(("m", "z"), ("n", "a")), (("n", "a"), ("n", "b"))] {
            let (first, second) = (|| lost(a.0, a.1, 2), || lost(b.0, b.1, 3));
            assert_eq!(index(vec![first(), second()]), 4);
            assert_eq!(index(vec![second(), first()]), 4);
        }
        // Of two that say the same, the first part's.
        assert_eq!(index(vec![lost("n", "k", 2), lost("n", "k", 3)]), 4);
        assert_eq!(index(vec![lost("n", "k", 3), lost("n", "k", 2)]), 6);
    }
}

// ---------------------------------------------------------------------------
// Steps across namespaces (phase 3, `rsm/planner/cross.rs`)
// ---------------------------------------------------------------------------

/// How long past its client's deadline a prepared step waits for its
/// router before the resolver aborts it.
const STEP_GRACE: Duration = Duration::from_secs(5);

/// Steps across namespaces this node ran, by how they ended, and the ones
/// its resolver finished for a router that went away: the plan's
/// cross-step metrics (a rate of `aborted` that grows is contention on held
/// keys; `resolved` that grows is routers dying mid-step).
#[derive(Default)]
pub(super) struct StepCounters {
    committed: std::sync::atomic::AtomicU64,
    aborted: std::sync::atomic::AtomicU64,
    resolved: std::sync::atomic::AtomicU64,
    /// Steps by the pair of namespaces they joined ("a,b", sorted; the
    /// default namespace reads `default`): at most [`STEP_PAIRS_MAX`] pairs,
    /// the rest counted as `other`. Shows the paths that cross namespaces
    /// most, whose namespaces could be merged.
    pairs: std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
    /// Transactions by tenant and pair of namespaces they touched, whether
    /// their namespaces live together or not: what a move would make cross
    /// (the node report's pairs, part 1). At most [`TOUCHED_MAX`] pairs.
    touched: std::sync::Mutex<std::collections::HashMap<(String, String, String), u64>>,
    /// From the resolver's last pass over the groups this node leads: the
    /// prepared steps waiting longer than [`step_wait_s`], and the age of the
    /// oldest (s).
    waiting: std::sync::atomic::AtomicU64,
    oldest_s: std::sync::atomic::AtomicU64,
}

/// The most namespace pairs [`StepCounters`] names, per node.
const STEP_PAIRS_MAX: usize = 100;

/// The most (tenant, pair) entries the report's counter keeps, per node.
const TOUCHED_MAX: usize = 10_000;

/// `QUEEN_CROSS_STEP_WAIT_S` (default 5): a prepared step older than this is
/// counted as waiting (`queen_cross_steps_waiting`).
fn step_wait_s() -> u64 {
    static WAIT: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *WAIT.get_or_init(|| crate::config::env_u64("QUEEN_CROSS_STEP_WAIT_S").unwrap_or(5))
}

impl StepCounters {
    fn add(&self, c: &std::sync::atomic::AtomicU64, n: u64) {
        c.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }

    /// Count a step that joined `namespaces` (each once): every pair of them.
    fn add_pairs(&self, namespaces: &std::collections::BTreeSet<String>) {
        let names: Vec<&str> = namespaces
            .iter()
            .map(|n| if n.is_empty() { "default" } else { n.as_str() })
            .collect();
        let mut pairs = self.pairs.lock().unwrap_or_else(|p| p.into_inner());
        for i in 0..names.len() {
            for j in i + 1..names.len() {
                let key = format!("{},{}", names[i], names[j]);
                let named = pairs.contains_key(&key)
                    || pairs.keys().filter(|k| *k != "other").count() < STEP_PAIRS_MAX;
                *pairs
                    .entry(if named { key } else { "other".to_string() })
                    .or_default() += 1;
            }
        }
    }

    /// Count a transaction of `tenant` that touched `namespaces` (each
    /// once): every pair of them, for the node report.
    pub(super) fn add_touched(
        &self,
        tenant: &str,
        namespaces: &std::collections::BTreeSet<String>,
    ) {
        if namespaces.len() < 2 {
            return;
        }
        let names: Vec<&String> = namespaces.iter().collect();
        let mut t = self.touched.lock().unwrap_or_else(|p| p.into_inner());
        for i in 0..names.len() {
            for j in i + 1..names.len() {
                let k = (tenant.to_string(), names[i].clone(), names[j].clone());
                if t.contains_key(&k) || t.len() < TOUCHED_MAX {
                    *t.entry(k).or_default() += 1;
                }
            }
        }
    }

    /// The pairs counted so far (totals since boot).
    pub(super) fn touched(&self) -> Vec<((String, String, String), u64)> {
        let t = self.touched.lock().unwrap_or_else(|p| p.into_inner());
        t.iter().map(|(k, n)| (k.clone(), *n)).collect()
    }

    /// The resolver's pass over the prepared steps: how many waited longer
    /// than [`step_wait_s`], and the oldest one's age.
    fn set_waiting(&self, waiting: u64, oldest_s: u64) {
        self.waiting
            .store(waiting, std::sync::atomic::Ordering::Relaxed);
        self.oldest_s
            .store(oldest_s, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn exposition(&self) -> String {
        let get = |c: &std::sync::atomic::AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
        format!(
            "# HELP queen_cross_steps_total Transactions across raft groups, by how they ended.\n\
             # TYPE queen_cross_steps_total counter\n\
             queen_cross_steps_total{{outcome=\"committed\"}} {}\n\
             queen_cross_steps_total{{outcome=\"aborted\"}} {}\n\
             # HELP queen_cross_steps_resolved_total Prepared steps finished by the resolver.\n\
             # TYPE queen_cross_steps_resolved_total counter\n\
             queen_cross_steps_resolved_total {}\n\
             # HELP queen_cross_step_pairs_total Steps across namespaces, by the pair of namespaces they joined (at most 100 pairs a node; the rest as other).\n\
             # TYPE queen_cross_step_pairs_total counter\n\
             {}\
             # HELP queen_cross_steps_waiting Prepared steps on the groups this node leads, not finished after QUEEN_CROSS_STEP_WAIT_S.\n\
             # TYPE queen_cross_steps_waiting gauge\n\
             queen_cross_steps_waiting {}\n\
             # HELP queen_cross_step_oldest_seconds How long the oldest prepared step on the groups this node leads has waited.\n\
             # TYPE queen_cross_step_oldest_seconds gauge\n\
             queen_cross_step_oldest_seconds {}\n",
            get(&self.committed),
            get(&self.aborted),
            get(&self.resolved),
            self.pairs
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .map(|(k, n)| format!("queen_cross_step_pairs_total{{namespaces=\"{k}\"}} {n}\n"))
                .collect::<String>(),
            get(&self.waiting),
            get(&self.oldest_s),
        )
    }
}

/// A parsed transaction body: plain JSON (`bin_flags == None`) or a binary
/// `QTB1` envelope (`head` JSON + zero-copy framed push `bin_groups`).
struct ParsedTxn<'a> {
    head: Value,
    /// Its answer counts the pushes and the acks ([`TxnBody::short`]).
    short: bool,
    bin_flags: Option<u8>,
    bin_groups: Vec<Unit<'a>>,
}

/// Parse a JSON or `QTB1` transaction body ([`TxnBody`]) without decompressing
/// any binary push frames. Returns `None` for malformed bodies so the default
/// group answers with the exact `400 bad_request`.
fn parse_txn_body(raw: &[u8]) -> Option<ParsedTxn<'_>> {
    let body = TxnBody::open(raw).ok()?;
    Some(ParsedTxn {
        head: serde_json::from_slice(body.head).ok()?,
        short: body.short(),
        bin_flags: body.binary.map(|b| b.flags),
        bin_groups: match body.binary {
            Some(b) => framed_units(b.groups().ok()?),
            None => Vec::new(),
        },
    })
}

/// The namespaces a step's body names: its queues' (a queue's row, else the
/// default namespace) and its KV namespaces'.
fn step_namespaces(cat: &Catalog, txn: &ParsedTxn<'_>) -> std::collections::BTreeSet<String> {
    let body = &txn.head;
    let mut out = std::collections::BTreeSet::new();
    let list = |k: &str| {
        body.get(k)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let mut queue = |q: Option<&str>| {
        if let Some(q) = q {
            out.insert(cat.home(q).to_string());
        }
    };
    for op in list("operations") {
        queue(op.get("queue").and_then(Value::as_str));
        for it in op
            .get("items")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            queue(it.get("queue").and_then(Value::as_str));
        }
    }
    for u in &txn.bin_groups {
        queue(Some(u.queue.as_ref()));
    }
    for op in list("timers").into_iter().chain(list("positions")) {
        queue(op.get("queue").and_then(Value::as_str));
    }
    for op in list("kv") {
        if let Some(ns) = op.get("ns").and_then(Value::as_str) {
            out.insert(cat.kv_namespace(ns, op_first_key(&op)).to_string());
        }
    }
    // (An ack names its partition, not its queue: it is not counted.)
    out
}

/// One group's part of a step: its body's arrays, optional binary `QTB1` push
/// groups, and the place in the whole transaction's answer of each result.
#[derive(Default)]
struct Part {
    operations: Vec<Value>,
    /// Binary `QTB1` flags (`Some(flags)` when the original transaction was `QTB1`).
    bin_flags: Option<u8>,
    /// Raw framed push groups (`queue | partition | count | zlen | zstd_blob`) for this group.
    bin_groups: Vec<Vec<u8>>,
    kv: Vec<Value>,
    timers: Vec<Value>,
    positions: Vec<Value>,
    /// The step's lease hints, for a part with acks ([`GroupRouter::step_parts`]).
    required_leases: Vec<Value>,
    /// The whole answer's `(flat_index, rider_op_index)` of the part's result `k`
    /// (`short == false`). `rider_op_index` is `Some(i)` for kv/timer/position riders.
    places: Vec<(usize, Option<usize>)>,
    /// The whole answer's `(flat_index, op_index)` of each rider result in the
    /// part's `short == true` answer (where push and ack slots are omitted).
    rider_places: Vec<(usize, usize)>,
}

impl Part {
    fn body(&self) -> Vec<u8> {
        let mut b = Map::new();
        if !self.operations.is_empty() {
            b.insert("operations".into(), Value::Array(self.operations.clone()));
        }
        if !self.kv.is_empty() {
            b.insert("kv".into(), Value::Array(self.kv.clone()));
        }
        if !self.timers.is_empty() {
            b.insert("timers".into(), Value::Array(self.timers.clone()));
        }
        if !self.positions.is_empty() {
            b.insert("positions".into(), Value::Array(self.positions.clone()));
        }
        if !self.required_leases.is_empty() {
            b.insert(
                "requiredLeases".into(),
                Value::Array(self.required_leases.clone()),
            );
        }
        let head = Value::Object(b).to_string().into_bytes();
        let Some(flags) = self.bin_flags else {
            return head;
        };
        let groups: Vec<&[u8]> = self.bin_groups.iter().map(Vec::as_slice).collect();
        txn_body::write(flags, &head, &groups)
    }
}

fn unsupported_step(what: &str) -> RsmError {
    RsmError::Rejected {
        code: crate::rsm::planner::cross::UNSUPPORTED.into(),
        message: format!("a step across raft groups cannot carry {what} yet"),
    }
}

/// The body of a transaction's answer when it rolled back. `unknown`: for an
/// ack whose partition no sub-cluster has.
fn rollback_body(step: &str, reason: &str, error: &str, unknown: bool) -> Value {
    let mut body = json!({
        "transactionId": step,
        "success": false,
        "reason": reason,
        "error": error,
        "results": [],
    });
    if unknown {
        body["code"] = json!(namespaces::UNKNOWN_PARTITION);
    }
    body
}

/// A transaction's answer when it rolled back.
fn rolled_back(step: &str, reason: &str, error: &str) -> TxnOut {
    TxnOut {
        status: 200,
        committed: false,
        body: rollback_body(step, reason, error, false).to_string(),
    }
}

/// Why a part of a step did not prepare, as the whole transaction is answered
/// for it.
struct PartNo {
    /// Which of several NOs one sub-cluster comes to first: where it checks
    /// what this one says ([`checked_at`]), then a KV condition's namespace
    /// and key (`planner/kv.rs`, `apply_order`). Of equals, the first part's.
    order: (u8, String, String),
    /// The part reached a sub-cluster that does not have what it names.
    stray: Option<Stray>,
    answer: Result<TxnOut, RsmError>,
}

/// Refused for its form, before its leader was asked.
const BY_ITS_FORM: u8 = 0;

/// May pass when it is sent again: told only when no part gives a reason that
/// stays.
const NOT_NOW: u8 = 9;

/// Where one sub-cluster checks what `reason` says, in its order: the acks,
/// what the rest names, the pushes, the KV conditions, the timers. Then what
/// only a step is refused for, and last the vote of an older member or leader,
/// which has no reason a client can use.
fn checked_at(reason: &str) -> u8 {
    use crate::rsm::planner::catalog::RESERVED_NAMESPACE;
    use crate::rsm::planner::cross::{TOO_LARGE, UNSUPPORTED, VOTE_BUSY, VOTE_NO};
    match reason {
        "rejected_ack" => 1,
        "queue_not_found" => 2,
        RESERVED_NAMESPACE => 3,
        "kv_precondition" | "kv_key_too_large" => 5,
        "timers_bad_request" => 6,
        UNSUPPORTED | TOO_LARGE => 7,
        VOTE_NO => 8,
        VOTE_BUSY => NOT_NOW,
        // A push's.
        _ => 4,
    }
}

/// Why `part` of step `step` did not prepare, by its `vote`. `None`: it did.
/// A member of an older release, or one whose leader is, sends no `answer`:
/// the step is answered with the vote's own code and words, and no index.
fn no_of(step: &str, part: &Part, vote: Result<TxnOut, RsmError>) -> Option<PartNo> {
    use crate::rsm::planner::cross::VOTE_NO;
    let at = |n: u8| (n, String::new(), String::new());
    let out = match vote {
        Ok(out) => out,
        Err(e) => {
            let stray = wrong_of_rsm(&e).map(Stray::Wrong);
            return Some(if stray.is_some() || e.retried_by_clients() {
                PartNo {
                    order: at(NOT_NOW),
                    stray,
                    answer: Ok(rolled_back(step, e.code(), &e.to_string())),
                }
            } else {
                PartNo {
                    order: at(BY_ITS_FORM),
                    stray,
                    answer: Err(e),
                }
            });
        }
    };
    let mut said: Value = serde_json::from_str(&out.body).unwrap_or(Value::Null);
    let text = |k: &str| said.get(k).and_then(Value::as_str).map(str::to_string);
    let vote = text("vote");
    if vote.as_deref() == Some("yes") {
        return None;
    }
    let reason = text("reason");
    // Refused by the member itself, before it asked its leader: the whole
    // answer, as one sub-cluster gives it.
    let unasked = vote.is_none() && reason.is_some();
    let reason = reason.unwrap_or_else(|| VOTE_NO.to_string());
    let error = text("error").unwrap_or_default();
    // Read off the vote's own words, never the answer's.
    let stray = Stray::of(text("code").as_deref(), &error);
    let named = |i: usize| said["kvKey"][i].as_str().unwrap_or("").to_string();
    let (kv_ns, kv_key) = (named(0), named(1));
    let answer = said.get_mut("answer").map(Value::take);
    let (status, mut body) = match answer.filter(Value::is_object) {
        Some(answer) => (200, answer),
        None if unasked => (out.status, said),
        None => {
            let unknown = matches!(stray, Some(Stray::Unknown));
            (200, rollback_body(step, &reason, &error, unknown))
        }
    };
    body["transactionId"] = json!(step);
    if let Some(k) = body.get("failedIndex").and_then(Value::as_u64) {
        if let Some((flat, Some(_))) = part.places.get(k as usize) {
            body["failedIndex"] = json!(flat);
        } else if let Some(body) = body.as_object_mut() {
            // Not the place of a rider: no index, rather than a wrong one.
            for k in ["failedIndex", "kvReason", "version", "value"] {
                body.remove(k);
            }
        }
    }
    let told = body.get("reason").and_then(Value::as_str);
    let n = match told.unwrap_or(VOTE_NO) {
        _ if unasked && status == 503 => NOT_NOW,
        told if !unasked || told == "rejected_ack" => checked_at(told),
        _ => BY_ITS_FORM,
    };
    Some(PartNo {
        order: (n, kv_ns, kv_key),
        stray,
        answer: Ok(TxnOut {
            status,
            committed: false,
            body: body.to_string(),
        }),
    })
}

/// Of the NOs of a step's parts, the one its caller is told.
fn told_first(nos: Vec<PartNo>) -> Option<PartNo> {
    // Of equals, `min_by` gives the first.
    nos.into_iter().min_by(|a, b| a.order.cmp(&b.order))
}

/// What came of a transaction that names objects of several groups.
enum StepEnd {
    Answer(TxnOut),
    /// Its objects are all in this group by now: it is no step, and goes there
    /// whole. Until 2026-12-23 it was a step of one part, which a sub-cluster
    /// of one node refuses ([`single_node_refusal`]).
    OneGroup(usize),
}

fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

impl GroupRouter {
    /// `txn`, a transaction (JSON or `QTB1`) over several groups, cut into one
    /// part per group: pushes by their queue's group, acks by their partition's,
    /// KV ops by their namespace's, timers and positions by their queue's.
    /// Flat ordinals follow `real/txn.rs`: head operations, then binary push groups'
    /// messages, then KV ops, then timers, then positions.
    fn step_parts(
        &self,
        cat: &Catalog,
        tenant: &str,
        txn: &ParsedTxn<'_>,
        places: &Places,
    ) -> Result<Vec<(usize, Part)>, RsmError> {
        let body = &txn.head;
        let lent = lent_lease(body);
        let mut parts: Vec<(usize, Part)> = Vec::new();
        fn part_of(parts: &mut Vec<(usize, Part)>, g: usize) -> usize {
            match parts.iter().position(|(h, _)| *h == g) {
                Some(i) => i,
                None => {
                    parts.push((g, Part::default()));
                    parts.len() - 1
                }
            }
        }
        let mut flat = 0usize;
        let list = |k: &str| {
            body.get(k)
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        let mut placed: Vec<(usize, &'static str, Value, usize, Option<usize>)> = Vec::new();
        let mut bin_placed: Vec<(usize, &[u8], usize, usize)> = Vec::new();
        // The leases a lease-less ack may be the worker of: the body's
        // `requiredLeases` and every ack's own lease. Every part with an ack
        // gets them all, so each group finds the one hint a single-group
        // transaction would (the facade: one distinct lease, or none).
        let mut hints: Vec<Value> = Vec::new();
        let mut hint = |l: &str| {
            if !l.is_empty() && !hints.iter().any(|h| h.as_str() == Some(l)) {
                hints.push(Value::String(l.to_string()));
            }
        };
        for l in list("requiredLeases") {
            hint(l.as_str().unwrap_or(""));
        }
        for op in list("operations") {
            if op.get("type").and_then(Value::as_str) == Some("ack") {
                hint(op.get("leaseId").and_then(Value::as_str).unwrap_or(""));
            }
        }
        for op in list("operations") {
            match op.get("type").and_then(Value::as_str) {
                Some("push") => match op.get("items").and_then(Value::as_array) {
                    Some(items) => {
                        // Each item to its queue's group, in a push of its own
                        // there (a part keeps the order of its items).
                        for item in items {
                            let q = item.get("queue").and_then(Value::as_str).unwrap_or("");
                            let g = self.group_of_queue(cat, tenant, q);
                            let mut one = op.clone();
                            one["items"] = Value::Array(vec![item.clone()]);
                            placed.push((g, "operations", one, flat, None));
                            flat += 1;
                        }
                    }
                    None => {
                        let q = op.get("queue").and_then(Value::as_str).unwrap_or("");
                        let g = self.group_of_queue(cat, tenant, q);
                        placed.push((g, "operations", op.clone(), flat, None));
                        flat += 1;
                    }
                },
                // An ack to the group that leased it, where its engine
                // serves it (`element_group`).
                Some("ack") => {
                    let g = self
                        .element_group(cat, tenant, &op, places, lent)
                        .unwrap_or_else(|| self.default_group(tenant));
                    placed.push((g, "operations", op.clone(), flat, None));
                    flat += 1;
                }
                Some(other) => return Err(unsupported_step(&format!("{other} operations"))),
                None => return Err(unsupported_step("an operation without a type")),
            }
        }
        // Binary `QTB1` framed push groups follow the head's operations in the
        // flat result space (`real/txn.rs`).
        for u in &txn.bin_groups {
            let g = self.group_of_queue(cat, tenant, &u.queue);
            bin_placed.push((g, u.bytes, flat, u.slots));
            flat += u.slots;
        }
        for (op_idx, op) in list("kv").into_iter().enumerate() {
            // A read is answered at its part's finish, its keys held since
            // the prepare (`planner/cross.rs`); a read by prefix names no
            // keys to hold, and its group refuses it.
            let ns = op.get("ns").and_then(Value::as_str).unwrap_or("");
            placed.push((
                self.group_of_kv_ns(cat, tenant, ns, op_first_key(&op)),
                "kv",
                op,
                flat,
                Some(op_idx),
            ));
            flat += 1;
        }
        for (op_idx, op) in list("timers").into_iter().enumerate() {
            let q = op.get("queue").and_then(Value::as_str).unwrap_or("");
            placed.push((
                self.group_of_queue(cat, tenant, q),
                "timers",
                op,
                flat,
                Some(op_idx),
            ));
            flat += 1;
        }
        // A position to its queue's group. One that forgets a group's place
        // (no offset) is not a step's: its finish deletes a cursor, which a
        // new leader could not build the part from (`consume/steps.rs`).
        for (op_idx, op) in list("positions").into_iter().enumerate() {
            if op.get("offset").is_none_or(Value::is_null) {
                return Err(unsupported_step("a position that forgets a group's place"));
            }
            let g = self
                .element_group(cat, tenant, &op, places, None)
                .unwrap_or_else(|| self.default_group(tenant));
            placed.push((g, "positions", op, flat, Some(op_idx)));
            flat += 1;
        }
        // The answer of a part is its head operations, then its binary push
        // messages, then its KV ops, then its timers, then its positions.
        for (g, k, v, at, op_idx) in &placed {
            if *k != "operations" {
                continue;
            }
            let i = part_of(&mut parts, *g);
            let p = &mut parts[i].1;
            p.operations.push(v.clone());
            p.places.push((*at, *op_idx));
        }
        for (g, bytes, first, slots) in &bin_placed {
            let i = part_of(&mut parts, *g);
            let p = &mut parts[i].1;
            p.bin_groups.push((*bytes).to_vec());
            for k in 0..*slots {
                p.places.push((*first + k, None));
            }
        }
        for kind in ["kv", "timers", "positions"] {
            for (g, k, v, at, op_idx) in &placed {
                if *k != kind {
                    continue;
                }
                let i = part_of(&mut parts, *g);
                let p = &mut parts[i].1;
                match kind {
                    "kv" => p.kv.push(v.clone()),
                    "timers" => p.timers.push(v.clone()),
                    _ => p.positions.push(v.clone()),
                }
                p.places.push((*at, *op_idx));
                p.rider_places.push((*at, op_idx.expect("rider op_idx")));
            }
        }
        for (_, p) in parts.iter_mut() {
            p.bin_flags = txn.bin_flags;
            let acks = p
                .operations
                .iter()
                .any(|op| op.get("type").and_then(Value::as_str) == Some("ack"));
            if acks {
                p.required_leases = hints.clone();
            }
        }
        Ok(parts)
    }

    /// A transaction over several groups, as one step: prepared in every
    /// group, decided once in its decision group (the lowest of its groups), finished in every
    /// group that prepared (`rsm/planner/cross.rs`).
    async fn cross_step(
        &self,
        ctx: ReqCtx,
        txn: &ParsedTxn<'_>,
        places: &mut Places,
    ) -> Result<StepEnd, RsmError> {
        let tenant = ctx.tenant.clone();
        let mut cat = self.catalog(&ctx).await;
        // Whether `cat` was read for this step. What a step cannot be is
        // refused only then: by an old copy, objects of one group are of
        // several.
        let mut read = false;
        for _ in 0..REROUTES {
            let parts = match self.step_parts(&cat, &tenant, txn, places) {
                Err(_) if !read => {
                    (cat, read) = (self.catalog_now(&ctx).await?, true);
                    continue;
                }
                parts => parts?,
            };
            if let [(g, _)] = parts.as_slice() {
                return Ok(StepEnd::OneGroup(*g));
            }
            let step = crate::frames::uuid_bytes_to_string(&crate::util::uuidv7_bytes());
            let groups: Vec<usize> = parts.iter().map(|(g, _)| *g).collect();
            let copy = self.cluster_view().map(|view| view.copy());
            let nodes_of = |g: usize| copy.as_ref().map_or(0, |c| c.nodes_of(g));
            let decider = step_decider(&step, &groups, nodes_of)
                .filter(|g| *g < self.group_count())
                .unwrap_or_else(|| self.default_group(&tenant));
            // A sub-cluster of one node keeps one copy of its data: it takes
            // no part in a step across namespaces unless the cluster says so
            // (QUEEN_SINGLE_NODE_CROSS_STEPS=1).
            if copy.is_some() {
                if let Some(refused) = single_node_refusal(
                    &groups,
                    decider,
                    nodes_of,
                    crate::rsm::facade::real::single_node_cross_steps(),
                ) {
                    if read {
                        return Err(refused);
                    }
                    (cat, read) = (self.catalog_now(&ctx).await?, true);
                    continue;
                }
            }
            let step_groups: Vec<u32> = groups.iter().map(|g| *g as u32).collect();
            let deadline_us =
                wall_us() + (ctx.deadline.remaining() + STEP_GRACE).as_micros() as i64;
            // 1. Prepare, everywhere at once.
            let prepares = parts.iter().map(|(g, p)| {
                let sub = ReqCtx {
                    request_id: crate::util::uuidv7_bytes(),
                    cross: Some(crate::rsm::facade::CrossRole::Prepare {
                        step: step.clone(),
                        deadline_us,
                        groups: step_groups.clone(),
                        decider: Some(decider as u32),
                    }),
                    ..ctx.clone()
                };
                let (group, raw) = (self.group(*g), p.body());
                async move { group.transaction(sub, TxnReq { raw }).await }
            });
            let votes = futures_util::future::join_all(prepares).await;
            let mut nos: Vec<PartNo> = Vec::new();
            // The parts that reached a group which does not have what they name.
            let mut strays: Vec<(usize, Stray)> = Vec::new();
            for ((g, p), vote) in parts.iter().zip(votes) {
                let Some(mut no) = no_of(&step, p, vote) else {
                    continue;
                };
                strays.extend(no.stray.take().map(|s| (*g, s)));
                nos.push(no);
            }
            // 2. Decide, once.
            let commit = self.decide(&ctx, decider, &step, nos.is_empty()).await?;
            // 3. Finish everywhere it may have prepared: a NO prepared
            //    nothing, and a finish of nothing is answered at once.
            let finishes = parts.iter().map(|(g, p)| {
                let sub = ReqCtx {
                    request_id: crate::util::uuidv7_bytes(),
                    cross: Some(crate::rsm::facade::CrossRole::Finish {
                        step: step.clone(),
                        commit,
                    }),
                    ..ctx.clone()
                };
                let (group, raw) = (self.group(*g), p.body());
                async move { group.transaction(sub, TxnReq { raw }).await }
            });
            let done = futures_util::future::join_all(finishes).await;
            // Finished in every group: its decision is no longer needed.
            // A non-retryable refusal on finish comes back as
            // `Ok(TxnOut { status: 400, committed: false, .. })`, not `Err`:
            // only forget `d/<step>` once every part actually finished with
            // the decided outcome, otherwise the resolver would see `p/<step>`
            // without `d/<step>` and abort an acknowledged transaction.
            if done.iter().all(|r| {
                r.as_ref()
                    .is_ok_and(|o| o.status == 200 && o.committed == commit)
            }) {
                self.forget_step_later(&ctx, decider, &step);
            }
            if !commit {
                if !strays.is_empty() {
                    // The step is let go everywhere, and made again where the
                    // objects of those parts are.
                    let again = self.place_again(&ctx, &txn.head, places, &strays);
                    if let Some(next) = again.await? {
                        cat = next;
                        continue;
                    }
                }
                self.steps.add(&self.steps.aborted, 1);
                self.steps.add_pairs(&step_namespaces(&cat, txn));
                return match told_first(nos) {
                    Some(no) => no.answer.map(StepEnd::Answer),
                    // Every part prepared, and a resolver had aborted the step.
                    None => Ok(StepEnd::Answer(rolled_back(
                        &step,
                        "cross_aborted",
                        "the step was aborted",
                    ))),
                };
            }
            // A part that says it was let go (`plan_cross_finish`): no
            // decision allows it, and it is no success if it happens.
            if done.iter().any(|r| r.as_ref().is_ok_and(|o| !o.committed)) {
                return Err(RsmError::InDoubt);
            }
            // Committed, but a part with reads did not answer whole (its
            // finish failed, or found the part finished already by the
            // resolver): its values are not here, and a success without them
            // reads as keys not found. The outcome is unknown to this caller.
            // Until 2026-12-21 the step answered success with the read's
            // results missing (Jepsen bank, 2026-12-20: a read of every
            // account with one namespace's balances nil, after a kill of
            // that namespace's group).
            let short = txn.short;
            for ((_, p), out) in parts.iter().zip(&done) {
                let reads = p.kv.iter().any(|op| {
                    matches!(
                        op.get("op").and_then(Value::as_str),
                        Some("get" | "getMany")
                    )
                });
                if !reads {
                    continue;
                }
                let need = if short {
                    p.rider_places.len()
                } else {
                    p.places.len()
                };
                let whole = out
                    .as_ref()
                    .ok()
                    .filter(|o| o.status == 200 && o.committed)
                    .and_then(|o| serde_json::from_str::<Value>(&o.body).ok())
                    .and_then(|v| v.get("results").and_then(Value::as_array).map(Vec::len))
                    .is_some_and(|n| n >= need);
                if !whole {
                    self.steps.add(&self.steps.committed, 1);
                    self.steps.add_pairs(&step_namespaces(&cat, txn));
                    return Err(RsmError::InDoubt);
                }
            }
            // Committed: every part's results in the whole answer's order. A
            // part whose finish did not answer still finishes (the resolver
            // carries on): it is committed.
            let total: usize = parts.iter().map(|(_, p)| p.places.len()).sum();
            let body = if txn.short {
                let mut pushed = 0u64;
                let mut duplicate = 0u64;
                let mut acked = 0u64;
                let mut slots: Vec<Value> = vec![Value::Null; total];
                for ((_, p), out) in parts.iter().zip(done) {
                    let v = out
                        .ok()
                        .and_then(|o| serde_json::from_str::<Value>(&o.body).ok())
                        .unwrap_or(Value::Null);
                    pushed += v.get("pushed").and_then(Value::as_u64).unwrap_or(0);
                    duplicate += v.get("duplicate").and_then(Value::as_u64).unwrap_or(0);
                    acked += v.get("acked").and_then(Value::as_u64).unwrap_or(0);
                    let rows: Vec<Value> = v
                        .get("results")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    for (k, (at, op_idx)) in p.rider_places.iter().enumerate() {
                        let mut r = rows
                            .get(k)
                            .cloned()
                            .unwrap_or_else(|| json!({"success": true, "pending": true}));
                        if let Some(o) = r.as_object_mut() {
                            o.insert("index".into(), json!(at));
                            o.insert("opIndex".into(), json!(op_idx));
                        }
                        if let Some(slot) = slots.get_mut(*at) {
                            *slot = r;
                        }
                    }
                }
                slots.retain(|r| !r.is_null());
                json!({
                    "transactionId": step,
                    "success": true,
                    "results": slots,
                    "pushed": pushed,
                    "duplicate": duplicate,
                    "acked": acked,
                    "groups": parts.len(),
                })
            } else {
                let mut results: Vec<Value> = vec![Value::Null; total];
                for ((_, p), out) in parts.iter().zip(done) {
                    let rows: Vec<Value> = out
                        .ok()
                        .and_then(|o| serde_json::from_str::<Value>(&o.body).ok())
                        .and_then(|v| v.get("results").and_then(Value::as_array).cloned())
                        .unwrap_or_default();
                    for (k, (at, op_idx)) in p.places.iter().enumerate() {
                        let mut r = rows
                            .get(k)
                            .cloned()
                            .unwrap_or_else(|| json!({"success": true, "pending": true}));
                        if let Some(o) = r.as_object_mut() {
                            o.insert("index".into(), json!(at));
                            if let Some(oi) = op_idx {
                                o.insert("opIndex".into(), json!(oi));
                            }
                        }
                        if let Some(slot) = results.get_mut(*at) {
                            *slot = r;
                        }
                    }
                }
                json!({
                    "transactionId": step,
                    "success": true,
                    "results": results,
                    "groups": parts.len(),
                })
            };
            self.steps.add(&self.steps.committed, 1);
            self.steps.add_pairs(&step_namespaces(&cat, txn));
            return Ok(StepEnd::Answer(TxnOut {
                status: 200,
                committed: true,
                body: body.to_string(),
            }));
        }
        Err(lost_its_way())
    }

    /// The group that holds the decision of a step whose part names no
    /// decider (prepared before 2026-12-20, [`step_decider`]): the lowest of
    /// the groups the step prepares in. A part prepared without its groups
    /// (none since 12-17) was decided in the tenant's default group.
    pub(super) fn decision_group(&self, tenant: &str, groups: &[usize]) -> usize {
        groups
            .iter()
            .copied()
            .filter(|g| *g < self.group_count())
            .min()
            .unwrap_or_else(|| self.default_group(tenant))
    }

    /// Step `step`'s decision in its decision group `d`
    /// ([`GroupRouter::decision_group`]): `commit` unless another was written
    /// first. The decision written is the answer.
    ///
    /// Sent again, until `ctx`'s deadline, while the group answers that it
    /// cannot take it now (its leader changing): a decision written twice is
    /// the first one, and a step left undecided holds its keys and cursors
    /// until the resolver aborts it, seconds later.
    async fn decide(
        &self,
        ctx: &ReqCtx,
        d: usize,
        step: &str,
        commit: bool,
    ) -> Result<bool, RsmError> {
        let mut wait = Duration::from_millis(5);
        loop {
            match self.decide_once(ctx, d, step, commit).await {
                Err(RsmError::Retry { .. } | RsmError::NoLeader) if !ctx.deadline.expired() => {
                    tokio::time::sleep(wait.min(ctx.deadline.remaining())).await;
                    wait = (wait * 2).min(Duration::from_millis(200));
                }
                other => return other,
            }
        }
    }

    async fn decide_once(
        &self,
        ctx: &ReqCtx,
        d: usize,
        step: &str,
        commit: bool,
    ) -> Result<bool, RsmError> {
        let op = crate::rsm::planner::catalog::CatalogOp::CrossDecide {
            step: step.to_string(),
            commit,
        };
        self.group(d).catalog_change(next_ctx(ctx), op).await?;
        // The router's own read: a caller's grants are for what the caller
        // names, and each part's member checks those.
        let own = ReqCtx {
            scope: None,
            ..next_ctx(ctx)
        };
        let read = self
            .group(d)
            .kv(
                own,
                KvReq {
                    ops: vec![json!({
                        "op": "get",
                        "ns": crate::namespaces::CROSS_KV_NS,
                        "key": crate::namespaces::cross_decision_key(step),
                    })],
                },
            )
            .await
            .map_err(|e| match e {
                KvFailure::Rsm(e) => e,
                other => RsmError::Internal(format!("a step's decision: {other:?}")),
            })?;
        read.results
            .first()
            .and_then(|r| r.get("value"))
            .and_then(|v| v.get("commit"))
            .and_then(Value::as_bool)
            // Written, and gone before this read: a resolver finished the step
            // in every group and forgot it. How it ended is not known here.
            .ok_or(RsmError::InDoubt)
    }

    /// The prepared steps whose router went away, found on the groups this
    /// node leads: each past its deadline is decided (abort, unless a
    /// decision is written already) and finished as decided. Run by the
    /// node's resolver loop ([`GroupRouter::spawn_cross_resolver`]).
    pub async fn resolve_cross_steps(&self) -> usize {
        self.resolve_cross_steps_paged(RESOLVE_PAGE).await
    }

    /// [`Self::resolve_cross_steps`], reading the prepared steps `page` at a
    /// time: every one of them, however many are in flight (2026-12-17: one
    /// page of 1,000 left a stuck step past it unresolved, its keys held).
    pub(crate) async fn resolve_cross_steps_paged(&self, page: usize) -> usize {
        self.resolve_cross_steps_at(wall_us(), page).await
    }

    /// [`Self::resolve_cross_steps_paged`] with this node's clock already
    /// read (`now`, microseconds): it alone says which steps are past their
    /// deadline, and it may be wrong.
    pub(crate) async fn resolve_cross_steps_at(&self, now: i64, page: usize) -> usize {
        use futures_util::StreamExt as _;
        let mut resolved = 0;
        let (mut waiting, mut oldest_us) = (0u64, 0i64);
        for (g, group) in self.table_owned().groups.iter().enumerate() {
            if !self.is_local(g) || group.health().role != "leader" || group.is_standby() {
                continue;
            }
            let mut after: Option<String> = None;
            loop {
                let index = ReqCtx::new(
                    crate::namespaces::CROSS_INDEX_TENANT,
                    crate::rsm::facade::Deadline::after(Duration::from_secs(10)),
                );
                let Ok(body) = group
                    .kv_list(
                        index,
                        KvListReq {
                            namespace: crate::namespaces::CROSS_KV_NS.into(),
                            prefix: "p/".into(),
                            after: after.clone(),
                            limit: Some(page as i64),
                            keys_only: false,
                            include_expired: false,
                        },
                    )
                    .await
                else {
                    break;
                };
                let listed = serde_json::from_str::<Value>(&body).unwrap_or_default();
                let rows = listed
                    .get("rows")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let mut due: Vec<(String, String)> = Vec::new();
                for row in rows {
                    let (Some(key), Some(v)) =
                        (row.get("key").and_then(Value::as_str), row.get("value"))
                    else {
                        continue;
                    };
                    let (Some(step), Some(tenant)) = (
                        key.strip_prefix("p/"),
                        v.get("tenant").and_then(Value::as_str),
                    ) else {
                        continue;
                    };
                    if let Some(at) = v.get("preparedUs").and_then(Value::as_i64) {
                        let age = now.saturating_sub(at);
                        oldest_us = oldest_us.max(age);
                        waiting += (age > step_wait_s() as i64 * 1_000_000) as u64;
                    }
                    if v.get("deadlineUs").and_then(Value::as_i64).unwrap_or(0) > now {
                        continue;
                    }
                    due.push((tenant.to_string(), step.to_string()));
                }
                // Settled at once, a few dozen at a time: one whose decision
                // group does not answer holds up only itself. Until
                // 2026-12-21 they were settled one after the other, each with
                // 10 s for its calls, every 5 s: after a group lost its
                // quorum, the keys and partitions of every step it left
                // prepared stayed held 10-30 s past its heal (Jepsen
                // campaign 12, 2026-12-20: reads across namespaces refused,
                // fetches of held partitions answered 503).
                let settled = futures_util::stream::iter(due.drain(..))
                    .map(|(tenant, step)| async move {
                        self.resolve_step(g, &tenant, &step).await.is_ok()
                    })
                    .buffer_unordered(RESOLVE_AT_ONCE)
                    .filter(|ok| std::future::ready(*ok))
                    .count()
                    .await;
                resolved += settled;
                self.steps.add(&self.steps.resolved, settled as u64);
                match listed
                    .get("nextAfter")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    Some(n) if listed.get("truncated").and_then(Value::as_bool) == Some(true) => {
                        after = Some(n.to_string())
                    }
                    _ => break,
                }
            }
        }
        self.steps
            .set_waiting(waiting, (oldest_us / 1_000_000) as u64);
        resolved
    }

    async fn resolve_step(&self, g: usize, tenant: &str, step: &str) -> Result<(), RsmError> {
        let ctx = ReqCtx::new(tenant, crate::rsm::facade::Deadline::after(RESOLVE_BUDGET));
        // Its part here first: the step's groups, which name the group that
        // holds its decision.
        let prep = self
            .group(g)
            .kv(
                next_ctx(&ctx),
                KvReq {
                    ops: vec![json!({
                        "op": "get",
                        "ns": crate::namespaces::CROSS_KV_NS,
                        "key": crate::namespaces::cross_prep_key(step),
                    })],
                },
            )
            .await
            .map_err(|e| match e {
                KvFailure::Rsm(e) => e,
                other => RsmError::Internal(format!("a step's part: {other:?}")),
            })?;
        let value = prep
            .results
            .first()
            .and_then(|r| r.get("value"))
            .cloned()
            .unwrap_or(Value::Null);
        let step_groups: Vec<usize> = value
            .get("groups")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_u64)
                    .map(|g| g as usize)
                    .collect()
            })
            .unwrap_or_default();
        // Decided where its part says, or for a part from before 12-20 where
        // its groups say (a part read as gone — finished, or an index line
        // left behind — names none: the tenant's default group, where a step
        // was decided until 12-17). The finish reads the part again where it
        // is planned: a read here that missed it never turns a decided commit
        // into an abort.
        let decider = value
            .get("decider")
            .and_then(Value::as_u64)
            .map(|d| d as usize)
            .filter(|d| *d < self.group_count())
            .unwrap_or_else(|| self.decision_group(tenant, &step_groups));
        let commit = self.decide(&ctx, decider, step, false).await?;
        let body = value.get("body").and_then(Value::as_str).unwrap_or("{}");
        let raw = if let Some(b64) = body.strip_prefix("b64:") {
            use base64::Engine as _;
            base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|e| RsmError::Internal(format!("a step's binary body: {e}")))?
        } else {
            body.as_bytes().to_vec()
        };
        let sub = ReqCtx {
            cross: Some(crate::rsm::facade::CrossRole::Finish {
                step: step.to_string(),
                commit,
            }),
            ..next_ctx(&ctx)
        };
        let out = self.group(g).transaction(sub, TxnReq { raw }).await?;
        if out.status != 200 || out.committed != commit {
            return Err(RsmError::Internal(format!(
                "a step's finish was refused (status={}, committed={}, expected={commit}): {}",
                out.status, out.committed, out.body
            )));
        }
        // The last part finished: a commit's decision goes. An abort's stays,
        // until the step's router has found it and is done with it, or it
        // expires. This look may have been the first to decide, before that
        // router (this node's clock is ahead, or the router's was suspended),
        // and with a part still on its way to its group nothing is prepared
        // any more either: a router that found no decision would write its
        // own, commit, over parts let go here (Jepsen mv-logtxn-clock,
        // 2026-12-23: a step answered success with one of its two messages
        // gone). A commit is the router's own decision: it asks for no other.
        if commit
            && !step_groups.is_empty()
            && self.nothing_prepared(&ctx, step, &step_groups).await
        {
            self.forget_step(&ctx, decider, step).await;
        }
        Ok(())
    }

    /// Whether no group of `groups` holds a prepared part of `step` any more.
    async fn nothing_prepared(&self, ctx: &ReqCtx, step: &str, groups: &[usize]) -> bool {
        for &g in groups {
            // A group this node does not know (another configuration) may
            // still hold a part: not confirmed, so the decision stays.
            let Some(group) = self.group_opt(g) else {
                return false;
            };
            let got = group
                .kv(
                    next_ctx(ctx),
                    KvReq {
                        ops: vec![json!({
                            "op": "get",
                            "ns": crate::namespaces::CROSS_KV_NS,
                            "key": crate::namespaces::cross_prep_key(step),
                        })],
                    },
                )
                .await;
            match got {
                Ok(out)
                    if out
                        .results
                        .first()
                        .and_then(|r| r.get("value"))
                        .is_none_or(Value::is_null) => {}
                _ => return false,
            }
        }
        true
    }

    /// Step `step`'s decision goes from its decision group `d`
    /// ([`CatalogOp::CrossForget`]): it finished in every group. A failure
    /// leaves it to its 7-day expiry.
    /// [`GroupRouter::forget_step`] without holding up the answer: once
    /// every part finished, the caller has its outcome, and a decision no one
    /// forgets only stays until it expires. Awaited, the forget was the
    /// fourth commit in a row on the caller's path (prepare, decide, finish,
    /// forget), on its own deadline: the caller's, nearly spent by then.
    fn forget_step_later(&self, ctx: &ReqCtx, d: usize, step: &str) {
        let group = self.group(d);
        let ctx = ReqCtx {
            request_id: crate::util::uuidv7_bytes(),
            deadline: crate::rsm::facade::Deadline::after(FORGET_BUDGET),
            ..ctx.clone()
        };
        let step = step.to_string();
        tokio::spawn(async move {
            let op = crate::rsm::planner::catalog::CatalogOp::CrossForget { step: step.clone() };
            if let Err(e) = group.catalog_change(ctx, op).await {
                tracing::debug!(target: "rsm", step, error = ?e, "namespaces: a finished step's decision stays until it expires");
            }
        });
    }

    async fn forget_step(&self, ctx: &ReqCtx, d: usize, step: &str) {
        let op = crate::rsm::planner::catalog::CatalogOp::CrossForget {
            step: step.to_string(),
        };
        if let Err(e) = self.group(d).catalog_change(next_ctx(ctx), op).await {
            tracing::debug!(target: "rsm", step, error = ?e, "namespaces: a finished step's decision stays until it expires");
        }
    }

    /// One look of the move watcher ([`super::mover::watch`]) in every group
    /// this node runs and leads.
    pub async fn watch_moves(&self) -> super::mover::Watched {
        let mut all = super::mover::Watched::default();
        let table = self.table_owned();
        let group = move |g: usize| table.groups.get(g).cloned();
        let home = |tenant: &str| self.default_group(tenant);
        let called_off = |id: &str| self.cluster.as_ref().is_some_and(|v| v.called_off(id));
        for (g, h) in self.table_owned().groups.iter().enumerate() {
            if !self.is_local(g) || !h.leads("") || h.is_standby() {
                continue;
            }
            match super::mover::watch(g, &**h, &group, &home, &called_off, 2_000).await {
                Ok(w) => {
                    all.thawed += w.thawed;
                    all.taken += w.taken;
                    all.dropped += w.dropped;
                    all.cleaned += w.cleaned;
                    all.waiting += w.waiting;
                }
                // Below cluster version 10 there is nothing to watch.
                Err(e) if e.code == crate::rsm::planner::moving::NEEDS_VERSION_10 => {}
                Err(e) => {
                    tracing::warn!(target: "rsm", group = g, code = %e.code, error = %e.message, "moves: the watcher's look failed; again in a second");
                }
            }
        }
        all
    }

    /// Run [`GroupRouter::watch_moves`] every second for as long as the
    /// router lives.
    pub fn spawn_move_watcher(self: &Arc<Self>) {
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let Some(r) = me.upgrade() else { return };
                r.watch_moves().await;
            }
        });
    }

    /// Run [`GroupRouter::resolve_cross_steps`] every few seconds for as
    /// long as the router lives.
    pub fn spawn_cross_resolver(self: &Arc<Self>) {
        // A node of sub-clusters learns the others after boot: its resolver
        // runs from the start.
        if !self.namespaces_on() && self.cluster.is_none() {
            return;
        }
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(RESOLVE_EVERY).await;
                let Some(r) = me.upgrade() else { return };
                r.resolve_cross_steps().await;
                r.catalogs.drop_idle(CATALOG_IDLE);
            }
        });
    }
}

#[cfg(test)]
mod home_cache_tests {
    use super::*;

    /// [`Catalogs::home_of`] reads the learned homes with no lock: each
    /// write of the cache (a read, a learned refusal, an idle tenant dropped,
    /// a tenant forgotten) must keep them in step, or a learned home goes
    /// unseen (or a gone one stays).
    #[test]
    fn the_learned_homes_follow_every_write_of_the_cache() {
        let homes = |c: &Catalogs| c.homes.load().len();
        let cats = Catalogs::default();
        assert_eq!(cats.home_of("acme"), None);
        cats.learn(
            "beta",
            &WrongGroup {
                group: 1,
                namespace: Some(String::new()),
                queue: None,
                placed: true,
                version: Some(2),
            },
        );
        assert_eq!(cats.home_of("beta"), Some((1, 2)), "a learned home is seen");
        let mut cat = Catalog::default();
        cat.namespaces.insert("billing".into(), 1);
        cats.put("acme", Arc::new(cat.clone()));
        assert_eq!(cats.home_of("acme"), None, "a namespace row is no home");
        assert_eq!(homes(&cats), 1);
        cat.namespaces.insert(String::new(), 1);
        cat.versions.insert(String::new(), 4);
        cats.put("acme", Arc::new(cat.clone()));
        assert_eq!(cats.home_of("acme"), Some((1, 4)), "a read home is seen");
        cat.namespaces.remove("");
        cats.put("acme", Arc::new(cat));
        assert_eq!(
            cats.home_of("acme"),
            None,
            "a home gone from a read is gone"
        );
        assert!(cats.begin_refresh("acme"));
        assert!(!cats.begin_refresh("acme"), "one read again at a time");
        cats.end_refresh("acme");
        assert!(cats.begin_refresh("acme"));
        cats.forget("beta");
        assert_eq!(cats.home_of("beta"), None, "a forgotten tenant has no home");
        cats.learn(
            "beta",
            &WrongGroup {
                group: 1,
                namespace: Some(String::new()),
                queue: None,
                placed: true,
                version: Some(2),
            },
        );
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(cats.drop_idle(Duration::from_millis(1)), 2);
        assert_eq!(cats.home_of("beta"), None, "a dropped tenant has no home");
        assert_eq!(homes(&cats), 0);
        assert!(cats.get("acme").is_none());
    }
}
