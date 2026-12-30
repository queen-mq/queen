//! The commands of a move, planned in the group they name
//! (`PLAN_GROUPS_AND_MOVES.md`, part 4; `crate::rsm::moving`).
//!
//! Every command checks the owner row it rests on before it writes, and is
//! idempotent: sent again after a lost answer, it finds its own row and
//! answers as the first did. A command of another move, or one that would
//! change a state its move does not hold, is refused and writes nothing.
//!
//! A state change is two writes in one command: the owner row (a catalog row,
//! `ns/<namespace>`) and the group flag that lists the namespace for the
//! guard. The planner adds the namespace to its own list at once, so every
//! command it plans after this one, applied or not, is judged by it.

use crate::namespaces::{self, CATALOG_KV_NS};
use crate::rsm::effect::{cluster_allows, Effect, GarbageScope, ImportedRow, VERSION_10};
use crate::rsm::entry::Outcome;
use crate::rsm::moving::{
    moving_flag, moving_flag_value, FeedBack, FeedEnd, FeedNumbers, ImportAppend, MoveOp, MoveSpec,
    OwnerRow, OwnerState, FEED_MARGIN,
};
use crate::rsm::owner::{self, NsKey};
use crate::rsm::store::{Reads, TypedReads};

use super::kv::{KvExpiry, KvOp};
use super::{store_err, Overlay, Plan, Planned, Planner, Refusal};

/// The refusal of a move command before both groups read version 10.
pub const NEEDS_VERSION_10: &str = "moves_need_cluster_version_10";
/// Another move holds the namespace here.
pub const MOVE_RUNNING: &str = "move_running";
/// The command's move does not hold the namespace here (it was called off, or
/// it never reached this step).
pub const MOVE_NOT_HERE: &str = "move_not_here";
/// The rows of an earlier move are still kept here: they go first.
pub const KEPT_COPY: &str = "kept_copy";
/// The namespace is already active here.
pub const SAME_SUB_CLUSTER: &str = "same_sub_cluster";
/// An import's records do not follow what their partition holds here (no
/// row, or a gap): the move cannot go on from this copy.
pub const MOVE_IMPORT_GAP: &str = "move_import_gap";
/// The copy of the arriving namespace is whole: it takes nothing more.
pub const COPY_CLOSED: &str = "copy_closed";
/// This group holds data of the namespace while not its owner.
pub const NAMESPACE_HAS_DATA: &str = "namespace_has_data";
/// The copy that a take-back asks for is not here any more, or not whole.
pub const COPY_GONE: &str = "copy_gone";

fn refuse(code: &str, msg: impl Into<String>) -> Refusal {
    Refusal::client(code, msg)
}

/// A cleanup that waits for the delete in chunks of its partitions.
pub const CLEANUP_WAITS: &str = "move_cleanup_waits";

/// A freeze refused while parts of steps across namespaces are open on the
/// namespace: each finishes into it. The driver asks again; meanwhile the
/// source refuses new parts of it ([`SEAL_US`]).
pub const STEPS_OPEN: &str = "move_steps_open";

/// How long a refused freeze holds new parts back: the driver asks again
/// well within it, and once it stops asking (the move called off) the
/// namespace takes steps again.
pub const SEAL_US: i64 = 2_000_000;

/// Not retryable on purpose: "retry" says nothing ran and sends a call to
/// another member; this one ran, and its caller asks again later.
fn cleanup_waits() -> Refusal {
    Refusal::client(
        CLEANUP_WAITS,
        "the namespace's partitions are still being deleted in chunks; its queue rows go after",
    )
}

/// The refusal of a call for a namespace that another sub-cluster may have
/// taken back ([`crate::rsm::moving::OwnerStates::set_unconfirmed`]). The
/// facade sends the call again until the catalog has answered this node.
pub(crate) fn waits_for_the_catalog(ns: &str) -> Refusal {
    Refusal::retry(
        "unavailable",
        format!(
            "namespace {ns:?} came to this sub-cluster by a move, and the sub-cluster it came \
             from may have taken it back while this node was down: this node serves it once the \
             cluster's catalog has said that it did not. When this stays, look at whether the \
             nodes that hold the catalog are up, and whether this node reaches them"
        ),
    )
}

/// [`Planner::drop_next`]'s answer.
enum DropNext {
    Effects(Vec<Effect>),
    Wait,
    Done,
}

impl<R: Reads + ?Sized> Planner<'_, R> {
    /// The owner row of `ns` of `tenant` here, merged with what is in flight,
    /// and whether it is committed.
    pub(crate) fn owner_row(
        &self,
        ov: &Overlay,
        tenant: &str,
        ns: &str,
    ) -> Result<(Option<OwnerRow>, bool), Refusal> {
        let (v, settled) = self.catalog_row_pub(ov, tenant, &namespaces::namespace_key(ns))?;
        Ok((v.as_ref().and_then(OwnerRow::from_json), settled))
    }

    /// A [`MoveOp`], planned here.
    pub(crate) fn plan_move(&self, ov: &mut Overlay, tenant: &str, op: &MoveOp) -> Planned {
        if !cluster_allows(self.cluster_version()?, VERSION_10) {
            return Err(Refusal::retry(
                NEEDS_VERSION_10,
                "moves need every member of this sub-cluster on a release that reads catalogue \
                 version 10",
            ));
        }
        if let Some(spec) = op.spec() {
            if spec.tenant != tenant {
                return Err(refuse("bad_request", "a move command names another tenant"));
            }
        }
        // Restored or recovered, and not checked yet: the rows here say what
        // was so then. Judged by them, a target takes half a copy, and a
        // source calls off a move that it made. What the check itself writes
        // is taken, and a newer owner of a namespace that lives elsewhere.
        let check = matches!(
            op,
            MoveOp::RestoredAway { .. }
                | MoveOp::RestoredHold { .. }
                | MoveOp::Record { .. }
                | MoveOp::Directory { .. }
                | MoveOp::RestoredHere { .. }
        );
        if self.cfg.owners.held() && !check {
            return Err(Refusal::retry(
                "unavailable",
                "this sub-cluster was restored or recovered: it takes no part in a move until \
                 it has checked the catalog's moves",
            ));
        }
        // Taken back by another sub-cluster while this node was down, perhaps:
        // the rows here do not say so, and by them a move would take the
        // namespace on to a third one.
        if let Some(spec) = op.spec().filter(|_| !check) {
            if self.cfg.owners.unconfirmed(&spec.key()) {
                return Err(waits_for_the_catalog(&spec.namespace));
            }
        }
        match op {
            MoveOp::Arrive { spec, aliases } => self.plan_arrive(ov, spec, aliases),
            MoveOp::Import {
                spec,
                rows,
                appends,
            } => self.plan_import(ov, spec, rows, appends),
            MoveOp::Clear { spec, limit, copy } => self.plan_clear(ov, spec, *limit, *copy),
            MoveOp::Take {
                spec,
                kv_next,
                feed,
            } => self.plan_take(ov, spec, *kv_next, *feed),
            MoveOp::DropArrived { spec, limit } => self.plan_drop_arrived(ov, spec, *limit),
            MoveOp::Freeze { spec, max_ms } => self.plan_freeze(
                ov,
                spec,
                self.now_us
                    .saturating_add((*max_ms).min(i64::MAX as u64 / 1000) as i64 * 1000),
            ),
            MoveOp::GiveAway { spec } => self.plan_give_away(ov, spec),
            MoveOp::Thaw { spec } => self.plan_thaw(ov, spec, false),
            MoveOp::Expire { spec } => self.plan_thaw(ov, spec, true),
            MoveOp::RestoredAway { spec } => self.plan_restored_away(ov, spec),
            MoveOp::RestoredHold { spec } => self.plan_restored_hold(ov, spec),
            MoveOp::Record {
                namespace,
                group,
                version,
            } => self.plan_record(ov, tenant, namespace, *group, *version),
            MoveOp::Cleanup { spec, limit } => self.plan_cleanup(ov, spec, *limit),
            MoveOp::Close { spec } => self.plan_close(ov, spec),
            MoveOp::Directory { set, gone } => self.plan_directory(ov, tenant, set, gone),
            MoveOp::TakeBack { spec, undoes } => self.plan_take_back(ov, spec, undoes),
            MoveOp::RestoredHere { placed } => self.plan_restored_here(ov, tenant, placed),
        }
    }

    fn me(&self) -> usize {
        self.place().group
    }

    pub(crate) fn is_home(&self, tenant: &str) -> bool {
        let p = self.place();
        p.default_group(tenant) == p.group
    }

    /// Every queue of namespace `k` in merged state (in-flight overlay over
    /// committed store), sorted for deterministic effect order (I2).
    fn queues_of_merged(&self, ov: &Overlay, k: &NsKey) -> Result<Vec<String>, Refusal> {
        let mut flight: std::collections::HashMap<String, Option<crate::rsm::effect::QueueConfig>> =
            std::collections::HashMap::new();
        if ov.tenant_queues_in_flight(&k.tenant, &mut flight) {
            return Err(Refusal::retry(
                "unavailable",
                "a purge of this tenant is in flight; retry",
            ));
        }
        let mut out: Vec<String> = Vec::new();
        for (q, cfg) in &flight {
            if cfg
                .as_ref()
                .is_some_and(|c| owner::namespace_of_config(c) == k.namespace)
            {
                out.push(q.clone());
            }
        }
        self.reads()
            .scan_queues(&k.tenant, usize::MAX, &mut |q, cfg| {
                if !flight.contains_key(q) && owner::namespace_of_config(&cfg) == k.namespace {
                    out.push(q.to_string());
                }
                true
            })
            .map_err(store_err)?;
        out.sort();
        Ok(out)
    }

    /// On the tenant's home sub-cluster, ensure every queue of non-default
    /// namespace `k` has a `q/<queue>` row in `queen-catalog` naming
    /// `k.namespace`, folding the effects into `ov`.
    ///
    /// A queue configured or created by first contact while its namespace lived
    /// at home had no `q/<queue>` row; once the namespace moves away and
    /// `MoveOp::Cleanup` drops its kept `Keyspace::Queues` rows here, routers
    /// and `admit_implicit_queue` would otherwise treat the queue as the
    /// default namespace's and silently split-brain it into a duplicate queue
    /// on home (Jepsen `txnelle`).
    fn assign_home_queues(&self, ov: &mut Overlay, k: &NsKey) -> Result<Vec<Effect>, Refusal> {
        if !self.is_home_here(ov, &k.tenant)? || k.namespace.is_empty() {
            return Ok(Vec::new());
        }
        let queues = self.queues_of_merged(ov, k)?;
        let mut ops: Vec<KvOp> = Vec::new();
        for q in queues {
            if self.queue_row(ov, &k.tenant, &q)?.0.as_deref() == Some(k.namespace.as_str()) {
                continue;
            }
            let value = serde_json::to_vec(
                &namespaces::QueueRow {
                    namespace: k.namespace.clone(),
                }
                .to_json(),
            )
            .expect("json");
            ops.push(KvOp::Put {
                ns: CATALOG_KV_NS.to_string(),
                key: namespaces::queue_key(&q),
                value,
                expiry: KvExpiry::Forever,
                expect: None,
                required: false,
                if_absent: false,
            });
        }
        let eph_queues = owner::eph_queues_of(self.reads(), k).map_err(store_err)?;
        for q in eph_queues {
            if self.eph_queue_row(ov, &k.tenant, &q)?.0.as_deref() == Some(k.namespace.as_str()) {
                continue;
            }
            let value = serde_json::to_vec(
                &namespaces::QueueRow {
                    namespace: k.namespace.clone(),
                }
                .to_json(),
            )
            .expect("json");
            ops.push(KvOp::Put {
                ns: CATALOG_KV_NS.to_string(),
                key: namespaces::eph_queue_key(&q),
                value,
                expiry: KvExpiry::Forever,
                expect: None,
                required: false,
                if_absent: false,
            });
        }
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let plan = self.plan_kv_writes(ov, &k.tenant, &ops)?;
        self.fold(ov, &plan.effects)?;
        Ok(plan.effects)
    }

    /// The effects that write owner row `row` (`None`: remove it) and the
    /// namespace's flag, and the planner's own list.
    fn owner_effects(
        &self,
        ov: &Overlay,
        k: &NsKey,
        row: Option<&OwnerRow>,
    ) -> Result<Vec<Effect>, Refusal> {
        let mut effects = self.owner_put(ov, k, row)?;
        let state = row.and_then(|r| r.guarded().then_some(r.state).flatten());
        effects.push(Effect::FlagSet {
            key: moving_flag(k),
            value: moving_flag_value(state),
        });
        self.cfg.owners.add_planned(k.clone());
        Ok(effects)
    }

    /// The numbers of the namespace's feed here ([`FeedNumbers::of`]).
    fn feed_numbers(&self, ov: &Overlay, k: &NsKey) -> Result<FeedNumbers, Refusal> {
        let (row, _) = self.owner_row(ov, &k.tenant, &k.namespace)?;
        let home = match row {
            Some(_) => None,
            None => self.owner_row(ov, &k.tenant, namespaces::DEFAULT)?.0,
        };
        Ok(FeedNumbers::of(row.as_ref(), home.as_ref()))
    }

    /// [`Planner::feed_numbers`], as a row says them.
    pub(super) fn feed_kept(
        &self,
        ov: &Overlay,
        k: &NsKey,
    ) -> Result<Option<FeedNumbers>, Refusal> {
        let kept = self.feed_numbers(ov, k)?;
        Ok((kept != FeedNumbers::default()).then_some(kept))
    }

    /// The effects that write owner row `row` alone: a row whose state, and
    /// so the namespace's flag, stays as it is. The numbers of its feed stay
    /// too, unless `row` says others.
    fn owner_put(
        &self,
        ov: &Overlay,
        k: &NsKey,
        row: Option<&OwnerRow>,
    ) -> Result<Vec<Effect>, Refusal> {
        let key = namespaces::namespace_key(&k.namespace);
        let mut row = row.cloned();
        if let Some(r) = row.as_mut().filter(|r| r.feed.is_none()) {
            r.feed = self.feed_kept(ov, k)?;
        }
        let op = match &row {
            Some(r) => KvOp::Put {
                ns: CATALOG_KV_NS.to_string(),
                key,
                value: serde_json::to_vec(&r.to_json()).expect("json"),
                expiry: KvExpiry::Forever,
                expect: None,
                required: false,
                if_absent: false,
            },
            None => KvOp::Delete {
                ns: CATALOG_KV_NS.to_string(),
                key,
                expect: None,
                required: false,
            },
        };
        let plan = self.plan_kv_writes(ov, &k.tenant, std::slice::from_ref(&op))?;
        if plan.failed.is_some() {
            return Err(Refusal::retry(
                "unavailable",
                "the owner row changed under this command; retry",
            ));
        }
        Ok(plan.effects)
    }

    fn logged(&self, ov: &mut Overlay, effects: Vec<Effect>) -> Planned {
        self.fold(ov, &effects)?;
        Ok(Plan::logged(effects, Outcome::Empty))
    }

    /// Fold `effects` into the cycle's overlay, as [`Planner::logged`] does
    /// for a whole command: for a command planned in parts, each part before
    /// the next draws from the overlay (a KV version, I18), and each once.
    fn fold(&self, ov: &mut Overlay, effects: &[Effect]) -> Result<(), Refusal> {
        self.check_effect_keys(ov, effects)?;
        ov.apply_effects(effects);
        // The dedup front forgets the partitions a drop deletes, as for any
        // delete (B26), and those of a namespace that changes owner here: its
        // pushes went through another group's front meanwhile, and a front
        // that remembers an older window would answer "new" for a message
        // pushed there. An unknown partition is seeded afresh.
        for e in effects {
            match e {
                Effect::GarbageAdd { pids, .. } => self.front().forget(pids),
                Effect::FlagSet { key, .. } => {
                    if let Some(k) = crate::rsm::moving::moving_flag_key(key) {
                        self.front().forget(&self.pids_of(&k)?);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// For a tenant home move (`namespace == ""`), ensure every queue of every
    /// namespace explicitly pinned to THIS sub-cluster (`ns/<x>.group == me`)
    /// has a `q/<queue>` / `eph/<queue>` row in `queen-catalog`, so the new
    /// home receives them and keeps routing those pinned queues back here.
    fn assign_pinned_queues(&self, ov: &mut Overlay, tenant: &str) -> Result<Vec<Effect>, Refusal> {
        let me = self.me();
        let placed = owner::placed_namespaces(self.reads(), tenant).map_err(store_err)?;
        let mut pinned = Vec::new();
        for ns in placed {
            if let Some(r) = self.owner_row(ov, tenant, &ns)?.0 {
                if r.here(me) == crate::rsm::moving::Here::Active {
                    pinned.push(ns);
                }
            }
        }
        pinned.sort();
        let mut ops: Vec<KvOp> = Vec::new();
        for ns in pinned {
            let nk = NsKey::new(tenant, &ns);
            for q in self.queues_of_merged(ov, &nk)? {
                if self.queue_row(ov, tenant, &q)?.0.as_deref() == Some(ns.as_str()) {
                    continue;
                }
                let value = serde_json::to_vec(
                    &namespaces::QueueRow {
                        namespace: ns.clone(),
                    }
                    .to_json(),
                )
                .expect("json");
                ops.push(KvOp::Put {
                    ns: CATALOG_KV_NS.to_string(),
                    key: namespaces::queue_key(&q),
                    value,
                    expiry: KvExpiry::Forever,
                    expect: None,
                    required: false,
                    if_absent: false,
                });
            }
            for q in owner::eph_queues_of(self.reads(), &nk).map_err(store_err)? {
                if self.eph_queue_row(ov, tenant, &q)?.0.as_deref() == Some(ns.as_str()) {
                    continue;
                }
                let value = serde_json::to_vec(
                    &namespaces::QueueRow {
                        namespace: ns.clone(),
                    }
                    .to_json(),
                )
                .expect("json");
                ops.push(KvOp::Put {
                    ns: CATALOG_KV_NS.to_string(),
                    key: namespaces::eph_queue_key(&q),
                    value,
                    expiry: KvExpiry::Forever,
                    expect: None,
                    required: false,
                    if_absent: false,
                });
            }
        }
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let plan = self.plan_kv_writes(ov, tenant, &ops)?;
        self.fold(ov, &plan.effects)?;
        Ok(plan.effects)
    }

    /// Delete stale `queen-catalog` directory rows after a home move is
    /// cleaned up (source) or dropped (called-off target), keeping `ns/<x>`
    /// and `alias/*` rows of the namespaces that are this group's own
    /// ([`Planner::is_own`]): one that lives here, and one of whose move this
    /// group is a side, whose copy here nobody could take, call off or clean
    /// up without its row. `None`: no such row is committed here; no effects:
    /// those that are, are on their way out.
    fn delete_foreign_home_catalog(
        &self,
        ov: &mut Overlay,
        tenant: &str,
    ) -> Result<Option<Vec<Effect>>, Refusal> {
        let mut own: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut all_keys: Vec<(String, serde_json::Value)> = Vec::new();
        self.reads()
            .scan_kv(
                tenant,
                CATALOG_KV_NS,
                "",
                None,
                usize::MAX,
                &mut |k, row| {
                    if owner::is_home_catalog_key(k) {
                        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&row.value) {
                            all_keys.push((k.to_string(), v));
                        }
                    }
                    true
                },
            )
            .map_err(store_err)?;
        // As the commands in flight leave them: a take or an arrival planned
        // before this one is not committed yet.
        for ns in all_keys.iter().filter_map(|(k, _)| k.strip_prefix("ns/")) {
            if self
                .owner_row(ov, tenant, ns)?
                .0
                .is_some_and(|o| self.is_own(&o))
            {
                own.insert(ns.to_string());
            }
        }
        let mut ops: Vec<KvOp> = Vec::new();
        for (k, v) in all_keys {
            let keep = if let Some(ns) = k.strip_prefix("ns/") {
                own.contains(ns)
            } else if k.starts_with("alias/") {
                v.get("namespace")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|ns| own.contains(ns))
            } else {
                false
            };
            if !keep {
                ops.push(KvOp::Delete {
                    ns: CATALOG_KV_NS.to_string(),
                    key: k,
                    expect: None,
                    required: false,
                });
            }
        }
        if ops.is_empty() {
            return Ok(None);
        }
        let plan = self.plan_kv_writes(ov, tenant, &ops)?;
        self.fold(ov, &plan.effects)?;
        Ok(Some(plan.effects))
    }

    /// Whether this group holds data rows of namespace `k` (committed), and
    /// then why it cannot come. For a tenant home move
    /// (`k.namespace.is_empty()`), checks only data rows
    /// (`include_catalog = false`) so `ns/<x>` rows of namespaces already
    /// placed on the target sub-cluster do not block arrival.
    ///
    /// Timers met first are of a queue without a row, for the walk gives a
    /// queue's row before them. A namespace that lives here had the queue, and
    /// can have it again, but the home's copy would begin with the delete of
    /// its timers. Where no namespace of the tenant lives, nothing can reach
    /// such timers any more, and they do go.
    fn holds_rows(&self, k: &NsKey) -> Result<Option<String>, Refusal> {
        use crate::rsm::store::{keys, Keyspace};
        let r = self.reads();
        let alone = owner::placed_namespaces(r, &k.tenant)
            .map_err(store_err)?
            .is_empty();
        let mut held = None;
        owner::move_for_each_row(r, k, &[], false, &mut |ks, key, _v| {
            let of = (ks == Keyspace::Timers).then(|| keys::timers_parts(key));
            held = match of.flatten() {
                Some(_) if alone => None,
                Some((_, queue, _)) => Some(format!(
                    "sub-cluster {} has timers of queue {queue:?}, which is not there any more: \
                     configure the queue again in a namespace that lives in that sub-cluster, or \
                     move the tenant's namespaces away from it (these timers are then deleted), \
                     and start the move again",
                    self.me()
                )),
                None => Some(format!(
                    "this group holds rows of the namespace though it does not own it (the first \
                     one is in {:?})",
                    ks.name()
                )),
            };
            held.is_none()
        })
        .map_err(store_err)?;
        Ok(held)
    }

    // --------------------------------------------------------------- target

    fn plan_arrive(
        &self,
        ov: &mut Overlay,
        spec: &MoveSpec,
        aliases: &[(String, String)],
    ) -> Planned {
        let me = self.me();
        if spec.to != me {
            return Err(refuse("bad_request", "arrive names another group"));
        }
        let k = spec.key();
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        match row.as_ref().map(|r| (r.here(me), r)) {
            Some((crate::rsm::moving::Here::Arriving { .. }, r)) => {
                if r.move_id.as_deref() == Some(spec.id.as_str()) {
                    return Ok(Plan::Empty(Outcome::Empty));
                }
                return Err(refuse(
                    MOVE_RUNNING,
                    "another move brings this namespace here",
                ));
            }
            Some((crate::rsm::moving::Here::Active, _)) => {
                return Err(refuse(SAME_SUB_CLUSTER, "the namespace is active here"))
            }
            Some((crate::rsm::moving::Here::Frozen { .. }, _)) => {
                return Err(refuse(MOVE_RUNNING, "the namespace is leaving this group"))
            }
            Some((crate::rsm::moving::Here::Moved { .. }, _)) => {
                return Err(refuse(
                    KEPT_COPY,
                    "the rows an earlier move left here are still kept: they go first",
                ))
            }
            Some((crate::rsm::moving::Here::Elsewhere { .. }, _)) => {}
            None => {
                if self.is_home_here(ov, &spec.tenant)? {
                    return Err(refuse(
                        SAME_SUB_CLUSTER,
                        "the namespace lives here: this is its tenant's default group",
                    ));
                }
            }
        }
        // A home and a namespace of its tenant do not come here at the same
        // time: the home's copy holds the rows of each namespace that no row
        // places at its source, and would write them over the namespace's own,
        // even once it is active here (2026-12-23: older values came back).
        if spec.namespace.is_empty() {
            self.no_other_moves_here(ov, &spec.tenant)?;
        } else if self.home_moves_here(ov, &spec.tenant)? {
            return Err(refuse(
                MOVE_RUNNING,
                "the tenant's home is moving here, or leaving: the namespace can come once that \
                 move is over",
            ));
        }
        if let Some(held) = self.holds_rows(&k)? {
            return Err(refuse(NAMESPACE_HAS_DATA, held));
        }
        let row = OwnerRow {
            group: spec.from,
            version: spec.version,
            state: Some(OwnerState::Arriving),
            move_id: Some(spec.id.clone()),
            from: Some(spec.from),
            ..OwnerRow::active(spec.from, spec.version)
        };
        let mut effects = self.owner_effects(ov, &k, Some(&row))?;
        // The namespace's aliases, before any of its rows: this group judges
        // an aliased KV namespace or lock as the namespace's from here on.
        let ops: Vec<KvOp> = aliases
            .iter()
            .map(|(kind, name)| KvOp::Put {
                ns: CATALOG_KV_NS.to_string(),
                key: namespaces::alias_key(kind, name),
                value: serde_json::json!({ "namespace": spec.namespace })
                    .to_string()
                    .into_bytes(),
                expiry: crate::rsm::planner::kv::KvExpiry::Forever,
                expect: None,
                required: false,
                if_absent: true,
            })
            .collect();
        if ops.is_empty() {
            return self.logged(ov, effects);
        }
        // The owner row first, then the alias puts on top of it: each part
        // is folded before the next draws a KV version, and the last before a
        // later command of the cycle does.
        self.fold(ov, &effects)?;
        let plan = self.plan_kv_writes(ov, &spec.tenant, &ops)?;
        self.fold(ov, &plan.effects)?;
        effects.extend(plan.effects);
        Ok(Plan::logged(effects, Outcome::Empty))
    }

    /// Refused while a namespace of `tenant` with a name is mid-move here, or
    /// keeps a copy, with the commands in flight.
    fn no_other_moves_here(&self, ov: &Overlay, tenant: &str) -> Result<(), Refusal> {
        for k in self.cfg.owners.might_keys_of_tenant(tenant) {
            if k.namespace.is_empty() {
                continue;
            }
            let (row, _) = self.owner_row(ov, tenant, &k.namespace)?;
            if row.is_some_and(|r| r.guarded()) {
                return Err(refuse(
                    MOVE_RUNNING,
                    "another namespace of this tenant is mid-move or keeping a copy here",
                ));
            }
        }
        Ok(())
    }

    /// Whether `tenant`'s home is on its way here, or leaving.
    pub(crate) fn home_moves_here(&self, ov: &Overlay, tenant: &str) -> Result<bool, Refusal> {
        let (row, _) = self.owner_row(ov, tenant, namespaces::DEFAULT)?;
        let state = row.and_then(|r| r.state);
        Ok(matches!(
            state,
            Some(OwnerState::Arriving | OwnerState::Frozen)
        ))
    }

    /// The owner row of an arriving namespace, for move `spec`.
    fn arriving(&self, ov: &Overlay, spec: &MoveSpec) -> Result<OwnerRow, Refusal> {
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        match row {
            Some(r)
                if r.state == Some(OwnerState::Arriving)
                    && r.move_id.as_deref() == Some(spec.id.as_str()) =>
            {
                Ok(r)
            }
            _ => Err(refuse(
                MOVE_NOT_HERE,
                "this move does not bring the namespace here (called off, or not started)",
            )),
        }
    }

    /// The copy of an arriving namespace is whole: what the two sides are
    /// compared by from here on is what the target takes. The driver sends a
    /// call again when no answer comes, and the first one may still be on its
    /// way: landed after the comparison, an import would put an older row
    /// back and a clear would drop them all, with nothing left to notice it.
    fn plan_close(&self, ov: &mut Overlay, spec: &MoveSpec) -> Planned {
        let row = self.arriving(ov, spec)?;
        if row.closed {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let closed = OwnerRow {
            closed: true,
            ..row
        };
        let effects = self.owner_put(ov, &spec.key(), Some(&closed))?;
        self.logged(ov, effects)
    }

    /// The owner row of an arriving namespace whose copy still takes rows and
    /// records.
    fn copy_is_open(&self, ov: &Overlay, spec: &MoveSpec) -> Result<OwnerRow, Refusal> {
        let row = self.arriving(ov, spec)?;
        if row.closed {
            return Err(refuse(
                COPY_CLOSED,
                "the copy of the namespace is whole and was compared: it takes nothing more",
            ));
        }
        Ok(row)
    }

    fn plan_import(
        &self,
        ov: &mut Overlay,
        spec: &MoveSpec,
        rows: &[crate::rsm::moving::WireRow],
        appends: &[ImportAppend],
    ) -> Planned {
        self.copy_is_open(ov, spec)?;
        let mut effects = Vec::new();
        // Where each partition whose row this import carries stands once the
        // row lands (`None`: the row goes).
        let mut next: std::collections::HashMap<u64, Option<u64>> =
            std::collections::HashMap::new();
        if !rows.is_empty() {
            let mut rows: Vec<ImportedRow> = rows.iter().cloned().map(Into::into).collect();
            if spec.namespace.is_empty() {
                rows = self.as_the_home_tells(ov, &spec.tenant, rows)?;
            }
            for r in &rows {
                let ks = crate::rsm::store::Keyspace::ALL.get(r.ks as usize);
                let ok = ks.is_some_and(|ks| owner::keyspace_role(*ks) == owner::KeyspaceRole::Row);
                if !ok {
                    return Err(refuse("bad_request", "a move imports rows only"));
                }
                if ks == Some(&crate::rsm::store::Keyspace::Partitions) {
                    if let Some(pid) = crate::rsm::store::keys::pid_of(&r.key) {
                        let at = r
                            .value
                            .as_deref()
                            .and_then(|b| crate::rsm::store::rows::partition_decode(b).ok())
                            .map(|p| (p.last_offset + 1).max(0) as u64);
                        next.insert(pid, at);
                    }
                }
            }
            if !rows.is_empty() {
                effects.push(Effect::ImportRows { rows });
            }
        }
        // The records follow what their partition holds here: its row from
        // this import, else its row and the appends in flight. An import sent
        // again finds its records there and adds nothing; one whose partition
        // has no row here, or whose records leave a gap, is refused before it
        // writes. Apply takes an append only on a row whose last offset it
        // follows: planned unchecked, it stopped every node of the group on
        // it (Jepsen mv-locks-part, 2026-12-20: entry 1589, "Append: no
        // partition row", sub-cluster 0 down until a person skipped it).
        let mut kept = Vec::with_capacity(appends.len());
        for a in appends {
            if a.count == 0 {
                continue;
            }
            let at = match next.get(&a.pid) {
                Some(Some(at)) => *at,
                Some(None) => {
                    return Err(refuse(
                        MOVE_IMPORT_GAP,
                        format!(
                            "partition {} has records in an import that removes its row",
                            a.pid
                        ),
                    ))
                }
                None => self.import_next(ov, a.pid)?,
            };
            let end = a.base_offset.saturating_add(u64::from(a.count) - 1);
            if end < at {
                continue;
            }
            if a.base_offset != at {
                return Err(refuse(
                    MOVE_IMPORT_GAP,
                    format!(
                        "partition {}'s imported records start at offset {}, not at {at} where it \
                         stands here",
                        a.pid, a.base_offset
                    ),
                ));
            }
            next.insert(a.pid, Some(end + 1));
            kept.push(a);
        }
        for a in kept {
            effects.push(Effect::Append {
                pid: a.pid,
                bucket: a.bucket,
                base_offset: a.base_offset,
                count: a.count,
                created_at_us: a.created_at_us,
                hashes: a.hashes.clone(),
                blob: a.blob.clone(),
            });
        }
        if effects.is_empty() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        self.logged(ov, effects)
    }

    /// The rows of a tenant's home, as the group it comes to takes them. What
    /// the home says of another namespace is where it lives
    /// ([`crate::rsm::moving::told`]), and this group's own row of one that
    /// lives here, or of whose move it is a side, stays, unless the home knows
    /// of a later move, or places the namespace elsewhere at the same version
    /// (this group accepted a placement that the home never took).
    ///
    /// Until 2026-12-23 the home's row was written over it: a namespace that
    /// had moved here from the home read "left", as the home's kept copy says.
    fn as_the_home_tells(
        &self,
        ov: &Overlay,
        tenant: &str,
        rows: Vec<ImportedRow>,
    ) -> Result<Vec<ImportedRow>, Refusal> {
        use crate::rsm::store::{rows as stored, Keyspace};
        let others = crate::rsm::moving::owner_rows(tenant);
        let mut out = Vec::with_capacity(rows.len());
        for mut r in rows {
            let ks = Keyspace::ALL.get(r.ks as usize);
            let ns = ks.and_then(|ks| crate::rsm::moving::named(&others, *ks, &r.key));
            let Some(ns) = ns else {
                out.push(r);
                continue;
            };
            let own = self.owner_row(ov, tenant, ns)?.0;
            let own = own.filter(|o| self.is_own(o));
            let told = r.value.as_deref().and_then(crate::rsm::moving::told);
            let next = match (own, told) {
                (None, None) => None,
                (None, Some((row, says))) => Some((row, says)),
                (Some(o), Some((row, says)))
                    if says.version > o.version
                        || (says.version == o.version && says.group != o.group) =>
                {
                    match o.state {
                        // The move's own commands keep its row.
                        Some(OwnerState::Arriving | OwnerState::Frozen) => continue,
                        // Still the kept copy's, as `plan_record` leaves it.
                        Some(OwnerState::Moved) => Some((
                            row,
                            OwnerRow {
                                group: says.group,
                                version: says.version,
                                ..o
                            },
                        )),
                        _ => Some((row, says)),
                    }
                }
                (Some(_), _) => continue,
            };
            if let Some((mut row, says)) = next {
                row.value = serde_json::to_vec(&says.to_json()).expect("json");
                r.value = Some(stored::kv_encode(&row));
            }
            out.push(r);
        }
        Ok(out)
    }

    /// Whether `o`, a row of this group, is about this group itself: the
    /// namespace is active here, or this group is a side of its move. Any
    /// other names the group where the namespace lives.
    fn is_own(&self, o: &OwnerRow) -> bool {
        o.guarded() || o.here(self.me()) == crate::rsm::moving::Here::Active
    }

    /// The offset partition `pid`'s next imported record takes here: after its
    /// committed row and the appends in flight, or after the appends in
    /// flight of a row an import in flight brings. Refused when the
    /// partition has no row here.
    fn import_next(&self, ov: &Overlay, pid: u64) -> Result<u64, Refusal> {
        if let Some(view) = self.partition(ov, pid)? {
            return Ok((view.last_offset + 1).max(0) as u64);
        }
        if let super::Layered::Found(Some(_)) = ov.imported_part_lookup(pid) {
            if let Some(a) = ov.last_append(pid) {
                return Ok(a.end + 1);
            }
            // The row is in flight without records: where it stands is known
            // once it lands. The driver sends the call again.
            return Err(Refusal::retry(
                "unavailable",
                format!("partition {pid}'s row is still arriving here; retry"),
            ));
        }
        Err(refuse(
            MOVE_IMPORT_GAP,
            format!("partition {pid} has no row here: the import's rows did not arrive"),
        ))
    }

    /// A clear held on its way lands after the rows it was to come before
    /// (the driver sent it again and went on): it drops none of them (Jepsen,
    /// 2026-12-23: the target was empty, and the move ended `copy_differs`).
    fn plan_clear(&self, ov: &mut Overlay, spec: &MoveSpec, limit: u32, copy: u32) -> Planned {
        use crate::rsm::store::Keyspace;
        let row = self.copy_is_open(ov, spec)?;
        // Nothing comes in for a copy that is taken back: it is here, the only
        // one ([`Planner::plan_take_back`]).
        if row.copy >= copy || row.undoes.is_some() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        // Anything left but the partitions and the queues (which the import
        // of the rows writes again)? Nothing: this copy may come in.
        let mut left = false;
        owner::move_for_each_row(self.reads(), &spec.key(), &[], false, &mut |ks, _k, _v| {
            if !matches!(ks, Keyspace::Partitions | Keyspace::Queues) {
                left = true;
                return false;
            }
            true
        })
        .map_err(store_err)?;
        let effects = if left {
            vec![Effect::MoveDrop {
                tenant: spec.tenant.clone(),
                namespace: spec.namespace.clone(),
                limit: limit.max(1),
            }]
        } else {
            self.owner_put(ov, &spec.key(), Some(&OwnerRow { copy, ..row }))?
        };
        self.logged(ov, effects)
    }

    fn plan_take(
        &self,
        ov: &mut Overlay,
        spec: &MoveSpec,
        kv_next: u64,
        feed: Option<FeedEnd>,
    ) -> Planned {
        let me = self.me();
        let k = spec.key();
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        if let Some(r) = &row {
            if r.here(me) == crate::rsm::moving::Here::Active && r.version >= spec.version {
                return Ok(Plan::Empty(Outcome::Empty));
            }
        }
        let arriving = self.arriving(ov, spec)?;
        if arriving.cleaning {
            return Err(refuse(
                MOVE_NOT_HERE,
                "the move was called off, and its copy of the namespace is being deleted here",
            ));
        }
        let numbers = if arriving.undoes.is_some() {
            // The rows were here all along, in the same log. Nobody can tell
            // which positions the lost group gave after `end`: one for each
            // entry of its log, so fewer than the floors of two groups are
            // apart. These begin above them, and not below this group's clock,
            // as its KV versions do.
            let before = arriving.feed.unwrap_or_default();
            let end = before.end.map(|e| e.position);
            let above = end.map_or(0, |e| e + (1 << namespaces::PID_GROUP_SHIFT));
            FeedNumbers {
                start: above.max(self.now_us.max(0) as u64) + 1,
                first: before.first,
                from: before.from,
                back: match end {
                    Some(end) => Some(FeedBack {
                        start: before.start,
                        end,
                        first: self.reads().applied_index().map_err(store_err)? + 1,
                    }),
                    None => None,
                },
                end: None,
            }
        } else {
            // The source's readers know its clock: no message here is of a
            // time that a feed there said was over. The two clocks agree
            // within the tolerance, so this waits for no longer than that.
            let behind = feed.map_or(0, |f| f.at_us.saturating_sub(self.now_us));
            if behind > 0 && behind <= crate::rsm::moving::max_skew_us() {
                return Err(Refusal::retry(
                    "unavailable",
                    format!("this sub-cluster's clock is {behind} µs behind the source's"),
                ));
            }
            FeedNumbers {
                // Not known: no group ever gave out a position a microsecond.
                start: feed.map_or(self.now_us.max(0) as u64, |f| f.position) + 1,
                // The copy was closed before the give-away: all of it is
                // applied, and no push is before this entry.
                first: self.reads().applied_index().map_err(store_err)? + 1,
                from: Some(spec.from),
                back: None,
                end: None,
            }
        };
        // The row keeps the move's id: which move brought the namespace here
        // is asked long after it (`mover::settle`, once the source's row says
        // it no more, and `mover::check_after_restore`).
        let mut row = OwnerRow::active(me, spec.version);
        row.move_id = Some(spec.id.clone());
        row.feed = Some(numbers);
        let mut effects = self.owner_effects(ov, &k, Some(&row))?;
        // The counter rises after this entry: the batcher ends the entry
        // here (`Command::cuts_entry`), so no version of it is drawn above.
        effects.push(Effect::CountersRaise {
            kv_version_next: kv_next,
        });
        ov.next_kv_version_after_entry(kv_next);
        self.logged(ov, effects)
    }

    /// [`MoveOp::TakeBack`]: the copy this group kept when it gave the
    /// namespace away is claimed, for the group that has the namespace is
    /// lost. From here on the copy is not deleted and no other move takes the
    /// namespace here. It serves nothing yet: until the take
    /// ([`Planner::plan_take`]), at `spec`'s version, the row names the lost
    /// group, like that of any namespace that arrives.
    ///
    /// The KV counter is to go to this group's clock. The lost group gave out
    /// versions that nobody can tell any more, and a client that holds one of
    /// them must not find it on another value (a conditional write, a lock's
    /// token). No group ever gave out one version a microsecond.
    fn plan_take_back(&self, ov: &mut Overlay, spec: &MoveSpec, undoes: &str) -> Planned {
        use crate::rsm::moving::Here;
        let me = self.me();
        if spec.to != me {
            return Err(refuse("bad_request", "a take-back names another group"));
        }
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        let row = match row {
            // Claimed before, or taken already.
            Some(r)
                if r.move_id.as_deref() == Some(spec.id.as_str())
                    && matches!(r.here(me), Here::Arriving { .. } | Here::Active) =>
            {
                return Ok(Plan::Empty(Outcome::Empty));
            }
            Some(r)
                if r.state == Some(OwnerState::Moved) && r.move_id.as_deref() == Some(undoes) =>
            {
                r
            }
            _ => {
                return Err(refuse(
                    COPY_GONE,
                    format!(
                        "sub-cluster {me} does not have the copy that move {undoes} left here any \
                         more: it was deleted, or the namespace came back since"
                    ),
                ))
            }
        };
        if row.group != spec.from {
            return Err(refuse(
                MOVE_NOT_HERE,
                format!(
                    "the namespace went on from sub-cluster {} to sub-cluster {}: it is not lost \
                     with the first of them",
                    spec.from, row.group
                ),
            ));
        }
        if row.cleaning {
            return Err(refuse(
                COPY_GONE,
                format!(
                    "the copy that move {undoes} left in sub-cluster {me} is being deleted: what \
                     is left of it is not whole"
                ),
            ));
        }
        if spec.version <= row.version + 1 {
            return Err(refuse(
                "bad_request",
                format!(
                    "a take-back at version {} is not above the copy's, {}",
                    spec.version, row.version
                ),
            ));
        }
        let clock = u64::try_from(self.now_us).unwrap_or(0);
        let claimed = OwnerRow {
            state: Some(OwnerState::Arriving),
            move_id: Some(spec.id.clone()),
            from: Some(spec.from),
            kv_next: Some(row.kv_next.unwrap_or(0).max(ov.next_kv_version).max(clock)),
            undoes: Some(undoes.to_string()),
            ..OwnerRow::active(spec.from, spec.version - 1)
        };
        let effects = self.owner_effects(ov, &spec.key(), Some(&claimed))?;
        self.logged(ov, effects)
    }

    /// Whether `tenant`'s home is here and serves nothing before its directory is
    /// put right: it comes back from a lost group ([`MoveOp::TakeBack`]), or is
    /// held after a restore until a person releases it
    /// ([`MoveOp::RestoredHold`]). Not a home that a running move has frozen:
    /// its directory is right.
    fn home_has_old_directory(&self, ov: &Overlay, tenant: &str) -> Result<bool, Refusal> {
        let (row, _) = self.owner_row(ov, tenant, namespaces::DEFAULT)?;
        Ok(row.is_some_and(|r| r.has_old_directory()))
    }

    /// Whether the row that says where another namespace of `tenant` lives stays
    /// in this group once its copy here is gone: the tenant's home is here, or
    /// is here and does not serve yet. A move of the home does not come to that:
    /// it is refused while such a copy is here
    /// ([`Planner::no_other_moves_here`]). Two other ways bring both together:
    ///
    /// - The home is held after a restore, until a person releases it
    ///   ([`MoveOp::RestoredHold`]): the backup has the copy, and the home moved
    ///   here after it.
    /// - The home is taken back from a lost group ([`MoveOp::TakeBack`]).
    ///
    /// Until 2026-12-23 only a home that served kept the row. When the copy went
    /// while the home was held, the row went with it, and the home, once
    /// released, served the namespace itself, beside its owner.
    fn keeps_placements(&self, ov: &Overlay, tenant: &str) -> Result<bool, Refusal> {
        Ok(self.home_moves_here(ov, tenant)? || self.is_home_here(ov, tenant)?)
    }

    /// The partitions of namespace `k` here, committed.
    fn pids_of(&self, k: &NsKey) -> Result<Vec<u64>, Refusal> {
        let r = self.reads();
        let mut out = Vec::new();
        for q in owner::move_queues_of(r, k).map_err(store_err)? {
            r.scan_queue_partitions(&k.tenant, &q, None, usize::MAX, &mut |p| {
                out.push(p);
                true
            })
            .map_err(store_err)?;
        }
        Ok(out)
    }

    /// The next step of removing a namespace this group does not own: its
    /// partitions by the delete in chunks every partition delete uses, its
    /// other rows a chunk at a time, its queue rows last, once the delete in
    /// chunks took every partition.
    fn drop_next(&self, k: &NsKey, limit: u32) -> Result<DropNext, Refusal> {
        use crate::rsm::store::{keys, Keyspace};
        let r = self.reads();
        let mut pids = Vec::new();
        for p in self.pids_of(k)? {
            // Its mark first, then the partition: the delete in chunks goes on
            // while this reads, and takes a partition's row before its mark.
            // So one that is still there after no mark was seen has none.
            // Until 2026-12-25 only the mark was looked at: a partition the
            // delete finished since it was listed got a new one. The namespace
            // came back with the same partition ids a moment later, and the
            // next pass deleted the partition with its messages.
            if !r.is_garbage(p).map_err(store_err)? && r.has_partition(p).map_err(store_err)? {
                pids.push(p);
            }
        }
        let mut effects = Vec::new();
        if !pids.is_empty() {
            effects.push(Effect::GarbageAdd {
                pids,
                scope: GarbageScope::Queue,
                deleted_at_us: self.now_us,
            });
        }
        let (mut named, mut parts, mut queues) = (false, false, false);
        owner::move_for_each_row(r, k, &[], false, &mut |ks, key, _v| {
            match ks {
                Keyspace::Queues => queues = true,
                Keyspace::Partitions => parts = true,
                Keyspace::Cursors | Keyspace::Dedup | Keyspace::Txns | Keyspace::StreamsState => {}
                Keyspace::Counters
                    if key.first() == Some(&(keys::CounterScope::Partition as u8)) => {}
                _ => named = true,
            }
            true
        })
        .map_err(store_err)?;
        let drop = Effect::MoveDrop {
            tenant: k.tenant.clone(),
            namespace: k.namespace.clone(),
            limit: limit.max(1),
        };
        if named || !effects.is_empty() {
            if named {
                effects.push(drop);
            }
            return Ok(DropNext::Effects(effects));
        }
        if parts {
            return Ok(DropNext::Wait);
        }
        if queues {
            return Ok(DropNext::Effects(vec![drop]));
        }
        Ok(DropNext::Done)
    }

    fn plan_drop_arrived(&self, ov: &mut Overlay, spec: &MoveSpec, limit: u32) -> Planned {
        let k = spec.key();
        let (row, committed) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        // Never a copy that is taken back ([`Planner::plan_take_back`]).
        let ours = row.filter(|r| {
            r.state == Some(OwnerState::Arriving)
                && r.move_id.as_deref() == Some(spec.id.as_str())
                && r.undoes.is_none()
        });
        let Some(row) = ours else {
            return Ok(Plan::Empty(Outcome::Empty));
        };
        // The copy takes nothing more from here on. An import planned before
        // this may still be on its way, and what is left to drop is read from
        // what is committed: the row goes once its close is, for every import
        // is by then (2026-12-23: rows landed after it, of a namespace that
        // was not here, and the group refused it for good).
        //
        // And nobody takes it from here on, whatever its source says
        // ([`Planner::plan_take`]): what is left of it is not whole. The
        // source may be a lost sub-cluster that comes back with its last word,
        // "given away", when its namespace was taken back elsewhere since.
        let mut close = Vec::new();
        if !row.closed || !row.cleaning {
            let closed = OwnerRow {
                closed: true,
                cleaning: true,
                ..row
            };
            close = self.owner_put(ov, &k, Some(&closed))?;
        } else if spec.namespace.is_empty() {
            // What the home said of the tenant's other namespaces goes before
            // the rows. One that left for elsewhere while the home was copied
            // has rows here, which are the home's to drop only once no row
            // places it (2026-12-23: they stayed, and neither the home nor the
            // namespace could come here again).
            match self.delete_foreign_home_catalog(ov, &spec.tenant)? {
                None => {}
                Some(gone) if gone.is_empty() => return Err(cleanup_waits()),
                Some(gone) => return Ok(Plan::logged(gone, Outcome::Empty)),
            }
        }
        match self.drop_next(&k, limit)? {
            DropNext::Effects(effects) => {
                close.extend(effects);
                self.logged(ov, close)
            }
            _ if !close.is_empty() => self.logged(ov, close),
            DropNext::Wait => Err(cleanup_waits()),
            DropNext::Done if !committed => Err(cleanup_waits()),
            DropNext::Done => {
                // Nothing left of it here: the row goes back to what it was
                // before the move. In the tenant's default group that is the
                // placement naming the source; anywhere else, no row.
                let keep_back = if spec.namespace.is_empty() {
                    self.is_home(&spec.tenant)
                } else {
                    self.keeps_placements(ov, &spec.tenant)?
                };
                let back =
                    keep_back.then(|| OwnerRow::active(spec.from, spec.version.saturating_sub(1)));
                let effects = self.owner_effects(ov, &k, back.as_ref())?;
                self.logged(ov, effects)
            }
        }
    }

    // --------------------------------------------------------------- source

    fn plan_freeze(&self, ov: &mut Overlay, spec: &MoveSpec, deadline_us: i64) -> Planned {
        let me = self.me();
        if spec.from != me {
            return Err(refuse("bad_request", "freeze names another group"));
        }
        let k = spec.key();
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        let version = match row.as_ref().map(|r| (r.here(me), r)) {
            Some((crate::rsm::moving::Here::Frozen { .. }, r)) => {
                if r.move_id.as_deref() == Some(spec.id.as_str()) {
                    return Ok(Plan::Empty(Outcome::Empty));
                }
                return Err(refuse(MOVE_RUNNING, "another move holds this namespace"));
            }
            // Under this move's id: called off here by a release that left
            // the version as it was.
            Some((crate::rsm::moving::Here::Active, r))
                if r.move_id.as_deref() == Some(spec.id.as_str()) =>
            {
                return Err(refuse(MOVE_NOT_HERE, "the move was called off"))
            }
            Some((crate::rsm::moving::Here::Active, r)) => r.version,
            None if self.is_home_here(ov, &spec.tenant)? => 1,
            _ => {
                return Err(refuse(
                    MOVE_NOT_HERE,
                    "the namespace is not active here: there is nothing to give away",
                ))
            }
        };
        if spec.version <= version {
            return Err(refuse(
                MOVE_NOT_HERE,
                format!(
                    "the move takes the namespace at version {}, and it is at {version} here: \
                     the move was called off, another one went first, or a namespace was placed \
                     in this sub-cluster since it started; start the move again if it is still \
                     wanted",
                    spec.version
                ),
            ));
        }
        if spec.namespace.is_empty() {
            self.no_other_moves_here(ov, &spec.tenant)?;
        }
        // A part of a step across namespaces finishes into its namespaces:
        // frozen with one open, its finish would write into a namespace that
        // no longer takes writes (apply's backstop stops every member on it).
        // So the freeze waits for none, and new parts wait for the freeze.
        let open = if spec.namespace.is_empty() {
            self.open_home_parts(ov, &spec.tenant)?
        } else {
            self.open_parts(ov, &spec.tenant, &spec.namespace)?
        };
        if open > 0 {
            self.cfg.owners.seal(k.clone(), self.now_us + SEAL_US);
            return Err(refuse(
                STEPS_OPEN,
                format!(
                    "{open} steps across namespaces are open on namespace {:?}: the freeze waits \
                     for them to finish, and new ones wait for the freeze",
                    spec.namespace
                ),
            ));
        }
        let saved = ov.save();
        let res = (|| -> Planned {
            let mut effects = if spec.namespace.is_empty() {
                self.assign_pinned_queues(ov, &spec.tenant)?
            } else {
                Vec::new()
            };
            let row = OwnerRow {
                state: Some(OwnerState::Frozen),
                move_id: Some(spec.id.clone()),
                to: Some(spec.to),
                deadline_us: Some(deadline_us),
                ..OwnerRow::active(me, version)
            };
            let owner = self.owner_effects(ov, &k, Some(&row))?;
            self.fold(ov, &owner)?;
            effects.extend(owner);
            Ok(Plan::logged(effects, Outcome::Empty))
        })();
        match res {
            Ok(plan) => {
                ov.commit(saved);
                Ok(plan)
            }
            Err(e) => {
                ov.restore(saved);
                Err(e)
            }
        }
    }

    /// The owner row of a frozen namespace, for move `spec`.
    fn frozen(&self, ov: &Overlay, spec: &MoveSpec) -> Result<Option<OwnerRow>, Refusal> {
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        Ok(row.filter(|r| {
            r.state == Some(OwnerState::Frozen) && r.move_id.as_deref() == Some(spec.id.as_str())
        }))
    }

    fn plan_give_away(&self, ov: &mut Overlay, spec: &MoveSpec) -> Planned {
        let k = spec.key();
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        if let Some(r) = &row {
            if r.state == Some(OwnerState::Moved) && r.move_id.as_deref() == Some(spec.id.as_str())
            {
                return Ok(Plan::Empty(Outcome::Empty));
            }
        }
        let Some(frozen) = self.frozen(ov, spec)? else {
            return Err(refuse(
                MOVE_NOT_HERE,
                "the namespace is not frozen for this move (called off, or past its deadline)",
            ));
        };
        if frozen.deadline_us.is_some_and(|d| self.now_us >= d) {
            return Err(refuse(
                "move_deadline",
                "the freeze passed its deadline: the move is off",
            ));
        }
        let feed = self.feed_numbers(ov, &k)?;
        let mut position =
            feed.start + self.reads().applied_index().map_err(store_err)? + FEED_MARGIN;
        if !spec.namespace.is_empty() {
            // The target's positions begin after this one. Those of a home stay
            // the numbers of log entries, below every floor.
            position = position.max(namespaces::feed_floor(spec.to) - 1);
        }
        let saved = ov.save();
        let res = (|| -> Planned {
            let mut effects = self.assign_home_queues(ov, &k)?;
            let row = OwnerRow {
                group: spec.to,
                version: spec.version,
                state: Some(OwnerState::Moved),
                move_id: Some(spec.id.clone()),
                kv_next: Some(ov.next_kv_version),
                feed: Some(FeedNumbers {
                    end: Some(FeedEnd {
                        position,
                        at_us: self.now_us,
                    }),
                    ..feed
                }),
                keep_until_us: Some(
                    self.now_us
                        .saturating_add((crate::rsm::moving::keep_seconds() as i64) * 1_000_000),
                ),
                ..OwnerRow::active(spec.to, spec.version)
            };
            let owner = self.owner_effects(ov, &k, Some(&row))?;
            self.fold(ov, &owner)?;
            effects.extend(owner);
            let unindex = Effect::MoveUnindex {
                tenant: spec.tenant.clone(),
                namespace: spec.namespace.clone(),
            };
            self.fold(ov, std::slice::from_ref(&unindex))?;
            effects.push(unindex);
            Ok(Plan::logged(effects, Outcome::Empty))
        })();
        match res {
            Ok(plan) => {
                ov.commit(saved);
                Ok(plan)
            }
            Err(e) => {
                ov.restore(saved);
                Err(e)
            }
        }
    }

    /// Rule 4: this group was restored from before move `spec` gave the
    /// namespace away. It is the target's: the row says so, and the stale
    /// rows leave the indexes the sweeps walk, as at a give-away.
    fn plan_restored_away(&self, ov: &mut Overlay, spec: &MoveSpec) -> Planned {
        let k = spec.key();
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        if row.as_ref().is_some_and(|r| {
            r.state == Some(OwnerState::Moved) && r.move_id.as_deref() == Some(spec.id.as_str())
        }) {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let saved = ov.save();
        let res = (|| -> Planned {
            let mut effects = self.assign_home_queues(ov, &k)?;
            let moved = OwnerRow {
                state: Some(OwnerState::Moved),
                move_id: Some(spec.id.clone()),
                keep_until_us: Some(self.now_us),
                ..OwnerRow::active(spec.to, row.map_or(1, |r| r.version).max(spec.version))
            };
            let owner = self.owner_effects(ov, &k, Some(&moved))?;
            self.fold(ov, &owner)?;
            effects.extend(owner);
            let unindex = Effect::MoveUnindex {
                tenant: spec.tenant.clone(),
                namespace: spec.namespace.clone(),
            };
            self.fold(ov, std::slice::from_ref(&unindex))?;
            effects.push(unindex);
            Ok(Plan::logged(effects, Outcome::Empty))
        })();
        match res {
            Ok(plan) => {
                ov.commit(saved);
                Ok(plan)
            }
            Err(e) => {
                ov.restore(saved);
                Err(e)
            }
        }
    }

    /// Rule 4: this group was restored from before move `spec` brought the
    /// namespace here. Frozen with no deadline, under the move's id: no
    /// write, no read, no timer, until a thaw of that id.
    fn plan_restored_hold(&self, ov: &mut Overlay, spec: &MoveSpec) -> Planned {
        let k = spec.key();
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        if row.as_ref().is_some_and(|r| {
            r.state == Some(OwnerState::Frozen) && r.move_id.as_deref() == Some(spec.id.as_str())
        }) {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let frozen = OwnerRow {
            state: Some(OwnerState::Frozen),
            move_id: Some(spec.id.clone()),
            ..OwnerRow::active(self.me(), row.as_ref().map_or(1, |r| r.version))
        };
        let effects = self.owner_effects(ov, &k, Some(&frozen))?;
        self.logged(ov, effects)
    }

    /// [`MoveOp::RestoredHere`]: a namespace that was placed in this group
    /// after its backup gets its row again. Without one it is a part of the
    /// tenant's home as the backup has it: when that home has left since, what
    /// is here of the namespace goes with the home's stale rows
    /// ([`Planner::plan_restored_away`]). And when the home was never here,
    /// this group sends the calls for the namespace back to it, for good.
    ///
    /// The feed goes on by the numbers it had. What was active here had them in
    /// its row, and a part of the home that got a row of its own took the home's
    /// (its version is above a placement's, 1). What was placed here since
    /// began at this group's floor ([`namespaces::acceptance_row`]). A placement
    /// of version 1 can have been in the home too, before that moved away: the
    /// positions of its readers are below the floor then, and refused.
    ///
    /// Taken only while this group is held. Once it serves, its own rows say
    /// what lives here, and what a check has read before is old. The row of a
    /// move stays as it is: the check judges the moves after this.
    fn plan_restored_here(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        placed: &[(String, u64)],
    ) -> Planned {
        if !self.cfg.owners.held() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let me = self.me();
        let home = self.is_home_here(ov, tenant)?;
        let mut ops: Vec<KvOp> = Vec::new();
        let mut back: Vec<&str> = Vec::new();
        for (ns, version) in placed {
            let (row, _) = self.owner_row(ov, tenant, ns)?;
            let had = match row {
                Some(r) if r.guarded() || r.version >= *version => continue,
                Some(r) => r.here(me) == crate::rsm::moving::Here::Active,
                None => home && *version > 1,
            };
            let row = OwnerRow {
                feed: match had {
                    true => self.feed_kept(ov, &NsKey::new(tenant, ns))?,
                    false => Some(FeedNumbers {
                        start: namespaces::feed_floor(me),
                        ..Default::default()
                    }),
                },
                ..OwnerRow::active(me, *version)
            };
            ops.push(KvOp::Put {
                ns: CATALOG_KV_NS.to_string(),
                key: namespaces::namespace_key(ns),
                value: serde_json::to_vec(&row.to_json()).expect("json"),
                expiry: KvExpiry::Forever,
                expect: None,
                required: false,
                if_absent: false,
            });
            back.push(ns);
        }
        if ops.is_empty() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        tracing::warn!(
            target: "rsm",
            tenant,
            namespaces = back.len(),
            first = ?&back[..back.len().min(5)],
            "restore: the tenant's directory places namespaces here that this sub-cluster's \
             backup does not know; they live here, with what the backup has of them"
        );
        let plan = self.plan_kv_writes(ov, tenant, &ops)?;
        self.logged(ov, plan.effects)
    }

    /// The move is off, for good: the namespace is active here, at the version
    /// the move would have given it. Each move takes the version after its
    /// source's, so this one's is used up: its freeze is refused from here on
    /// however late it comes ([`Planner::plan_freeze`]), and its give-away
    /// with it. That is what lets the target drop its copy (`mover::says`).
    /// A move that never froze the namespace is called off the same way.
    /// `past_deadline`: only once the freeze's deadline has passed.
    fn plan_thaw(&self, ov: &mut Overlay, spec: &MoveSpec, past_deadline: bool) -> Planned {
        let me = self.me();
        let k = spec.key();
        if let Some(frozen) = self.frozen(ov, spec)? {
            if past_deadline && frozen.deadline_us.is_some_and(|d| self.now_us < d) {
                return Ok(Plan::Empty(Outcome::Empty));
            }
            let mut row = OwnerRow::active(me, spec.version.max(frozen.version + 1));
            row.move_id = frozen.move_id.clone();
            let effects = self.owner_effects(ov, &k, Some(&row))?;
            return self.logged(ov, effects);
        }
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        let row = match row {
            Some(r) if r.here(me) == crate::rsm::moving::Here::Active => r,
            None if self.is_home_here(ov, &spec.tenant)? => OwnerRow::active(me, 1),
            // Not active here: this move can freeze nothing.
            _ => return Ok(Plan::Empty(Outcome::Empty)),
        };
        if past_deadline || row.version >= spec.version {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let used = OwnerRow {
            version: spec.version,
            ..row
        };
        let effects = self.owner_put(ov, &k, Some(&used))?;
        self.logged(ov, effects)
    }

    fn plan_cleanup(&self, ov: &mut Overlay, spec: &MoveSpec, limit: u32) -> Planned {
        let k = spec.key();
        let (row, _) = self.owner_row(ov, &spec.tenant, &spec.namespace)?;
        // The copy that this move left behind, and no later one's.
        let moved = row.as_ref().is_some_and(|r| {
            r.state == Some(OwnerState::Moved)
                && r.group != self.me()
                && r.move_id.as_deref() == Some(spec.id.as_str())
        });
        if !moved {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let saved = ov.save();
        let res = (|| -> Planned {
            // The copy's queues are in the tenant's directory since the
            // give-away wrote them there, and their group keeps the list from
            // then on. Until 2026-12-23 each step of the cleanup wrote them
            // again, from the copy: a queue deleted since the give-away was
            // back in the list, and calls for it went where it no longer is.
            match self.drop_next(&k, limit)? {
                DropNext::Effects(effects) => {
                    // The row says so with the first chunk: a copy that lacks
                    // something is not taken back ([`Planner::plan_take_back`]).
                    let mut all: Vec<Effect> = Vec::new();
                    if let Some(whole) = row.filter(|r| !r.cleaning) {
                        let cleaning = OwnerRow {
                            cleaning: true,
                            ..whole
                        };
                        all = self.owner_put(ov, &k, Some(&cleaning))?;
                        self.fold(ov, &all)?;
                    }
                    self.fold(ov, &effects)?;
                    all.extend(effects);
                    Ok(Plan::logged(all, Outcome::Empty))
                }
                DropNext::Wait => Err(cleanup_waits()),
                DropNext::Done => {
                    let mut prefix: Vec<Effect> = Vec::new();
                    // Nothing kept any more: the row stays as a placement that
                    // names the new owner (routers learn from it), the flag goes.
                    // The KV counter stays with it, for a target that was down
                    // all the keep time and takes the namespace only now.
                    if spec.namespace.is_empty() {
                        let cat_del = self.delete_foreign_home_catalog(ov, &spec.tenant)?;
                        prefix.extend(cat_del.into_iter().flatten());
                    }
                    let r = row.expect("moved");
                    let mut kept = OwnerRow::active(r.group, r.version);
                    kept.move_id = r.move_id.clone();
                    kept.kv_next = r.kv_next;
                    let keep_row =
                        spec.namespace.is_empty() || self.keeps_placements(ov, &spec.tenant)?;
                    let effects = if keep_row {
                        self.owner_effects(ov, &k, Some(&kept))?
                    } else {
                        // Not the tenant's default group: no placement to keep here.
                        self.owner_effects(ov, &k, None)?
                    };
                    self.fold(ov, &effects)?;
                    prefix.extend(effects);
                    Ok(Plan::logged(prefix, Outcome::Empty))
                }
            }
        })();
        match res {
            Ok(plan) => {
                ov.commit(saved);
                Ok(plan)
            }
            Err(e) => {
                ov.restore(saved);
                Err(e)
            }
        }
    }

    // --------------------------------------------------------- default group

    fn plan_record(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        namespace: &str,
        group: usize,
        version: u64,
    ) -> Planned {
        let serves = self.is_home_here(ov, tenant)?;
        if !serves && !self.home_has_old_directory(ov, tenant)? {
            return Err(refuse(
                "bad_request",
                "the placement is recorded in the tenant's default group",
            ));
        }
        let me = self.me();
        let (row, _) = self.owner_row(ov, tenant, namespace)?;
        if row.as_ref().is_some_and(|r| r.version >= version) || group == me {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let k = NsKey::new(tenant, namespace);
        let effects = match row {
            // The namespace moved on while this group keeps the copy of the
            // move that took it from here: the row names its new owner, and
            // stays the kept copy's. Left as it was (2026-12-22), it named
            // the group in between for good, and clients went there.
            Some(r) if r.state == Some(OwnerState::Moved) => {
                let on = OwnerRow {
                    group,
                    version,
                    ..r
                };
                self.owner_put(ov, &k, Some(&on))?
            }
            // This group takes part in a move of it: the move's own commands
            // keep its row.
            Some(r) if r.guarded() => return Ok(Plan::Empty(Outcome::Empty)),
            // The home does not serve yet. What it has of a namespace without a
            // row is from the time when that was a part of it, and goes as after
            // a move. Beside a plain row it would stay: its timers would fire
            // here, and lists would have its queues twice.
            None if !serves && !matches!(self.drop_next(&k, 1)?, DropNext::Done) => {
                let left = MoveSpec {
                    id: "stale-part-of-the-home".to_string(),
                    tenant: tenant.to_string(),
                    namespace: namespace.to_string(),
                    from: me,
                    to: group,
                    version,
                };
                return self.plan_restored_away(ov, &left);
            }
            _ => self.owner_effects(ov, &k, Some(&OwnerRow::active(group, version)))?,
        };
        self.logged(ov, effects)
    }

    /// [`MoveOp::Directory`]: rows of this home's directory, corrected by what
    /// the groups of these namespaces say. Taken only while this group is held
    /// after a restore, or while the home does not serve yet
    /// ([`Planner::home_has_old_directory`]): a home that serves keeps its
    /// directory itself, and what was read before it did is old.
    fn plan_directory(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        set: &[(String, String)],
        gone: &[(String, u64)],
    ) -> Planned {
        let restored = self.cfg.owners.held() && self.is_home_here(ov, tenant)?;
        if !restored && !self.home_has_old_directory(ov, tenant)? {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let mut keys = set
            .iter()
            .map(|(key, _)| key)
            .chain(gone.iter().map(|(key, _)| key));
        if let Some(key) = keys.find(|key| !crate::rsm::moving::is_name(key)) {
            return Err(refuse(
                "bad_request",
                format!(
                    "{key:?} is not the key of a queue, of an ephemeral declaration or of an alias"
                ),
            ));
        }
        let mut ops: Vec<KvOp> = Vec::with_capacity(set.len() + gone.len());
        let mut covered: Vec<&str> = Vec::new();
        for (key, ns) in set {
            let (row, _) = self.catalog_row_pub(ov, tenant, key)?;
            let named = row.as_ref().and_then(namespaces::QueueRow::from_json);
            if named.is_some_and(|row| row.namespace == *ns) {
                continue;
            }
            if let Some(queue) = key.strip_prefix("q/") {
                let here = self.queue_cfg(ov, tenant, queue)?;
                if here.is_some_and(|cfg| owner::namespace_of_config(&cfg) != ns.as_str()) {
                    covered.push(queue);
                }
            }
            let row = namespaces::QueueRow {
                namespace: ns.clone(),
            };
            ops.push(KvOp::Put {
                ns: CATALOG_KV_NS.to_string(),
                key: key.clone(),
                value: serde_json::to_vec(&row.to_json()).expect("json"),
                expiry: KvExpiry::Forever,
                expect: None,
                required: false,
                if_absent: false,
            });
        }
        ops.extend(gone.iter().map(|(key, version)| KvOp::Delete {
            ns: CATALOG_KV_NS.to_string(),
            key: key.clone(),
            expect: Some(*version),
            required: false,
        }));
        // A queue is made in another group only while the home has none of its
        // name: the one here was deleted after the backup.
        if !covered.is_empty() {
            tracing::warn!(
                target: "rsm",
                tenant,
                queues = covered.len(),
                first = ?&covered[..covered.len().min(5)],
                "restore: queues of this sub-cluster's backup have the names of queues that a \
                 namespace of another sub-cluster has now; calls by name go to those, and these \
                 are no longer reached"
            );
        }
        let plan = self.plan_kv_writes(ov, tenant, &ops)?;
        if plan.effects.is_empty() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        self.logged(ov, plan.effects)
    }

    /// Place namespace `ns` of `tenant` in this group, where it lives as a
    /// part of the tenant's home: from now on it has a row of its own, and a
    /// move of the home leaves it here. One that has a row has its place
    /// already: nothing to write.
    ///
    /// A move that is copying was surveyed before this row: a home's copy
    /// holds what `ns` has, which nothing at its target would count or drop
    /// again, and a move of `ns` itself would take it away. Both must be
    /// called off, and a move takes its namespace at the version after the one
    /// its survey found. So both versions go up with this row, in one entry:
    /// `ns`, at version 1 without a row, is at 2, and the home at its next.
    /// The freeze of a move surveyed before is then refused
    /// ([`Planner::plan_freeze`]), its target drops the copy, and a move
    /// started from now on finds the row.
    pub(crate) fn plan_place_here(&self, ov: &mut Overlay, tenant: &str, ns: &str) -> Planned {
        // The home itself, the empty name, is moved and never placed.
        if !namespaces::valid_name(ns) {
            return Err(refuse(
                "bad_request",
                format!("namespace {ns:?} is not a valid name"),
            ));
        }
        self.guard_owner(ov, tenant, ns)?;
        self.namespace_here(ov, tenant, ns, None)?;
        if self.owner_row(ov, tenant, ns)?.0.is_some() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let me = self.me();
        let home = self
            .owner_row(ov, tenant, namespaces::DEFAULT)?
            .0
            .unwrap_or_else(|| OwnerRow::active(me, 1));
        let home = OwnerRow {
            version: home.version + 1,
            ..home
        };
        let put = |ns: &str, row: &OwnerRow| KvOp::Put {
            ns: CATALOG_KV_NS.to_string(),
            key: namespaces::namespace_key(ns),
            value: serde_json::to_vec(&row.to_json()).expect("json"),
            expiry: KvExpiry::Forever,
            expect: None,
            required: false,
            if_absent: false,
        };
        let ops = [
            // A part of the home until now: its feed keeps the numbers.
            put(
                ns,
                &OwnerRow {
                    feed: home.feed.clone(),
                    ..OwnerRow::active(me, 2)
                },
            ),
            put(namespaces::DEFAULT, &home),
        ];
        let plan = self.plan_kv_writes(ov, tenant, &ops)?;
        self.logged(ov, plan.effects)
    }
}

// ---------------------------------------------------------------------------
// The guard (rule 2)
// ---------------------------------------------------------------------------

impl<R: Reads + ?Sized> Planner<'_, R> {
    /// The guard's list, for the walks of the leader's own steps.
    pub(crate) fn owners(&self) -> &crate::rsm::moving::OwnerStates {
        &self.cfg.owners
    }

    /// Namespace `ns` of `tenant` is active here, or the command is refused:
    /// `unavailable` while it is frozen (the facade sends the command again
    /// until the move ends one way or the other), `wrong_group` naming its
    /// owner once it moved or while it arrives here.
    pub(crate) fn guard_owner(&self, ov: &Overlay, tenant: &str, ns: &str) -> Result<(), Refusal> {
        self.guard_owner_of(ov, tenant, ns, None)
    }

    /// [`Planner::guard_owner`] for a write to queue `queue`: a refusal that
    /// sends it elsewhere names the queue, so a router learns which namespace
    /// it is in (a queue made by a push, or configured while its namespace was
    /// at home, has no row in the catalog that says so).
    fn guard_owner_of(
        &self,
        ov: &Overlay,
        tenant: &str,
        ns: &str,
        queue: Option<&str>,
    ) -> Result<(), Refusal> {
        match self.not_active(ov, tenant, ns, queue)? {
            None => Ok(()),
            Some(refusal) => Err(refusal),
        }
    }

    /// The refusal of a write to namespace `ns` of `tenant`, which is not
    /// active here; `None` when it is. `Err`: the store did not answer, so
    /// nobody knows. The leader's fire step and its KV sweep ask which of the
    /// two it is: they do not read a key again that they passed over because
    /// its namespace is not active here ([`super::due`]).
    pub(super) fn not_active(
        &self,
        ov: &Overlay,
        tenant: &str,
        ns: &str,
        queue: Option<&str>,
    ) -> Result<Option<Refusal>, Refusal> {
        let k = NsKey::new(tenant, ns);
        let home_k = NsKey::new(tenant, "");
        let check_self = self.cfg.owners.might(&k);
        let check_home = !ns.is_empty() && self.cfg.owners.might(&home_k);
        if !check_self && !check_home {
            return Ok(None);
        }
        if self.cfg.owners.held() {
            return Ok(Some(Refusal::retry(
                "unavailable",
                "this sub-cluster was restored or recovered: it serves no namespace until it \
                 has checked the catalog's moves",
            )));
        }
        if self.cfg.owners.unconfirmed(&k) {
            return Ok(Some(waits_for_the_catalog(ns)));
        }
        if check_self {
            let (row, settled) = self.owner_row(ov, tenant, ns)?;
            let version = row.as_ref().map(|r| r.version);
            let wrong = |group: usize| {
                self.refuse_wrong_group_pub(
                    namespaces::WrongGroup {
                        group,
                        namespace: Some(ns.to_string()),
                        queue: queue.map(str::to_string),
                        placed: true,
                        version,
                    },
                    settled,
                )
            };
            match row.map(|r| r.here(self.me())) {
                Some(crate::rsm::moving::Here::Frozen { .. }) => {
                    return Ok(Some(Refusal::retry(
                        "unavailable",
                        format!(
                            "namespace {ns:?} is pausing while it moves to another sub-cluster; \
                             this call runs once the move is done or called off"
                        ),
                    )));
                }
                Some(crate::rsm::moving::Here::Moved { to }) => return Ok(Some(wrong(to))),
                Some(crate::rsm::moving::Here::Arriving { from }) => return Ok(Some(wrong(from))),
                _ => {}
            }
        }
        if check_home {
            let (ns_row, _) = self.owner_row(ov, tenant, ns)?;
            if ns_row.is_none() {
                let (hrow, hsettled) = self.owner_row(ov, tenant, "")?;
                let version = hrow.as_ref().map(|r| r.version);
                let wrong = |group: usize| {
                    self.refuse_wrong_group_pub(
                        namespaces::WrongGroup {
                            group,
                            namespace: Some(String::new()),
                            queue: queue.map(str::to_string),
                            placed: true,
                            version,
                        },
                        hsettled,
                    )
                };
                match hrow.map(|r| r.here(self.me())) {
                    Some(crate::rsm::moving::Here::Frozen { .. }) => {
                        return Ok(Some(Refusal::retry(
                            "unavailable",
                            format!(
                                "tenant {tenant:?}'s home is pausing while it moves to another \
                                 sub-cluster; this call runs once the move is done or called off"
                            ),
                        )));
                    }
                    Some(crate::rsm::moving::Here::Moved { to }) => return Ok(Some(wrong(to))),
                    Some(crate::rsm::moving::Here::Arriving { from }) => {
                        return Ok(Some(wrong(from)))
                    }
                    _ => {}
                }
            }
        }
        Ok(None)
    }

    /// The label a first contact may stamp on a queue it makes: its name's,
    /// unless that namespace is not active here (a queue's label is its
    /// namespace, and a first contact never makes a queue of a namespace that
    /// is not here, `crate::rsm::owner`).
    pub(crate) fn first_contact_label(
        &self,
        ov: &Overlay,
        tenant: &str,
        label: Option<&str>,
    ) -> Result<Option<String>, Refusal> {
        let Some(l) = label.filter(|l| !l.is_empty()) else {
            return Ok(label.map(str::to_string));
        };
        if self.cfg.owners.might(&NsKey::new(tenant, l)) && self.guard_owner(ov, tenant, l).is_err()
        {
            return Ok(None);
        }
        // The flags do not list a namespace that lives elsewhere and has no
        // copy here: its row in the directory says so.
        let row = self.owner_row(ov, tenant, l)?.0;
        let home = self.owner_row(ov, tenant, namespaces::DEFAULT)?.0;
        if super::catalog::label_not_here(row.as_ref(), home.as_ref(), self.me()) {
            return Ok(None);
        }
        Ok(Some(l.to_string()))
    }

    /// The guard for a write to queue `queue`; `create` is the configuration a
    /// first contact would make it with.
    pub(crate) fn guard_queue(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
        create: Option<&crate::rsm::effect::QueueConfig>,
    ) -> Result<(), Refusal> {
        if !self.cfg.owners.might_tenant(tenant) {
            return Ok(());
        }
        let ns = self.queue_namespace(ov, tenant, queue, create)?;
        self.guard_owner_of(ov, tenant, &ns, Some(queue))
    }

    /// The namespace a write to queue `queue` lands in (`""`: the tenant's
    /// default); `create` is the configuration a first contact would make it
    /// with. Falls back to the tenant's catalog row (`q/<queue>`) when the
    /// queue's own row is absent (e.g. after `MoveOp::Cleanup` on home, or
    /// before `MoveOp::Import` lands on a move back home).
    pub(crate) fn queue_namespace(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
        create: Option<&crate::rsm::effect::QueueConfig>,
    ) -> Result<String, Refusal> {
        Ok(match self.queue_cfg(ov, tenant, queue)? {
            Some(cfg) => owner::namespace_of_config(&cfg).to_string(),
            None => match self.queue_row(ov, tenant, queue)?.0 {
                Some(ns) => ns,
                None => self
                    .first_contact_label(ov, tenant, create.and_then(|c| c.namespace.as_deref()))?
                    .unwrap_or_default(),
            },
        })
    }

    /// The guard of a transaction: every namespace it writes is active here.
    /// A plain one's ([`crate::rsm::batcher::Command::guard`]) and a step's
    /// part at its prepare (`planner/cross.rs`).
    pub(crate) fn guard_txn(
        &self,
        ov: &Overlay,
        t: &super::txn::TxnCommand,
    ) -> Result<(), Refusal> {
        for c in &t.pushes {
            self.guard_queue(ov, &c.tenant, &c.queue, Some(&c.create_cfg))?;
        }
        for a in &t.acks {
            self.guard_queue(ov, &a.tenant, &a.queue, None)?;
        }
        for a in &t.positional_acks {
            self.guard_queue(ov, &a.tenant, &a.queue, None)?;
        }
        for op in &t.kv {
            self.guard_kv(ov, &t.tenant, op.ns(), op.first_key())?;
        }
        for op in &t.timers {
            self.guard_queue(ov, &t.tenant, op.queue(), None)?;
        }
        // The positions the engine left to the planner: on partitions that
        // do not exist yet, which their write makes.
        for p in &t.positions {
            self.guard_queue(ov, &t.tenant, &p.queue, None)?;
        }
        self.guard_effects(ov, &t.extra_effects)
    }

    /// Sum of open cross-step parts across `""` and all unplaced namespaces of
    /// `tenant` (used when freezing a tenant home move).
    fn open_home_parts(&self, ov: &Overlay, tenant: &str) -> Result<u64, Refusal> {
        let placed = owner::placed_namespaces(self.reads(), tenant).map_err(store_err)?;
        let mut names: std::collections::HashSet<String> = std::collections::HashSet::new();
        names.insert(String::new());
        let mut flight: std::collections::HashMap<String, Option<crate::rsm::store::rows::KvRow>> =
            std::collections::HashMap::new();
        if ov.tenant_kv_in_flight(tenant, namespaces::CROSS_KV_NS, &mut flight) {
            return Err(Refusal::retry(
                "unavailable",
                "a purge of this tenant is in flight; retry",
            ));
        }
        for k in flight.keys() {
            if let Some(ns) = k.strip_prefix("o/") {
                if owner::is_unplaced(&placed, ns) {
                    names.insert(ns.to_string());
                }
            }
        }
        self.reads()
            .scan_kv(
                tenant,
                namespaces::CROSS_KV_NS,
                "o/",
                None,
                usize::MAX,
                &mut |k, _| {
                    if let Some(ns) = k.strip_prefix("o/") {
                        if owner::is_unplaced(&placed, ns) {
                            names.insert(ns.to_string());
                        }
                    }
                    true
                },
            )
            .map_err(store_err)?;
        let mut total = 0u64;
        for ns in names {
            total = total.saturating_add(self.open_parts(ov, tenant, &ns)?);
        }
        Ok(total)
    }

    /// The parts of steps across namespaces open on namespace `ns` of
    /// `tenant` in this group ([`namespaces::cross_open_key`]).
    pub(crate) fn open_parts(&self, ov: &Overlay, tenant: &str, ns: &str) -> Result<u64, Refusal> {
        Ok(self
            .kv_row(
                ov,
                tenant,
                namespaces::CROSS_KV_NS,
                &namespaces::cross_open_key(ns),
            )?
            .filter(|r| r.live(self.now_us))
            .and_then(|r| serde_json::from_slice::<serde_json::Value>(&r.value).ok())
            .and_then(|v| v.as_u64())
            .unwrap_or(0))
    }

    /// The guard for a KV op of KV namespace `kv_ns`.
    pub(crate) fn guard_kv(
        &self,
        ov: &Overlay,
        tenant: &str,
        kv_ns: &str,
        key: Option<&str>,
    ) -> Result<(), Refusal> {
        if !self.cfg.owners.might_tenant(tenant) {
            return Ok(());
        }
        if kv_ns == CATALOG_KV_NS || kv_ns == namespaces::CROSS_KV_NS {
            return Ok(());
        }
        let ns = self.kv_namespace_pub(ov, tenant, kv_ns, key)?;
        self.guard_owner(ov, tenant, &ns)
    }

    /// The guard for a write to partition `pid`.
    pub(crate) fn guard_pid(&self, ov: &Overlay, pid: u64) -> Result<(), Refusal> {
        if !self.cfg.owners.any() {
            return Ok(());
        }
        match self.reads().partition(pid).map_err(store_err)? {
            Some(p) => self.guard_queue(ov, &p.tenant, &p.queue, None),
            None => Ok(()),
        }
    }

    /// [`owner::OwnerReads`] over the planner's overlay first, then committed
    /// state: an in-flight queue create/relabel, partition create, or alias is
    /// seen by [`owner::effect_owners`] as the rest of the planner sees it.
    pub(crate) fn owner_reads<'p>(&'p self, ov: &'p Overlay) -> PlannerOwner<'p, R> {
        PlannerOwner { planner: self, ov }
    }

    /// The guard for explicit effects (an `Effects` command: the consumption
    /// engine's checkpoints, a seek, the admin routes).
    pub(crate) fn guard_effects(&self, ov: &Overlay, effects: &[Effect]) -> Result<(), Refusal> {
        if !self.cfg.owners.any() {
            return Ok(());
        }
        let reads = self.owner_reads(ov);
        let mut owners = Vec::new();
        for e in effects {
            owners.clear();
            owner::effect_owners(e, &reads, &mut owners);
            for o in &owners {
                match o {
                    owner::Owner::Namespace(k) => self.guard_owner(ov, &k.tenant, &k.namespace)?,
                    owner::Owner::Tenant(t) => {
                        for k in self.cfg.owners.might_keys_of_tenant(t) {
                            self.guard_owner(ov, &k.tenant, &k.namespace)?;
                        }
                    }
                    owner::Owner::Group | owner::Owner::Node => {}
                }
            }
        }
        Ok(())
    }
    /// Pre-propose backstop of the namespace guard (PLAN_GROUPS_AND_MOVES.md,
    /// rule 2): judge every effect `effects` of a planned command against the
    /// state right before it (`saved` layered over `ov.base()` and committed,
    /// stepped forward effect by effect as apply will see it), using the same
    /// rule as apply's backstop (`apply::backstop_judge_with`).
    ///
    /// Catches any guard gap BEFORE an entry enters the Raft log so a missed
    /// path refuses the command instead of halting every member at apply.
    pub(crate) fn pre_propose_backstop(
        &self,
        ov: &Overlay,
        saved: &super::Saved,
        effects: &[Effect],
    ) -> Option<String> {
        if !self.cfg.owners.any() || effects.is_empty() {
            return None;
        }
        let kv_saved =
            |tenant: &str, ns: &str, key: &str| -> Option<crate::rsm::store::rows::KvRow> {
                match ov.kv_lookup_saved(saved, tenant, ns, key) {
                    super::Layered::Found(v) => v.clone(),
                    super::Layered::Masked => None,
                    super::Layered::Absent => self.reads().kv(tenant, ns, key).ok().flatten(),
                }
            };
        let state_of = |k: &NsKey| -> Option<OwnerState> {
            if !self.cfg.owners.might(k) {
                return None;
            }
            let row = kv_saved(
                &k.tenant,
                CATALOG_KV_NS,
                &namespaces::namespace_key(&k.namespace),
            )
            .and_then(|r| serde_json::from_slice::<serde_json::Value>(&r.value).ok())
            .and_then(|v| OwnerRow::from_json(&v));
            row.and_then(|r| r.guarded().then_some(r.state).flatten())
        };
        let of_tenant = |tenant: &str| -> Vec<(NsKey, OwnerState)> {
            self.cfg
                .owners
                .might_keys_of_tenant(tenant)
                .into_iter()
                .filter_map(|k| state_of(&k).map(|st| (k, st)))
                .collect()
        };
        let mut step_queues: std::collections::HashMap<(String, String), Option<Option<String>>> =
            std::collections::HashMap::new();
        let mut step_parts: std::collections::HashMap<crate::rsm::effect::Pid, (String, String)> =
            std::collections::HashMap::new();
        let mut step_ephs: std::collections::HashMap<(String, String), Option<String>> =
            std::collections::HashMap::new();
        for e in effects {
            let reads = PreProposeOwner {
                planner: self,
                ov,
                saved,
                step_queues: &step_queues,
                step_parts: &step_parts,
                step_ephs: &step_ephs,
            };
            if let Some(detail) =
                crate::rsm::apply::backstop_judge_with(&reads, e, &state_of, &of_tenant)
            {
                return Some(detail);
            }
            match e {
                Effect::QueueUpsert { tenant, queue, cfg } => {
                    step_queues
                        .insert((tenant.clone(), queue.clone()), Some(cfg.namespace.clone()));
                }
                Effect::QueueDelete { tenant, queue } => {
                    step_queues.insert((tenant.clone(), queue.clone()), None);
                }
                Effect::PartitionCreate {
                    pid, tenant, queue, ..
                } => {
                    step_parts.insert(*pid, (tenant.clone(), queue.clone()));
                }
                Effect::EphemeralConfigSet {
                    tenant,
                    queue,
                    options,
                    ..
                } => {
                    step_ephs.insert(
                        (tenant.clone(), queue.clone()),
                        Some(owner::namespace_of_eph_options(options)),
                    );
                }
                Effect::EphemeralConfigDelete { tenant, queue } => {
                    step_ephs.insert((tenant.clone(), queue.clone()), None);
                }
                // The records after an import's rows are judged by them.
                Effect::ImportRows { rows } => {
                    for row in rows {
                        match owner::imported_name(row) {
                            Some(owner::ImportedName::Queue(t, q, label)) => {
                                step_queues.insert((t, q), label);
                            }
                            Some(owner::ImportedName::Partition(pid, Some(tq))) => {
                                step_parts.insert(pid, tq);
                            }
                            // No records come with a row that goes
                            // (`plan_import`).
                            Some(owner::ImportedName::Partition(_, None)) | None => {}
                        }
                    }
                }
                // They change no owner a later effect is judged by. A move's
                // other commands do, and are not judged here
                // (`Command::plan`).
                Effect::Noop
                | Effect::GroupUpsert { .. }
                | Effect::GroupDelete { .. }
                | Effect::PartitionDelete { .. }
                | Effect::Append { .. }
                | Effect::CursorSet { .. }
                | Effect::CursorDelete { .. }
                | Effect::DlqInsert { .. }
                | Effect::DlqDelete { .. }
                | Effect::Watermark { .. }
                | Effect::KvPut { .. }
                | Effect::KvDelete { .. }
                | Effect::TimerUpsert { .. }
                | Effect::TimerDelete { .. }
                | Effect::TimerBackoff { .. }
                | Effect::StreamsQueryUpsert { .. }
                | Effect::StreamsStatePut { .. }
                | Effect::StreamsStateDelete { .. }
                | Effect::TraceAppend { .. }
                | Effect::TraceExpire { .. }
                | Effect::FlagSet { .. }
                | Effect::QuotaSet { .. }
                | Effect::GarbageAdd { .. }
                | Effect::DeleteChunk { .. }
                | Effect::RequestIdsExpire { .. }
                | Effect::ClusterVersionSet { .. }
                | Effect::MembershipNote { .. }
                | Effect::TenantPurge { .. }
                | Effect::TraceRecord { .. }
                | Effect::TraceTrim { .. }
                | Effect::CountersRaise { .. }
                | Effect::MoveUnindex { .. }
                | Effect::MoveDrop { .. } => {}
            }
        }
        None
    }
}

/// Pre-command [`owner::OwnerReads`] used by [`Planner::pre_propose_backstop`]:
/// effects already checked in this command, then the savepoint `saved` over
/// `ov.base()`, then committed state.
struct PreProposeOwner<'a, R: Reads + ?Sized> {
    planner: &'a Planner<'a, R>,
    ov: &'a Overlay,
    saved: &'a super::Saved,
    step_queues: &'a std::collections::HashMap<(String, String), Option<Option<String>>>,
    step_parts: &'a std::collections::HashMap<crate::rsm::effect::Pid, (String, String)>,
    step_ephs: &'a std::collections::HashMap<(String, String), Option<String>>,
}

impl<R: Reads + ?Sized> PreProposeOwner<'_, R> {
    fn kv_json(&self, tenant: &str, key: &str) -> Option<serde_json::Value> {
        let row = match self
            .ov
            .kv_lookup_saved(self.saved, tenant, CATALOG_KV_NS, key)
        {
            super::Layered::Found(v) => v.clone(),
            super::Layered::Masked => None,
            super::Layered::Absent => self
                .planner
                .reads()
                .kv(tenant, CATALOG_KV_NS, key)
                .ok()
                .flatten(),
        };
        row.and_then(|r| serde_json::from_slice::<serde_json::Value>(&r.value).ok())
    }
}

impl<R: Reads + ?Sized> owner::OwnerReads for PreProposeOwner<'_, R> {
    fn queue_label(&self, tenant: &str, queue: &str) -> Option<Option<String>> {
        if let Some(v) = self
            .step_queues
            .get(&(tenant.to_string(), queue.to_string()))
        {
            return v.clone();
        }
        let cfg = match self.ov.queue_lookup_saved(self.saved, tenant, queue) {
            super::Layered::Found(v) => v.clone(),
            super::Layered::Masked => None,
            super::Layered::Absent => self.planner.reads().queue(tenant, queue).ok().flatten(),
        };
        if let Some(c) = cfg {
            return Some(c.namespace);
        }
        self.kv_json(tenant, &namespaces::queue_key(queue))
            .as_ref()
            .and_then(namespaces::QueueRow::from_json)
            .map(|q| Some(q.namespace))
    }

    fn partition_queue(&self, pid: crate::rsm::effect::Pid) -> Option<(String, String)> {
        if let Some(v) = self.step_parts.get(&pid) {
            return Some(v.clone());
        }
        if let super::Layered::Found(v) = self.ov.imported_part_saved(self.saved, pid) {
            return v.as_ref().map(|(t, q, _)| (t.clone(), q.clone()));
        }
        self.planner.owner_partition_queue(self.ov, pid)
    }

    fn kv_alias(&self, tenant: &str, kv_ns: &str) -> Option<String> {
        self.kv_json(tenant, &namespaces::alias_key(namespaces::ALIAS_KV, kv_ns))
            .and_then(|v| {
                v.get("namespace")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            })
    }

    fn lock_alias(&self, tenant: &str, name: &str) -> Option<String> {
        self.kv_json(tenant, &namespaces::alias_key(namespaces::ALIAS_LOCK, name))
            .and_then(|v| {
                v.get("namespace")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            })
    }

    fn has_placement(&self, tenant: &str, ns: &str) -> bool {
        !ns.is_empty()
            && self
                .kv_json(tenant, &namespaces::namespace_key(ns))
                .is_some()
    }

    fn row_value(&self, ks: crate::rsm::store::Keyspace, key: &[u8]) -> Option<Vec<u8>> {
        self.planner
            .reads()
            .get_raw(ks, key)
            .ok()
            .flatten()
            .map(|v| v.to_vec())
    }

    fn eph_namespace(&self, tenant: &str, queue: &str) -> Option<String> {
        if let Some(v) = self.step_ephs.get(&(tenant.to_string(), queue.to_string())) {
            return v.clone();
        }
        let raw = self.row_value(
            crate::rsm::store::Keyspace::EphConfig,
            &crate::rsm::store::keys::eph_config(tenant, queue),
        )?;
        let row = crate::rsm::store::rows::eph_config_decode(&raw).ok()?;
        Some(owner::namespace_of_eph_options(&row.options))
    }
}

/// Overlay-aware [`owner::OwnerReads`] for the planner.
pub(crate) struct PlannerOwner<'a, R: Reads + ?Sized> {
    planner: &'a Planner<'a, R>,
    ov: &'a Overlay,
}

impl<R: Reads + ?Sized> owner::OwnerReads for PlannerOwner<'_, R> {
    fn queue_label(&self, tenant: &str, queue: &str) -> Option<Option<String>> {
        if let Some(cfg) = self
            .planner
            .queue_cfg(self.ov, tenant, queue)
            .ok()
            .flatten()
        {
            return Some(cfg.namespace);
        }
        self.planner
            .queue_row(self.ov, tenant, queue)
            .ok()
            .and_then(|(ns, _)| ns)
            .map(Some)
    }

    fn partition_queue(&self, pid: crate::rsm::effect::Pid) -> Option<(String, String)> {
        self.planner.owner_partition_queue(self.ov, pid)
    }

    fn kv_alias(&self, tenant: &str, kv_ns: &str) -> Option<String> {
        self.planner
            .alias_row(self.ov, tenant, crate::namespaces::ALIAS_KV, kv_ns)
            .ok()
            .flatten()
    }

    fn lock_alias(&self, tenant: &str, name: &str) -> Option<String> {
        self.planner
            .alias_row(self.ov, tenant, crate::namespaces::ALIAS_LOCK, name)
            .ok()
            .flatten()
    }

    fn row_value(&self, ks: crate::rsm::store::Keyspace, key: &[u8]) -> Option<Vec<u8>> {
        self.planner
            .reads()
            .get_raw(ks, key)
            .ok()
            .flatten()
            .map(|v| v.to_vec())
    }
}
