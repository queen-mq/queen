//! Namespaces in the planner (`crate::namespaces`, PLAN_NAMESPACES.md): the
//! fence every write passes, and the catalog command.
//!
//! # The fence
//!
//! A raft group holds only what lives in it. A write that CREATES an object
//! is judged by the rows this group holds ([`GroupPlace::judge`]): a push or
//! a timer that makes its queue, a configure that makes one, and every KV op
//! (each writes or reads rows of its namespace). An object that already
//! exists in this group is here by construction — nothing creates one where
//! it does not live — so the hot path, a push into an existing queue, reads
//! no catalog row at all.
//!
//! In the tenant's default group the catalog is the whole truth: a queue with
//! a row (`q/<queue>`) is in that row's namespace, a namespace with a row
//! (`ns/<namespace>`) lives in that row's group, and everything else lives
//! here. In a namespace group the rows are its own acceptance: a namespace is
//! here only when declared here, and a queue is created here only when its
//! row says it is in such a namespace.
//!
//! # The refusal, and when it says where to go
//!
//! [`WRONG_GROUP`] is a client refusal: nothing ran. Its message carries the
//! group to ask ([`WrongGroup`]), which the router reads back and caches. A
//! router must only ever learn a row that is COMMITTED: a namespace group
//! accepts writes on its own rows, so a router taught a row that never
//! committed in the default group would send a namespace's writes to a group
//! the catalog does not name, while another router sends them to the default
//! group. So the refusal names a group only when every row it rests on is
//! committed; one that rests on a row still in flight is the retryable
//! `unavailable`, which the facade retries until the row lands.
//!
//! # The catalog command
//!
//! [`CatalogCommand`] writes the catalog's rows, alone in its cycle (the
//! scheduler places no unknown command). Placing a namespace is two of them,
//! in this order: the acceptance in the namespace's group, then the row in
//! the tenant's default group, refused while the default group still holds
//! data of that namespace — a queue configured in it, a KV row, a lock. A
//! queue joins a namespace of another group by its row in the default group,
//! refused while the queue exists there, then its configure in the
//! namespace's group. A row is never written over by another one: a repeat
//! answers as the first did. A queue's row goes when the queue is gone, and an
//! acceptance when the default group refused the namespace's row.

use std::collections::HashMap;

use serde_json::Value;

use crate::namespaces::{
    self, GroupPlace, Placed, PlacementRow, QueueRow, WrongGroup, CATALOG_KV_NS, WRONG_GROUP,
};
use crate::rsm::effect::{cluster_allows, QueueConfig, VERSION_9};
use crate::rsm::entry::{Outcome, RequestId};
use crate::rsm::store::rows::KvRow;
use crate::rsm::store::{Reads, TypedReads};

use super::kv::{KvExpiry, KvOp};
use super::{store_err, Overlay, Plan, Planned, Planner, Refusal};

/// A change of one tenant's namespace catalog, planned on the group whose
/// rows it writes.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct CatalogCommand {
    pub request_id: RequestId,
    pub tenant: String,
    pub op: CatalogOp,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum CatalogOp {
    /// Namespace `namespace` lives in group `group`. On the tenant's default
    /// group: the catalog row, refused while that group holds data of the
    /// namespace (unless `group` is the default group itself). On `group`,
    /// when it is another: its acceptance.
    Place { namespace: String, group: u32 },
    /// Alias row `kind`/`name` (part 5): KV namespace (`kv`) or the locks of
    /// a name (`lock`) belong to `namespace`. Written once, on the tenant's
    /// default group and on the namespace's own group.
    Alias {
        kind: String,
        name: String,
        namespace: String,
    },
    /// Queue `queue` is in namespace `namespace`, placed in another group:
    /// the catalog row on the tenant's default group, refused while the
    /// queue exists there.
    AssignQueue { queue: String, namespace: String },
    /// Declared ephemeral queue `queue` is in namespace `namespace`, placed in
    /// another group: the `eph/<queue>` catalog row on the tenant's default
    /// group, refused while an ephemeral config for it exists there in another
    /// namespace.
    AssignEphQueue { queue: String, namespace: String },
    /// A step across namespaces (`planner/cross.rs`): this group's part
    /// prepared — `body` the part as the router sent it, `cmd` the
    /// transaction the facade built of it (postcard).
    CrossPrepare {
        step: String,
        body: String,
        #[serde(with = "serde_bytes")]
        cmd: Vec<u8>,
        deadline_us: i64,
        /// Every group of the step ([`crate::rsm::facade::CrossRole::Prepare`]).
        groups: Vec<u32>,
        /// The group that holds its decision, kept with the part (`None`: the
        /// lowest of `groups`).
        #[serde(default)]
        decider: Option<u32>,
    },
    /// Its decision, in its decision group (the one the router named in its
    /// prepare): the first one stands.
    CrossDecide { step: String, commit: bool },
    /// Its finish in this group, as decided: `cmd` the part again (for a
    /// commit).
    CrossFinish {
        step: String,
        commit: bool,
        #[serde(with = "serde_bytes")]
        cmd: Vec<u8>,
    },
    /// Queue `queue` of namespace `namespace` is gone (deleted in its
    /// group): its catalog row on the tenant's default group goes with it, so
    /// the name is free again, in any namespace. A row that names another
    /// namespace stays.
    UnassignQueue { queue: String, namespace: String },
    /// Declared ephemeral queue `queue` of namespace `namespace` is gone: its
    /// `eph/<queue>` catalog row on the tenant's default group goes with it.
    UnassignEphQueue { queue: String, namespace: String },
    /// Step `step` finished in every group: its decision, in its decision
    /// group, is no longer needed and goes.
    CrossForget { step: String },
    /// A command of a namespace move (catalogue version 10,
    /// `planner/moving.rs`).
    Move(crate::rsm::moving::MoveOp),
    /// Namespace `namespace`, a part of the tenant's home until now, is placed
    /// in this group, the home's own: from now on it stays here when the home
    /// moves (`Planner::plan_place_here`). Sent in a cluster of sub-clusters
    /// alone. A leader of a release before 2026-12-23 cannot read it and
    /// refuses it: nothing is written then.
    PlaceHere { namespace: String },
    /// The tenant's home did not take the placement of namespace `namespace`
    /// that this group had accepted: the acceptance goes again
    /// (`Planner::plan_unplace`). A leader of a release before 2026-12-23
    /// cannot read it and refuses it: the acceptance stays then.
    Unplace { namespace: String },
}

/// What [`Planner::check_queue_upsert`] lets through: the label to give the
/// queue instead of the configured one, and whether the queue is made by it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueueFence {
    pub label: Option<String>,
    pub made: bool,
}

/// The refusal of a catalog command before the whole cluster reads
/// [`VERSION_9`].
pub const NEEDS_VERSION_9: &str = "namespaces_need_cluster_version_9";

/// The refusal of a catalog row that would change an existing one.
pub const CATALOG_CONFLICT: &str = "namespace_conflict";

/// The refusal of a first contact (a push, a timer, a pop that would make
/// the queue) in a namespace group: only a configure makes a queue there.
pub const QUEUE_NOT_CONFIGURED: &str = "queue_not_configured";

fn queue_not_configured(queue: &str) -> Refusal {
    Refusal::client(
        QUEUE_NOT_CONFIGURED,
        format!(
            "queue {queue} does not exist in this namespace's raft group: a queue is in a \
             namespace only when its configure names it (.namespace()), which makes it there; a \
             push, a timer or a pop makes a queue in the default namespace only"
        ),
    )
}

/// The refusal of a placement while the default group holds data of the
/// namespace, or of a queue's assignment while it exists there.
pub const NAMESPACE_HAS_DATA: &str = "namespace_has_data";

/// The refusal of a public KV write into the catalog's namespace.
pub const RESERVED_NAMESPACE: &str = "kv_reserved_namespace";

/// A value as the catalog writes it: compact JSON.
fn json_bytes(v: &Value) -> Vec<u8> {
    serde_json::to_vec(v).unwrap_or_else(|_| b"null".to_vec())
}

/// A verdict that would rest on a catalog row still in flight: retryable
/// `unavailable`, which the facade retries itself until the row lands.
fn catalog_changing() -> Refusal {
    Refusal::retry(
        "unavailable",
        "the namespace catalog is changing under this command; retry",
    )
}

/// Where `tenant`'s home sub-cluster stands from this group's own `ns/` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HomeHere {
    /// This group IS `tenant`'s active home (either no `ns/` row and
    /// `place.default_group(tenant) == place.group`, or an active `ns/` row
    /// naming this group).
    Active,
    /// `tenant`'s home is frozen here while moving away.
    Frozen,
    /// `tenant`'s home lives in (or is arriving from) `group`.
    Elsewhere {
        group: usize,
        placed: bool,
        version: Option<u64>,
    },
}

impl<'a, R: Reads + ?Sized> Planner<'a, R> {
    /// This raft group's place among the node's groups.
    pub(crate) fn place(&self) -> &GroupPlace {
        &self.cfg.place
    }

    /// Whether this group holds `tenant`'s home (reading the authoritative
    /// `ns/` owner row when present, else `place.default_group(tenant)`).
    pub(crate) fn home_here(
        &self,
        ov: &Overlay,
        tenant: &str,
    ) -> Result<(HomeHere, bool), Refusal> {
        let (v, settled) = self.catalog_row(ov, tenant, &namespaces::namespace_key(""))?;
        let me = self.place().group;
        if let Some(r) = v.as_ref().and_then(crate::rsm::moving::OwnerRow::from_json) {
            let state = match r.here(me) {
                crate::rsm::moving::Here::Active => HomeHere::Active,
                crate::rsm::moving::Here::Frozen { .. } => HomeHere::Frozen,
                crate::rsm::moving::Here::Moved { to } => HomeHere::Elsewhere {
                    group: to,
                    placed: true,
                    version: Some(r.version),
                },
                crate::rsm::moving::Here::Arriving { from } => HomeHere::Elsewhere {
                    group: from,
                    placed: true,
                    version: Some(r.version),
                },
                crate::rsm::moving::Here::Elsewhere { group } => HomeHere::Elsewhere {
                    group,
                    placed: true,
                    version: Some(r.version),
                },
            };
            return Ok((state, settled));
        }
        let d = self.place().default_group(tenant);
        if d == me {
            Ok((HomeHere::Active, settled))
        } else {
            Ok((
                HomeHere::Elsewhere {
                    group: d,
                    placed: false,
                    version: None,
                },
                settled,
            ))
        }
    }

    /// Whether this group is `tenant`'s active home in merged state.
    pub(crate) fn is_home_here(&self, ov: &Overlay, tenant: &str) -> Result<bool, Refusal> {
        Ok(matches!(self.home_here(ov, tenant)?.0, HomeHere::Active))
    }

    /// Require `tenant`'s home to be active here, refusing frozen with
    /// retryable `unavailable` and moved/elsewhere with `wrong_group` when an
    /// explicit `ns/` row names the new home.
    fn require_home_or_check(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: Option<&str>,
    ) -> Result<bool, Refusal> {
        match self.home_here(ov, tenant)? {
            (HomeHere::Active, _) => Ok(true),
            (HomeHere::Frozen, _) => Err(Refusal::retry(
                "unavailable",
                format!(
                    "tenant {tenant:?}'s home is pausing while it moves to another sub-cluster; \
                     retry once the move is done or called off"
                ),
            )),
            (
                HomeHere::Elsewhere {
                    group,
                    placed: true,
                    version,
                },
                settled,
            ) => Err(self.refuse_wrong_group(
                WrongGroup {
                    group,
                    namespace: Some(String::new()),
                    queue: queue.map(str::to_string),
                    placed: true,
                    version,
                },
                settled,
            )),
            (HomeHere::Elsewhere { placed: false, .. }, _) => Ok(false),
        }
    }

    /// Catalog row `key` of `tenant`, merged (an entry in flight first),
    /// with whether it is what committed state holds: a decision that rests
    /// only on rows that are committed is settled.
    fn catalog_row(
        &self,
        ov: &Overlay,
        tenant: &str,
        key: &str,
    ) -> Result<(Option<Value>, bool), Refusal> {
        let merged = self.kv_row(ov, tenant, CATALOG_KV_NS, key)?;
        let committed = self
            .reads()
            .kv(tenant, CATALOG_KV_NS, key)
            .map_err(store_err)?;
        let settled = match (&merged, &committed) {
            (None, None) => true,
            (Some(a), Some(b)) => a.version == b.version,
            _ => false,
        };
        let value = merged.and_then(|row| serde_json::from_slice::<Value>(&row.value).ok());
        Ok((value, settled))
    }

    /// [`Planner::catalog_row`], for the move commands (`planner/moving.rs`).
    pub(crate) fn catalog_row_pub(
        &self,
        ov: &Overlay,
        tenant: &str,
        key: &str,
    ) -> Result<(Option<Value>, bool), Refusal> {
        self.catalog_row(ov, tenant, key)
    }

    /// [`Planner::refuse_wrong_group`], for the guard (`planner/moving.rs`).
    pub(crate) fn refuse_wrong_group_pub(&self, w: WrongGroup, settled: bool) -> Refusal {
        self.refuse_wrong_group(w, settled)
    }

    fn refuse_wrong_group(&self, w: WrongGroup, settled: bool) -> Refusal {
        if !settled {
            return catalog_changing();
        }
        Refusal::client(WRONG_GROUP, w.message())
    }

    /// Namespace `ns` of `tenant` lives in this group: `Ok`. Else the
    /// [`WRONG_GROUP`] refusal (`queue`: the queue it is about, for the
    /// router). Unplaced namespaces (no `ns/<ns>` row) and `""` follow the
    /// tenant's home owner row `ns/`.
    pub(crate) fn namespace_here(
        &self,
        ov: &Overlay,
        tenant: &str,
        ns: &str,
        queue: Option<&str>,
    ) -> Result<(), Refusal> {
        if !ns.is_empty() {
            let (v, settled) = self.catalog_row(ov, tenant, &namespaces::namespace_key(ns))?;
            if let Some(p) = v.as_ref().and_then(PlacementRow::from_json) {
                let version = v
                    .as_ref()
                    .and_then(crate::rsm::moving::OwnerRow::from_json)
                    .map(|o| o.version);
                return match self.place().judge(tenant, Some(p.group)) {
                    Placed::Here => Ok(()),
                    Placed::Elsewhere(to) => Err(self.refuse_wrong_group(
                        WrongGroup {
                            group: to,
                            namespace: Some(ns.to_string()),
                            queue: queue.map(str::to_string),
                            placed: true,
                            version,
                        },
                        settled,
                    )),
                };
            }
        }
        match self.home_here(ov, tenant)? {
            (HomeHere::Active, _) => Ok(()),
            (HomeHere::Frozen, _) => Err(Refusal::retry(
                "unavailable",
                format!(
                    "tenant {tenant:?}'s home is pausing while it moves to another sub-cluster; \
                     retry once the move is done or called off"
                ),
            )),
            (
                HomeHere::Elsewhere {
                    group,
                    placed,
                    version,
                },
                settled,
            ) => Err(self.refuse_wrong_group(
                WrongGroup {
                    group,
                    namespace: if placed {
                        Some(String::new())
                    } else {
                        (!ns.is_empty()).then(|| ns.to_string())
                    },
                    queue: queue.map(str::to_string),
                    placed,
                    version,
                },
                settled,
            )),
        }
    }

    /// Queue `queue`'s catalog row in this group: the namespace it names,
    /// and whether the row is settled.
    pub(crate) fn queue_row(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
    ) -> Result<(Option<String>, bool), Refusal> {
        let (row, settled) = self.catalog_row(ov, tenant, &namespaces::queue_key(queue))?;
        Ok((
            row.as_ref()
                .and_then(QueueRow::from_json)
                .map(|q| q.namespace),
            settled,
        ))
    }

    /// Ephemeral queue `queue`'s catalog row in this group: the namespace it
    /// names, and whether the row is settled.
    pub(crate) fn eph_queue_row(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
    ) -> Result<(Option<String>, bool), Refusal> {
        let (row, settled) = self.catalog_row(ov, tenant, &namespaces::eph_queue_key(queue))?;
        Ok((
            row.as_ref()
                .and_then(QueueRow::from_json)
                .map(|q| q.namespace),
            settled,
        ))
    }

    /// [`Planner::namespace_here`] for a verdict that also rests on a queue's
    /// row: one still in flight turns a refusal that names a group into the
    /// retryable one.
    fn namespace_here_given(
        &self,
        ov: &Overlay,
        tenant: &str,
        ns: &str,
        queue: &str,
        row_settled: bool,
    ) -> Result<(), Refusal> {
        match self.namespace_here(ov, tenant, ns, Some(queue)) {
            Err(r) if !row_settled && r.code == WRONG_GROUP => Err(catalog_changing()),
            other => other,
        }
    }

    /// A push or a timer is about to create queue `queue` of `tenant` here
    /// (first contact). A queue made that way is in no namespace: only a
    /// configure with `.namespace()` puts a queue in one, and makes it in
    /// that namespace's group. So a first contact makes a queue in the
    /// tenant's default group only, and not even there when the catalog
    /// gives the queue to a namespace of another group (configured there:
    /// [`WRONG_GROUP`], the router learns where).
    pub(crate) fn admit_implicit_queue(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
    ) -> Result<(), Refusal> {
        if !self.require_home_or_check(ov, tenant, Some(queue))? {
            return Err(queue_not_configured(queue));
        }
        let (row, settled) = self.queue_row(ov, tenant, queue)?;
        match row {
            None => Ok(()),
            Some(home) => self.namespace_here_given(ov, tenant, &home, queue, settled),
        }
    }

    /// A timer call's queues: each one that does not exist here yet is
    /// created here by its first fire, so its home must live here. Answers
    /// the ones that encrypt.
    pub(crate) fn check_timer_queues<'q>(
        &self,
        ov: &Overlay,
        tenant: &str,
        queues: impl Iterator<Item = &'q str>,
    ) -> Result<Vec<&'q str>, Refusal> {
        let mut judged: Vec<&str> = Vec::new();
        let mut encrypt: Vec<&str> = Vec::new();
        for q in queues {
            if judged.contains(&q) {
                continue;
            }
            judged.push(q);
            match self.queue_cfg(ov, tenant, q)? {
                Some(cfg) if cfg.encryption_enabled => encrypt.push(q),
                Some(_) => {}
                None => self.admit_implicit_queue(ov, tenant, q)?,
            }
        }
        Ok(encrypt)
    }

    /// Every op of a KV call, or of a transaction's KV leg: of a namespace
    /// this group holds, and no write into the catalog, which only the
    /// catalog command writes. Each namespace is judged once.
    pub(crate) fn check_kv_namespaces(
        &self,
        ov: &Overlay,
        tenant: &str,
        ops: &[KvOp],
    ) -> Result<(), Refusal> {
        let mut judged: Vec<String> = Vec::new();
        for op in ops {
            let kv_ns = op.ns();
            if namespaces::is_probe_kv(tenant, kv_ns) {
                // The operator's probe: a row of this group, of no namespace.
                continue;
            }
            if op.is_write() && kv_ns == namespaces::PROBE_KV_NS {
                return Err(Refusal::client(
                    RESERVED_NAMESPACE,
                    format!(
                        "{} is the operator's write probe: no client writes it",
                        namespaces::PROBE_KV_NS
                    ),
                ));
            }
            if op.is_write() && (kv_ns == CATALOG_KV_NS || kv_ns == namespaces::CROSS_KV_NS) {
                return Err(Refusal::client(
                    RESERVED_NAMESPACE,
                    format!(
                        "{CATALOG_KV_NS} is the namespace catalog: it is read through the KV \
                         routes and written only by the namespace routes"
                    ),
                ));
            }
            let ns = self.kv_namespace(ov, tenant, kv_ns, op.first_key())?;
            if judged.contains(&ns) {
                continue;
            }
            self.namespace_here(ov, tenant, &ns, None)?;
            judged.push(ns);
        }
        Ok(())
    }

    /// The namespace a KV op of `kv_ns` (first key `key`) of `tenant`
    /// belongs to: the one an alias row names for the KV namespace, or for
    /// the lock a key of the default namespace's locks is a permit of
    /// (part 5); else the KV namespace's own.
    pub(crate) fn kv_namespace(
        &self,
        ov: &Overlay,
        tenant: &str,
        kv_ns: &str,
        key: Option<&str>,
    ) -> Result<String, Refusal> {
        if let Some(ns) = self.alias_row(ov, tenant, namespaces::ALIAS_KV, kv_ns)? {
            return Ok(ns);
        }
        if kv_ns == namespaces::LOCKS_KV_NS {
            if let Some(name) = key.and_then(namespaces::lock_name_of_key) {
                if let Some(ns) = self.alias_row(ov, tenant, namespaces::ALIAS_LOCK, name)? {
                    return Ok(ns);
                }
            }
        }
        Ok(namespaces::namespace_of_kv_ns(kv_ns).to_string())
    }

    /// The namespace alias row `kind`/`name` names, with what this cycle
    /// wrote.
    pub(crate) fn alias_row(
        &self,
        ov: &Overlay,
        tenant: &str,
        kind: &str,
        name: &str,
    ) -> Result<Option<String>, Refusal> {
        let (row, _) = self.catalog_row(ov, tenant, &namespaces::alias_key(kind, name))?;
        Ok(row.and_then(|v| {
            v.get("namespace")
                .and_then(Value::as_str)
                .map(str::to_string)
        }))
    }

    /// [`Planner::kv_namespace`] for the guard.
    pub(crate) fn kv_namespace_pub(
        &self,
        ov: &Overlay,
        tenant: &str,
        kv_ns: &str,
        key: Option<&str>,
    ) -> Result<String, Refusal> {
        self.kv_namespace(ov, tenant, kv_ns, key)
    }

    /// The fence of a configure's `QueueUpsert` of `tenant`/`queue` to `cfg`
    /// ([`QueueFence`]).
    ///
    /// A queue with a catalog row is in that row's namespace for good: its
    /// label may be that namespace or none (then it is labelled with it). A
    /// queue without one lives where its name's namespace lives, and its label
    /// must live there too — a label that lives elsewhere asks for another
    /// group. The one exception: a queue created here under a label that
    /// lives here while its name's namespace does not. Its home is then its
    /// label, which a row of this group records, written with it (in the
    /// default group that row IS the catalog's; in a namespace group the
    /// router then writes the catalog's, [`CatalogOp::AssignQueue`]). An
    /// existing queue's label may change only to one that lives here.
    pub(crate) fn check_queue_upsert(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
        cfg: &QueueConfig,
    ) -> Result<QueueFence, Refusal> {
        let label = cfg.namespace.clone().unwrap_or_default();
        if let Some(old) = self.queue_cfg(ov, tenant, queue)? {
            // It lives here. In a namespace group it keeps its namespace (a
            // configure that names none leaves it; another one would be a
            // move); in the default group a label is free within the group.
            let old_label = old.namespace.unwrap_or_default();
            let home_here = self.is_home_here(ov, tenant)?;
            if !home_here {
                if label.is_empty() || label == old_label {
                    return Ok(QueueFence {
                        label: label.is_empty().then_some(old_label),
                        made: false,
                    });
                }
                return Err(Refusal::client(
                    CATALOG_CONFLICT,
                    format!(
                        "queue {queue} is in namespace {old_label:?}: a queue cannot change \
                         namespace (delete it and create it again in the other one)"
                    ),
                ));
            }
            if label != old_label {
                if !label.is_empty() {
                    self.namespace_here(ov, tenant, &label, Some(queue))?;
                }
                // A prepared step across namespaces counted itself open on
                // `old_label`, not `label`: moving the queue before it finishes
                // would let `label` freeze while that finish still writes it.
                if self.open_parts(ov, tenant, &old_label)? > 0 {
                    return Err(Refusal::retry(
                        "unavailable",
                        format!(
                            "steps across namespaces are open on namespace {old_label:?}: \
                             queue {queue} cannot change namespace until they finish"
                        ),
                    ));
                }
            }
            return Ok(QueueFence::default());
        }
        // Made by this configure: where the namespace it names lives (none:
        // the default namespace, in the default group)...
        self.namespace_here(ov, tenant, &label, Some(queue))?;
        // ...and in the default group only if the catalog gives it to no
        // namespace of another group (its row is written before it is made
        // there, so no router and no push can make it here meanwhile).
        let (row, settled) = self.queue_row(ov, tenant, queue)?;
        if let Some(home) = row.filter(|h| *h != label) {
            self.namespace_here_given(ov, tenant, &home, queue, settled)?;
        }
        Ok(QueueFence {
            label: None,
            made: true,
        })
    }

    /// The catalog command ([`CatalogCommand`]).
    pub fn plan_catalog(&self, ov: &mut Overlay, c: &CatalogCommand) -> Planned {
        if !cluster_allows(self.cluster_version()?, VERSION_9) {
            return Err(Refusal::retry(
                NEEDS_VERSION_9,
                "namespaces need every member of this raft group on a release that reads \
                 catalogue version 9",
            ));
        }
        match &c.op {
            CatalogOp::CrossPrepare {
                step,
                body,
                cmd,
                deadline_us,
                groups,
                decider,
            } => {
                return self.plan_cross_prepare(
                    ov,
                    &c.tenant,
                    step,
                    body,
                    cmd,
                    *deadline_us,
                    groups,
                    *decider,
                )
            }
            CatalogOp::CrossForget { step } => return self.plan_cross_forget(ov, &c.tenant, step),
            CatalogOp::Move(op) => return self.plan_move(ov, &c.tenant, op),
            CatalogOp::PlaceHere { namespace } => {
                return self.plan_place_here(ov, &c.tenant, namespace)
            }
            CatalogOp::Unplace { namespace } => return self.plan_unplace(ov, &c.tenant, namespace),
            CatalogOp::CrossDecide { step, commit } => {
                return self.plan_cross_decide(ov, &c.tenant, step, *commit)
            }
            CatalogOp::CrossFinish { step, commit, cmd } => {
                let cmd = (!cmd.is_empty()).then_some(cmd.as_slice());
                return self.plan_cross_finish(ov, &c.tenant, step, *commit, cmd);
            }
            CatalogOp::UnassignQueue { queue, namespace } => {
                return self.plan_unassign_key(
                    ov,
                    &c.tenant,
                    namespaces::queue_key(queue),
                    namespace,
                )
            }
            CatalogOp::UnassignEphQueue { queue, namespace } => {
                return self.plan_unassign_key(
                    ov,
                    &c.tenant,
                    namespaces::eph_queue_key(queue),
                    namespace,
                )
            }
            _ => {}
        }
        let place = self.place().clone();
        let home = match self.home_here(ov, &c.tenant)? {
            (HomeHere::Active, _) => true,
            (HomeHere::Frozen, _) => {
                // While `tenant`'s home is frozen here, freeze directory writes
                // so no catalog row changes between the last copy pass and give-away.
                return Err(Refusal::retry(
                    "unavailable",
                    format!(
                        "tenant {:?}'s home is pausing while it moves to another sub-cluster; \
                         retry once the move is done or called off",
                        c.tenant
                    ),
                ));
            }
            (
                HomeHere::Elsewhere {
                    group,
                    placed: true,
                    version,
                },
                settled,
            ) => {
                // Ops that only run on the tenant's home redirect straight to
                // the new home; `Place`/`Alias` targeting this group's own
                // placed namespace may still run here.
                let needs_home = matches!(
                    &c.op,
                    CatalogOp::AssignQueue { .. } | CatalogOp::AssignEphQueue { .. }
                ) || matches!(
                    &c.op,
                    CatalogOp::Place { group: g, .. } if *g as usize != place.group
                );
                if needs_home {
                    return Err(self.refuse_wrong_group(
                        WrongGroup {
                            group,
                            namespace: Some(String::new()),
                            queue: None,
                            placed: true,
                            version,
                        },
                        settled,
                    ));
                }
                false
            }
            (HomeHere::Elsewhere { placed: false, .. }, _) => false,
        };
        // Restored or recovered, and not checked yet: the directory is as old
        // as the backup until `MoveOp::Directory` has corrected it. A name
        // given out by it could be one that a queue of another sub-cluster has
        // since. Until 2026-12-23 the home took these writes while it served
        // nothing else.
        if home && self.cfg.owners.held() {
            return Err(Refusal::retry(
                "unavailable",
                "this sub-cluster was restored or recovered: its list of namespaces and queues \
                 changes again once the other sub-clusters have said which they have; send this \
                 again then",
            ));
        }
        // Taken back by the sub-cluster it came from while this node was down,
        // perhaps: a name given out here would be in no list then.
        let home_key = crate::rsm::owner::NsKey::new(&c.tenant, namespaces::DEFAULT);
        if home && self.cfg.owners.unconfirmed(&home_key) {
            return Err(super::moving::waits_for_the_catalog(namespaces::DEFAULT));
        }
        let (key, value) = match &c.op {
            CatalogOp::Place { namespace, group } => {
                let group = *group as usize;
                if !namespaces::valid_name(namespace) || group >= namespaces::MAX_GROUPS {
                    return Err(Refusal::client(
                        "bad_request",
                        format!("namespace {namespace:?} in group {group}: not a valid placement"),
                    ));
                }
                if !home && group != place.group {
                    return Err(Refusal::client(
                        "bad_request",
                        format!(
                            "group {} holds no catalog for this tenant: it can only accept a \
                             namespace placed in itself",
                            place.group
                        ),
                    ));
                }
                let key = namespaces::namespace_key(namespace);
                // A namespace that has its row is placed: the row answers
                // below, the same again or a conflict. What the catalog holds
                // of it is then its queues' rows, no data left behind.
                let placed = self.catalog_row(ov, &c.tenant, &key)?.0.is_some();
                if home && group != place.group && !placed {
                    self.check_namespace_empty_here(ov, &c.tenant, namespace)?;
                }
                // The home's copy may hold rows the namespace had there
                // (`plan_arrive`).
                if !home && !placed && self.home_moves_here(ov, &c.tenant)? {
                    return Err(Refusal::retry(
                        "unavailable",
                        format!(
                            "tenant {:?}'s home is moving to this sub-cluster; retry once the \
                             move is done or called off",
                            c.tenant
                        ),
                    ));
                }
                let mut row = match home {
                    true => PlacementRow { group }.to_json(),
                    false => namespaces::acceptance_row(group),
                };
                if home && group == place.group {
                    // A part of the home until now, also for a reader that waits
                    // for one of its queues: its feed keeps the home's numbers.
                    let k = crate::rsm::owner::NsKey::new(&c.tenant, namespace);
                    if let Some(feed) = self.feed_kept(ov, &k)? {
                        row["feed"] = serde_json::json!(feed);
                    }
                }
                (key, row)
            }
            CatalogOp::AssignQueue { queue, namespace } => {
                if !home {
                    return Err(Refusal::client(
                        "bad_request",
                        format!(
                            "group {} holds no catalog for this tenant: a queue is assigned in \
                             the tenant's default group",
                            place.group
                        ),
                    ));
                }
                let (row, _) =
                    self.catalog_row(ov, &c.tenant, &namespaces::namespace_key(namespace))?;
                match row.as_ref().and_then(PlacementRow::from_json) {
                    Some(p) if p.group != place.group => {}
                    _ => {
                        return Err(Refusal::client(
                            "bad_request",
                            format!(
                                "namespace {namespace:?} is not placed in another group: its \
                                 queues live here and need no row"
                            ),
                        ))
                    }
                }
                // Idempotent before the data check: while a moved namespace's
                // kept copy still holds the queue's row here, re-assigning it
                // to the same namespace succeeds as a no-op instead of failing
                // with `namespace_has_data`.
                if self.queue_row(ov, &c.tenant, queue)?.0.as_deref() == Some(namespace.as_str()) {
                    return Ok(Plan::Empty(Outcome::Empty));
                }
                self.check_not_deleting(&c.tenant, queue)?;
                if let Some(cfg) = self.queue_cfg(ov, &c.tenant, queue)? {
                    let ns = crate::rsm::owner::namespace_of_config(&cfg);
                    if !self.sleeps_here(ov, &c.tenant, ns)? {
                        return Err(Refusal::client(
                            NAMESPACE_HAS_DATA,
                            format!(
                                "queue {queue} exists in the tenant's default group: moving it \
                                 into namespace {namespace:?} is a move, which this release does \
                                 not do. To have a queue of that name there, delete this one \
                                 first: its messages go with it"
                            ),
                        ));
                    }
                }
                (
                    namespaces::queue_key(queue),
                    QueueRow {
                        namespace: namespace.clone(),
                    }
                    .to_json(),
                )
            }
            CatalogOp::AssignEphQueue { queue, namespace } => {
                if !home {
                    return Err(Refusal::client(
                        "bad_request",
                        format!(
                            "group {} holds no catalog for this tenant: an ephemeral queue is \
                             assigned in the tenant's default group",
                            place.group
                        ),
                    ));
                }
                let (row, _) =
                    self.catalog_row(ov, &c.tenant, &namespaces::namespace_key(namespace))?;
                match row.as_ref().and_then(PlacementRow::from_json) {
                    Some(p) if p.group != place.group => {}
                    _ => {
                        return Err(Refusal::client(
                            "bad_request",
                            format!(
                                "namespace {namespace:?} is not placed in another group: its \
                                 ephemeral queues live here and need no row"
                            ),
                        ))
                    }
                }
                if self.eph_queue_row(ov, &c.tenant, queue)?.0.as_deref()
                    == Some(namespace.as_str())
                {
                    return Ok(Plan::Empty(Outcome::Empty));
                }
                if let Some(existing) = self
                    .reads()
                    .eph_config(&c.tenant, queue)
                    .map_err(store_err)?
                {
                    let existing_ns =
                        crate::rsm::owner::namespace_of_eph_options(&existing.options);
                    if existing_ns != *namespace
                        && !self.sleeps_here(ov, &c.tenant, &existing_ns)?
                    {
                        return Err(Refusal::client(
                            NAMESPACE_HAS_DATA,
                            format!(
                                "ephemeral queue {queue} is already declared in namespace \
                                 {existing_ns:?} on the tenant's default group"
                            ),
                        ));
                    }
                }
                (
                    namespaces::eph_queue_key(queue),
                    QueueRow {
                        namespace: namespace.clone(),
                    }
                    .to_json(),
                )
            }
            CatalogOp::Alias {
                kind,
                name,
                namespace,
            } => {
                let reserved = name == CATALOG_KV_NS
                    || name == namespaces::CROSS_KV_NS
                    || name == namespaces::LOCKS_KV_NS
                    || name.starts_with(namespaces::LOCKS_KV_NS_PREFIX)
                    || name == namespaces::PG_KV_NS
                    || name.starts_with(namespaces::PG_KV_NS_PREFIX)
                    || name == namespaces::FEED_KV_NS
                    || name.starts_with(namespaces::FEED_KV_NS_PREFIX)
                    || name == namespaces::KAFKA_KV_NS
                    || name.starts_with(namespaces::KAFKA_KV_NS_PREFIX)
                    || name == namespaces::S3_KV_NS
                    || name.starts_with(namespaces::S3_KV_NS_PREFIX);
                let ok = match kind.as_str() {
                    namespaces::ALIAS_KV => !reserved && name != namespace,
                    namespaces::ALIAS_LOCK => {
                        !name.is_empty() && !name.contains(crate::locks::SLOT_SEP)
                    }
                    _ => false,
                };
                if !ok || namespace.is_empty() || !namespaces::valid_name(namespace) {
                    return Err(Refusal::client(
                        "bad_request",
                        format!("alias {kind}/{name} -> {namespace:?}: not a valid alias"),
                    ));
                }
                if !home {
                    // Only the namespace's own group keeps its aliases, beside
                    // the catalog.
                    let placed = self
                        .catalog_row(ov, &c.tenant, &namespaces::namespace_key(namespace))?
                        .0
                        .as_ref()
                        .and_then(PlacementRow::from_json)
                        .map(|p| p.group);
                    if placed != Some(place.group) {
                        return Err(Refusal::client(
                            "bad_request",
                            format!(
                                "namespace {namespace:?} does not live in group {}: its aliases \
                                 are kept by its own group and the catalog",
                                place.group
                            ),
                        ));
                    }
                }
                (
                    namespaces::alias_key(kind, name),
                    serde_json::json!({ "namespace": namespace }),
                )
            }
            CatalogOp::CrossPrepare { .. }
            | CatalogOp::CrossDecide { .. }
            | CatalogOp::CrossFinish { .. }
            | CatalogOp::UnassignQueue { .. }
            | CatalogOp::UnassignEphQueue { .. }
            | CatalogOp::CrossForget { .. }
            | CatalogOp::Move(_)
            | CatalogOp::PlaceHere { .. }
            | CatalogOp::Unplace { .. } => unreachable!("planned above"),
        };
        let (row, _) = self.catalog_row(ov, &c.tenant, &key)?;
        let is_it = |v: &serde_json::Value| match &c.op {
            CatalogOp::Place { group, .. } if namespaces::is_acceptance(v, *group as usize) => true,
            _ => *v == value,
        };
        match row {
            Some(v) if is_it(&v) => return Ok(Plan::Empty(Outcome::Empty)),
            Some(v) => {
                return Err(Refusal::client(
                    CATALOG_CONFLICT,
                    format!("the catalog holds {key} = {v}: a row is written once"),
                ))
            }
            None => {}
        }
        if let CatalogOp::Alias {
            kind,
            name,
            namespace,
        } = &c.op
        {
            // A new alias moves rows from `old_ns` to `namespace`: neither may
            // be mid-move, and no prepared cross-step may be open on `old_ns`
            // (its finish would otherwise write into `namespace` after a
            // freeze of `namespace` saw zero open parts).
            let old_ns = match kind.as_str() {
                namespaces::ALIAS_KV => namespaces::namespace_of_kv_ns(name),
                _ => namespaces::DEFAULT,
            };
            if self.owners().any() {
                self.guard_owner(ov, &c.tenant, old_ns)?;
                self.guard_owner(ov, &c.tenant, namespace)?;
            }
            if self.open_parts(ov, &c.tenant, old_ns)? > 0 {
                return Err(Refusal::retry(
                    "unavailable",
                    format!(
                        "steps across namespaces are open on namespace {old_ns:?}: \
                         alias {kind}/{name} -> {namespace:?} waits until they finish"
                    ),
                ));
            }
        }
        let op = KvOp::Put {
            ns: CATALOG_KV_NS.to_string(),
            key,
            value: json_bytes(&value),
            expiry: KvExpiry::Forever,
            expect: None,
            required: true,
            if_absent: true,
        };
        let plan = self.plan_kv_writes(ov, &c.tenant, std::slice::from_ref(&op))?;
        if plan.failed.is_some() || plan.effects.is_empty() {
            return Err(Refusal::retry(
                "unavailable",
                "the catalog row changed under this command; retry",
            ));
        }
        self.check_effect_keys(ov, &plan.effects)?;
        ov.apply_effects(&plan.effects);
        Ok(Plan::logged(plan.effects, Outcome::Empty))
    }

    /// Whether the rows of namespace `ns` only sleep in this group: the copy
    /// that a move left here, or one that is not taken yet. A queue in it is
    /// not here: it was in the group that serves the namespace, and a name
    /// that is free there is free. Until 2026-12-23 it counted as one of this
    /// group: a queue deleted after its namespace had left the tenant's home
    /// could not be configured again while the copy was kept, an hour by
    /// default.
    fn sleeps_here(&self, ov: &Overlay, tenant: &str, ns: &str) -> Result<bool, Refusal> {
        use crate::rsm::moving::Here;
        let row = self.owner_row(ov, tenant, ns)?.0;
        let here = row.map(|r| r.here(self.place().group));
        Ok(matches!(
            here,
            Some(Here::Moved { .. } | Here::Arriving { .. })
        ))
    }

    /// [`CatalogOp::UnassignQueue`] and [`CatalogOp::UnassignEphQueue`]: the
    /// queue's row goes, if it names `namespace` (a row of another namespace,
    /// or none, is left as it is).
    fn plan_unassign_key(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        key: String,
        namespace: &str,
    ) -> Planned {
        if !self.require_home_or_check(ov, tenant, None)? {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let (row, _) = self.catalog_row(ov, tenant, &key)?;
        let names_it = row
            .as_ref()
            .and_then(QueueRow::from_json)
            .is_some_and(|r| r.namespace == namespace);
        if !names_it {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let op = KvOp::Delete {
            ns: CATALOG_KV_NS.to_string(),
            key,
            expect: None,
            required: false,
        };
        let plan = self.plan_kv_writes(ov, tenant, std::slice::from_ref(&op))?;
        if plan.effects.is_empty() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        self.check_effect_keys(ov, &plan.effects)?;
        ov.apply_effects(&plan.effects);
        Ok(Plan::logged(plan.effects, Outcome::Empty))
    }

    /// [`CatalogOp::Unplace`]: the acceptance of `namespace` goes
    /// ([`namespaces::is_acceptance`]). It is refused while anything of the
    /// namespace is here, which lives here then. Any other row is left as it
    /// is: a move writes more into its own, and in the tenant's home, or where
    /// the home is on its way to, the row is one of the directory.
    fn plan_unplace(&self, ov: &mut Overlay, tenant: &str, namespace: &str) -> Planned {
        let key = namespaces::namespace_key(namespace);
        let group = self.place().group;
        let (row, _) = self.catalog_row(ov, tenant, &key)?;
        let accepted = row.is_some_and(|v| namespaces::is_acceptance(&v, group));
        let home = self.is_home_here(ov, tenant)? || self.home_moves_here(ov, tenant)?;
        if home || !accepted {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        self.check_namespace_empty_here(ov, tenant, namespace)?;
        let aliases = crate::rsm::owner::aliases_to(self.reads(), tenant, namespace);
        if !aliases.map_err(store_err)?.is_empty() || self.open_parts(ov, tenant, namespace)? > 0 {
            return Err(Refusal::client(
                NAMESPACE_HAS_DATA,
                format!("group {group} has an alias or an open step of namespace {namespace:?}"),
            ));
        }
        let op = KvOp::Delete {
            ns: CATALOG_KV_NS.to_string(),
            key,
            expect: None,
            required: false,
        };
        let plan = self.plan_kv_writes(ov, tenant, std::slice::from_ref(&op))?;
        self.check_effect_keys(ov, &plan.effects)?;
        ov.apply_effects(&plan.effects);
        Ok(Plan::logged(plan.effects, Outcome::Empty))
    }

    /// Placing `namespace` of `tenant` in another group: this, its default
    /// group, holds nothing of it, in committed state or in flight — no queue
    /// whose home or label it is (a queue without a row is at home in its
    /// name's namespace), no catalog row that names it, no row of its KV
    /// namespace or of its locks'. A row that names it for a queue that is
    /// gone counts too: placing the namespace would send that queue's next
    /// push to a group whose own rows do not know it.
    fn check_namespace_empty_here(
        &self,
        ov: &Overlay,
        tenant: &str,
        namespace: &str,
    ) -> Result<(), Refusal> {
        let has_data = |what: String| {
            Err(Refusal::client(
                NAMESPACE_HAS_DATA,
                format!(
                    "the tenant's default group still holds {what} of namespace {namespace:?}: \
                     moving it is a move, which this release does not do"
                ),
            ))
        };
        let busy = || {
            Err(Refusal::retry(
                "unavailable",
                "a purge of this tenant is in flight; retry",
            ))
        };
        // The queues' rows: which queue is at home where, and any that names
        // the namespace.
        let mut homes: HashMap<String, String> = HashMap::new();
        {
            let mut flight: HashMap<String, Option<KvRow>> = HashMap::new();
            if ov.tenant_kv_in_flight(tenant, CATALOG_KV_NS, &mut flight) {
                return busy();
            }
            let mut put = |key: &str, row: &KvRow| {
                if let Some(q) = key.strip_prefix("q/") {
                    let ns = serde_json::from_slice::<Value>(&row.value)
                        .ok()
                        .as_ref()
                        .and_then(QueueRow::from_json)
                        .map(|r| r.namespace);
                    if let Some(ns) = ns {
                        homes.insert(q.to_string(), ns);
                    }
                }
            };
            for (k, row) in &flight {
                if let Some(row) = row {
                    put(k, row);
                }
            }
            self.reads()
                .scan_kv(
                    tenant,
                    CATALOG_KV_NS,
                    "q/",
                    None,
                    usize::MAX,
                    &mut |k, row| {
                        if !flight.contains_key(k) {
                            put(k, &row);
                        }
                        true
                    },
                )
                .map_err(store_err)?;
        }
        if let Some(q) = homes
            .iter()
            .find_map(|(q, ns)| (ns == namespace).then_some(q))
        {
            return has_data(format!("the catalog row of queue {q}"));
        }
        // The queues themselves.
        let mut flight: HashMap<String, Option<QueueConfig>> = HashMap::new();
        if ov.tenant_queues_in_flight(tenant, &mut flight) {
            return busy();
        }
        // A queue labelled with it (by its configure, or by the label a first
        // contact stamps from its name): data of it, which a move would carry.
        let of_ns = |_q: &str, cfg: &QueueConfig| cfg.namespace.as_deref() == Some(namespace);
        if let Some(q) = flight
            .iter()
            .find_map(|(q, c)| c.as_ref().filter(|c| of_ns(q, c)).map(|_| q))
        {
            return has_data(format!("queue {q}"));
        }
        let mut found: Option<String> = None;
        self.reads()
            .scan_queues(tenant, usize::MAX, &mut |q, cfg| {
                if !flight.contains_key(q) && of_ns(q, &cfg) {
                    found = Some(q.to_string());
                    return false;
                }
                true
            })
            .map_err(store_err)?;
        if let Some(q) = found {
            return has_data(format!("queue {q}"));
        }
        // Ephemeral queue declarations of this namespace.
        let ephs = crate::rsm::owner::eph_queues_of(
            self.reads(),
            &crate::rsm::owner::NsKey::new(tenant, namespace),
        )
        .map_err(store_err)?;
        if let Some(q) = ephs.first() {
            return has_data(format!("ephemeral queue {q}"));
        }
        // KV rows: the namespace's own, its locks', its connectors', its feed
        // streams', and its Kafka topic records'.
        for kv_ns in crate::rsm::owner::kv_namespaces_of(namespace) {
            let mut flight: HashMap<String, Option<KvRow>> = HashMap::new();
            if ov.tenant_kv_in_flight(tenant, &kv_ns, &mut flight) {
                return busy();
            }
            let now = self.now_us;
            if flight
                .values()
                .any(|r| r.as_ref().is_some_and(|r| r.live(now)))
            {
                return has_data(format!("KV rows in {kv_ns}"));
            }
            let mut live = false;
            self.reads()
                .scan_kv(tenant, &kv_ns, "", None, usize::MAX, &mut |k, row| {
                    if !flight.contains_key(k) && row.live(now) {
                        live = true;
                        return false;
                    }
                    true
                })
                .map_err(store_err)?;
            if live {
                return has_data(format!("KV rows in {kv_ns}"));
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The consumption engine's fence, on committed rows
// ---------------------------------------------------------------------------

/// Catalog row `key` of `tenant` in committed state.
fn committed_row<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    key: &str,
) -> crate::rsm::store::Result<Option<Value>> {
    Ok(r.kv(tenant, CATALOG_KV_NS, key)?
        .and_then(|row| serde_json::from_slice::<Value>(&row.value).ok()))
}

/// The refusal that sends a call to the group `w` names.
fn refuse_to(w: &WrongGroup) -> Refusal {
    Refusal::client(WRONG_GROUP, w.message())
}

/// The refusal of a call of `tenant`'s home while it moves.
fn home_pauses(tenant: &str) -> Refusal {
    Refusal::retry(
        "unavailable",
        format!("tenant {tenant:?}'s home is pausing while it moves to another sub-cluster"),
    )
}

/// [`Planner::namespace_here`] on committed rows, for the consumption engine,
/// which serves from committed state: `Ok(Err(refusal))` when namespace `ns`
/// of `tenant` lives in another group.
pub(crate) fn namespace_here_committed<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    ns: &str,
    queue: Option<&str>,
) -> crate::rsm::store::Result<Result<(), Refusal>> {
    Ok(match namespace_at(r, place, tenant, ns, queue)? {
        At::Here => Ok(()),
        At::Pausing => Err(home_pauses(tenant)),
        At::Elsewhere(w) => Err(refuse_to(&w)),
    })
}

/// Where this group's committed rows put a namespace.
enum At {
    Here,
    /// Here, in the tenant's home, which takes no write while it moves.
    Pausing,
    Elsewhere(WrongGroup),
}

fn namespace_at<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    ns: &str,
    queue: Option<&str>,
) -> crate::rsm::store::Result<At> {
    if !ns.is_empty() {
        let row = committed_row(r, tenant, &namespaces::namespace_key(ns))?;
        if let Some(p) = row.as_ref().and_then(PlacementRow::from_json) {
            let version = row
                .as_ref()
                .and_then(crate::rsm::moving::OwnerRow::from_json)
                .map(|o| o.version);
            return Ok(match place.judge(tenant, Some(p.group)) {
                Placed::Here => At::Here,
                Placed::Elsewhere(to) => At::Elsewhere(WrongGroup {
                    group: to,
                    namespace: Some(ns.to_string()),
                    queue: queue.map(str::to_string),
                    placed: true,
                    version,
                }),
            });
        }
    }
    if let Some(at) = home_at(r, place, tenant, queue)? {
        return Ok(at);
    }
    Ok(match place.judge(tenant, None) {
        Placed::Here => At::Here,
        Placed::Elsewhere(to) => At::Elsewhere(WrongGroup {
            group: to,
            namespace: (!ns.is_empty()).then(|| ns.to_string()),
            queue: queue.map(str::to_string),
            placed: false,
            version: None,
        }),
    })
}

/// Where the tenant's home is, by the row of its home in this group; `None`
/// when it has none here (the home never moved, or this group never had it).
fn home_at<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    queue: Option<&str>,
) -> crate::rsm::store::Result<Option<At>> {
    use crate::rsm::moving::Here;
    let Some(o) = owner_row_committed(r, tenant, "")? else {
        return Ok(None);
    };
    Ok(Some(match o.here(place.group) {
        Here::Active => At::Here,
        Here::Frozen { .. } => At::Pausing,
        Here::Moved { to } | Here::Arriving { from: to } | Here::Elsewhere { group: to } => {
            At::Elsewhere(WrongGroup {
                group: to,
                namespace: Some(String::new()),
                queue: queue.map(str::to_string),
                placed: true,
                version: Some(o.version),
            })
        }
    }))
}

/// Namespace `ns`'s owner row in committed state.
pub(crate) fn owner_row_committed<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    ns: &str,
) -> crate::rsm::store::Result<Option<crate::rsm::moving::OwnerRow>> {
    Ok(committed_row(r, tenant, &namespaces::namespace_key(ns))?
        .as_ref()
        .and_then(crate::rsm::moving::OwnerRow::from_json))
}

/// Whether a queue that a first contact makes in group `me` goes without its
/// name's label: `row`, the directory's row of the namespace that label names,
/// does not put it here, so the queue is not one of its queues. `home` is the
/// row of the tenant's home here.
///
/// Until 2026-12-23 a push asked only the flags, which list what a move left
/// or froze here, and a pop asked nothing. A queue made in the home under the
/// name of a namespace that lives elsewhere was labelled as that namespace's:
/// the home's next move left the queue behind, where no router looks for it.
///
/// A row of version 1 beside a home without a row was written by group number
/// where nothing has moved (`QUEEN_NAMESPACE_GROUPS`): the label stays as it
/// always was there.
pub(crate) fn label_not_here(
    row: Option<&crate::rsm::moving::OwnerRow>,
    home: Option<&crate::rsm::moving::OwnerRow>,
    me: usize,
) -> bool {
    row.is_some_and(|r| {
        (r.version > 1 || home.is_some()) && r.here(me) != crate::rsm::moving::Here::Active
    })
}

/// [`Planner::first_contact_label`] on committed rows, for the consumption
/// engine: the label of a queue that a pop makes here.
pub(crate) fn first_contact_label_committed<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    label: Option<String>,
) -> crate::rsm::store::Result<Option<String>> {
    let (row, home) = match label.as_deref() {
        None | Some("") => return Ok(label),
        Some(l) => (
            owner_row_committed(r, tenant, l)?,
            owner_row_committed(r, tenant, namespaces::DEFAULT)?,
        ),
    };
    let away = label_not_here(row.as_ref(), home.as_ref(), place.group);
    Ok(label.filter(|_| !away))
}

/// What this group's committed rows say of a queue it does not have.
pub(crate) enum AbsentQueue {
    /// It exists nowhere: the tenant's whole catalog is here, and no row
    /// names it. A first contact may make it.
    Nowhere,
    /// Its row in the catalog, which is here, gives it to this group, and it
    /// is gone: the row outlived it.
    Deleted,
    /// It would be here, in the tenant's home, which takes no write while it
    /// moves.
    Pausing,
    Elsewhere(WrongGroup),
    /// This group cannot tell: it is not the tenant's home, whose catalog
    /// says where a queue is (the group named). A group a namespace left
    /// forgets it whole once the copy it kept is deleted.
    Unknown(WrongGroup),
}

/// Where queue `queue` of `tenant`, which this group does not have, is.
pub(crate) fn absent_queue_committed<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    queue: &str,
) -> crate::rsm::store::Result<AbsentQueue> {
    let pausing = match home_at(r, place, tenant, Some(queue))? {
        Some(At::Here) => false,
        Some(At::Pausing) => true,
        Some(At::Elsewhere(w)) => return Ok(AbsentQueue::Elsewhere(w)),
        None if place.group != place.default_group(tenant) => {
            return Ok(AbsentQueue::Unknown(WrongGroup {
                group: place.default_group(tenant),
                namespace: None,
                queue: Some(queue.to_string()),
                placed: false,
                version: None,
            }))
        }
        None => false,
    };
    let Some(row) = committed_row(r, tenant, &namespaces::queue_key(queue))?
        .as_ref()
        .and_then(QueueRow::from_json)
    else {
        return Ok(match pausing {
            true => AbsentQueue::Pausing,
            false => AbsentQueue::Nowhere,
        });
    };
    Ok(
        match namespace_at(r, place, tenant, &row.namespace, Some(queue))? {
            At::Here => AbsentQueue::Deleted,
            At::Pausing => AbsentQueue::Pausing,
            At::Elsewhere(w) => AbsentQueue::Elsewhere(w),
        },
    )
}

/// A pop names queue `queue` of `tenant`, which does not exist in this
/// group: whether its first contact may make it, or the refusal that sends
/// the pop to the group that has it, or to the catalog that names that group
/// (`RaftFacade::pop_run` knows whether it was asked already). One that
/// exists here is here. Until 2026-12-22 a group that is not the tenant's
/// home answered such a pop empty: a consumer whose node still had the
/// catalog from before a move found nothing once the copy the move left was
/// deleted, whatever the queue held where it went.
pub(crate) fn absent_queue_here_committed<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    queue: &str,
) -> crate::rsm::store::Result<Result<bool, Refusal>> {
    Ok(match absent_queue_committed(r, place, tenant, queue)? {
        AbsentQueue::Nowhere => Ok(true),
        AbsentQueue::Deleted => Ok(false),
        AbsentQueue::Pausing => Err(home_pauses(tenant)),
        AbsentQueue::Elsewhere(w) | AbsentQueue::Unknown(w) => Err(refuse_to(&w)),
    })
}

/// Where namespace `ns` of `tenant` is read, when not here. A home that
/// moves is read until it has moved.
pub(crate) fn namespace_read_at<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    ns: &str,
) -> crate::rsm::store::Result<Option<WrongGroup>> {
    Ok(match namespace_at(r, place, tenant, ns, None)? {
        At::Here | At::Pausing => None,
        At::Elsewhere(w) => Some(w),
    })
}

/// Where the rows this group has of namespace `ns` are served from now, by
/// its owner row, or by the home's for a namespace with none of its own:
/// `None` for here. The rows of a namespace that is frozen are here: whole,
/// and as they stay until it moves. So are those of a queue made here with
/// the label of a namespace placed elsewhere.
pub(crate) fn rows_served_at<R: Reads + ?Sized>(
    r: &R,
    place: &GroupPlace,
    tenant: &str,
    ns: &str,
    queue: Option<&str>,
) -> crate::rsm::store::Result<Option<WrongGroup>> {
    use crate::rsm::moving::Here;
    let (of, row) = match owner_row_committed(r, tenant, ns)? {
        Some(row) => (ns, row),
        None => match owner_row_committed(r, tenant, "")? {
            Some(row) => ("", row),
            None => return Ok(None),
        },
    };
    let group = match row.here(place.group) {
        Here::Moved { to } => to,
        Here::Arriving { from } => from,
        Here::Active | Here::Frozen { .. } | Here::Elsewhere { .. } => return Ok(None),
    };
    Ok(Some(WrongGroup {
        group,
        namespace: Some(of.to_string()),
        queue: queue.map(str::to_string),
        placed: true,
        version: Some(row.version),
    }))
}
