//! Who owns what (`PLAN_GROUPS_AND_MOVES.md`, rule 3).
//!
//! A namespace changes sub-cluster by a move: its rows are copied into
//! another sub-cluster, and one record in its owner's log gives it away. Three
//! things must agree on what "its rows" are — the guard that keeps a frozen or
//! moved namespace still, the copy, and the cleanup — so one place says it:
//! this module. It answers two questions, each with an exhaustive `match` and
//! no catch-all arm, so a new kind of effect or a new keyspace does not build
//! until someone decides who owns it.
//!
//! - [`effect_owners`]: whose state an effect changes.
//! - [`keyspace_role`] and [`row_owner`]: what a stored row is — one of a
//!   namespace's rows, which a move copies; an index built from such rows,
//!   which a move rebuilds instead of copying; the group's own bookkeeping;
//!   or the node's, which is never replicated.
//!
//! # A namespace's objects
//!
//! - A queue is in the namespace its configuration is labelled with; a queue
//!   with no label is in the default namespace (the empty name). The label is
//!   what an operator sees and what a move carries: a queue configured into
//!   `billing`, or labelled `billing` by the first contact of
//!   `billing.invoices`, moves with `billing` (`planner/catalog.rs` judged
//!   both as data of the namespace already). A first contact never stamps the
//!   label of a namespace that is not active where it lands.
//! - Everything of a queue goes with it: its consumer groups, partitions,
//!   messages, cursors, dead letters, timers, dedup rows and counters. A
//!   discovery group, which names no queue, is in the namespace it discovers.
//! - A KV namespace is the namespace of the same name; the permits of a
//!   namespace's locks live in `queen-locks.<namespace>`, the default
//!   namespace's in `queen-locks`. The broker's own KV namespaces (the
//!   catalog, the steps across namespaces) are the group's.
//! - A stream query is its source queue's, and so is its state.
//! - An ephemeral queue's configuration carries its namespace label (default
//!   namespace when omitted) and moves with it.
//! - Request ids, flags, meta, quotas, traces and a tenant's totals are the
//!   group's: they stay where they were written. Segment locations are the
//!   node's, and so were the rows about segment files.

use std::cell::RefCell;
use std::collections::HashMap;

use crate::namespaces::{self, CATALOG_KV_NS, CROSS_KV_NS};
use crate::rsm::effect::{Effect, ImportedRow, Pid, QueueConfig};
use crate::rsm::store::keys::{self, CounterScope};
use crate::rsm::store::{rows, Keyspace, Reads, Result as StoreResult, StoreError, TypedReads};

/// One namespace of one tenant.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NsKey {
    pub tenant: String,
    /// The empty name is the default namespace.
    pub namespace: String,
}

impl NsKey {
    pub fn new(tenant: &str, namespace: &str) -> NsKey {
        NsKey {
            tenant: tenant.to_string(),
            namespace: namespace.to_string(),
        }
    }
}

/// Whose state something is.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Owner {
    /// One namespace's: moves with it.
    Namespace(NsKey),
    /// Every namespace of a tenant at once (a tenant purge).
    Tenant(String),
    /// The group's own: never moves.
    Group,
    /// The node's own, outside the replicated state.
    Node,
}

impl Owner {
    fn ns(tenant: &str, namespace: &str) -> Owner {
        Owner::Namespace(NsKey::new(tenant, namespace))
    }

    /// Whether this owner is, or includes, namespace `k`.
    pub fn covers(&self, k: &NsKey) -> bool {
        match self {
            Owner::Namespace(n) => n == k,
            Owner::Tenant(t) => *t == k.tenant,
            Owner::Group | Owner::Node => false,
        }
    }
}

/// What the owner of a row or an effect needs to know that the row or the
/// effect does not say. The planner answers from its overlay, apply from the
/// store it is writing, a copy from the store it reads.
pub trait OwnerReads {
    /// Whose a queue is that has no row here: the default namespace's, where
    /// a first contact makes it.
    fn missing_queue(&self, tenant: &str) -> Owner {
        Owner::ns(tenant, namespaces::DEFAULT)
    }
    /// The label of queue `queue` of `tenant`: `None` when no such queue
    /// exists, `Some(None)` for a queue with no label.
    fn queue_label(&self, tenant: &str, queue: &str) -> Option<Option<String>>;
    /// The tenant and queue of partition `pid`, when it exists.
    fn partition_queue(&self, pid: Pid) -> Option<(String, String)>;
    /// The namespace an alias row gives KV namespace `kv_ns` of `tenant`
    /// (part 5), when one does.
    fn kv_alias(&self, _tenant: &str, _kv_ns: &str) -> Option<String> {
        None
    }
    /// The namespace an alias row gives the locks of `name` of `tenant`
    /// (their permits in the default namespace's locks), when one does.
    fn lock_alias(&self, _tenant: &str, _name: &str) -> Option<String> {
        None
    }
    /// The row at `key` of keyspace `ks`, when one is there: what an
    /// imported delete removes, judged by its owner.
    fn row_value(&self, _ks: crate::rsm::store::Keyspace, _key: &[u8]) -> Option<Vec<u8>> {
        None
    }
    /// The namespace an ephemeral queue's stored configuration names (`None`
    /// when no configuration row exists; `Some(ns)` with `""` for default).
    fn eph_namespace(&self, tenant: &str, queue: &str) -> Option<String> {
        let raw = self.row_value(Keyspace::EphConfig, &keys::eph_config(tenant, queue))?;
        let row = rows::eph_config_decode(&raw).ok()?;
        Some(namespace_of_eph_options(&row.options))
    }
    /// Whether declared namespace `ns` (non-empty) has an explicit `ns/<ns>`
    /// placement row in `tenant`'s `queen-catalog`. Used when a tenant's home
    /// (`""`) is mid-move to determine whether an unplaced namespace belongs
    /// to the home move.
    fn has_placement(&self, _tenant: &str, _ns: &str) -> bool {
        false
    }
}

/// The namespace an ephemeral queue's stored options JSON names (`""` when
/// omitted, empty, or not valid JSON).
pub fn namespace_of_eph_options(options: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(options)
        .ok()
        .and_then(|v| {
            v.get("namespace")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_default()
}

/// The namespace a queue's configuration puts it in.
pub fn namespace_of_config(cfg: &QueueConfig) -> &str {
    cfg.namespace.as_deref().unwrap_or(namespaces::DEFAULT)
}

/// The namespace of queue `queue`: its label, the default namespace for a
/// queue with none or one that does not exist yet (a first contact makes it
/// there, a timer's fire too).
pub fn queue_owner(r: &dyn OwnerReads, tenant: &str, queue: &str) -> Owner {
    match r.queue_label(tenant, queue) {
        Some(label) => Owner::ns(tenant, label.as_deref().unwrap_or(namespaces::DEFAULT)),
        None => r.missing_queue(tenant),
    }
}

/// The owner of partition `pid`; the group's when it is gone (a delete in
/// chunks finishing a partition the group itself retired).
pub fn pid_owner(r: &dyn OwnerReads, pid: Pid) -> Owner {
    match r.partition_queue(pid) {
        Some((tenant, queue)) => queue_owner(r, &tenant, &queue),
        None => Owner::Group,
    }
}

/// The owner of key `key` (when known) of KV namespace `kv_ns` of `tenant`:
/// the namespace an alias gives the KV namespace, or the locks of the key's
/// name in the default namespace's locks; else the KV namespace's own.
pub fn kv_owner(r: &dyn OwnerReads, tenant: &str, kv_ns: &str, key: Option<&str>) -> Owner {
    if kv_ns == CATALOG_KV_NS || kv_ns == CROSS_KV_NS || namespaces::is_probe_kv(tenant, kv_ns) {
        return Owner::Group;
    }
    if let Some(ns) = r.kv_alias(tenant, kv_ns) {
        return Owner::ns(tenant, &ns);
    }
    if kv_ns == namespaces::LOCKS_KV_NS {
        if let Some(ns) = key
            .and_then(namespaces::lock_name_of_key)
            .and_then(|name| r.lock_alias(tenant, name))
        {
            return Owner::ns(tenant, &ns);
        }
    }
    Owner::ns(tenant, namespaces::namespace_of_kv_ns(kv_ns))
}

/// The namespace alias row `kind`/`name` of `tenant` names, committed.
pub fn alias_of<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    kind: &str,
    name: &str,
) -> StoreResult<Option<String>> {
    Ok(
        r.kv(tenant, CATALOG_KV_NS, &namespaces::alias_key(kind, name))?
            .and_then(|row| serde_json::from_slice::<serde_json::Value>(&row.value).ok())
            .and_then(|v| {
                v.get("namespace")
                    .and_then(|n| n.as_str())
                    .map(str::to_string)
            }),
    )
}

/// Every alias of `tenant` that names namespace `ns`: `(kind, name)`.
pub fn aliases_to<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    ns: &str,
) -> StoreResult<Vec<(String, String)>> {
    let mut out = Vec::new();
    r.scan_kv(
        tenant,
        CATALOG_KV_NS,
        "alias/",
        None,
        usize::MAX,
        &mut |key, row| {
            let named = serde_json::from_slice::<serde_json::Value>(&row.value)
                .ok()
                .and_then(|v| {
                    v.get("namespace")
                        .and_then(|n| n.as_str())
                        .map(str::to_string)
                });
            if named.as_deref() == Some(ns) {
                if let Some((kind, name)) = key.trim_start_matches("alias/").split_once('/') {
                    out.push((kind.to_string(), name.to_string()));
                }
            }
            true
        },
    )?;
    Ok(out)
}

/// The KV rows of namespace `k`, as `(KV namespace, key prefix)` scans: its
/// own KV namespace and locks, but not one an alias gives another namespace,
/// and the KV namespaces and lock names aliases give it.
pub fn kv_scopes_of<R: Reads + ?Sized>(r: &R, k: &NsKey) -> StoreResult<Vec<(String, String)>> {
    let mut out = Vec::new();
    for kv_ns in kv_namespaces_of(&k.namespace) {
        match alias_of(r, &k.tenant, namespaces::ALIAS_KV, &kv_ns)? {
            Some(other) if other != k.namespace => {}
            _ => out.push((kv_ns, String::new())),
        }
    }
    for (kind, name) in aliases_to(r, &k.tenant, &k.namespace)? {
        match kind.as_str() {
            namespaces::ALIAS_KV => out.push((name, String::new())),
            namespaces::ALIAS_LOCK => out.push((
                namespaces::LOCKS_KV_NS.to_string(),
                format!("{name}{}", crate::locks::SLOT_SEP),
            )),
            _ => {}
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Every owner whose state `e` changes, pushed onto `out` (one for most
/// effects; two for a configure that moves a queue's label).
pub fn effect_owners(e: &Effect, r: &dyn OwnerReads, out: &mut Vec<Owner>) {
    match e {
        Effect::Noop => out.push(Owner::Group),
        Effect::QueueUpsert { tenant, queue, cfg } => {
            let new = Owner::ns(tenant, namespace_of_config(cfg));
            if let Some(old_label) = r.queue_label(tenant, queue) {
                let old = Owner::ns(tenant, old_label.as_deref().unwrap_or(namespaces::DEFAULT));
                if old != new {
                    out.push(old);
                }
            }
            out.push(new);
        }
        Effect::QueueDelete { tenant, queue }
        | Effect::DlqInsert { tenant, queue, .. }
        | Effect::DlqDelete { tenant, queue, .. }
        | Effect::PartitionCreate { tenant, queue, .. }
        | Effect::TimerUpsert { tenant, queue, .. }
        | Effect::TimerDelete { tenant, queue, .. }
        | Effect::TimerBackoff { tenant, queue, .. } => out.push(queue_owner(r, tenant, queue)),
        Effect::GroupUpsert {
            tenant,
            queue,
            meta,
            ..
        } => {
            if queue.is_empty() {
                // A discovery group: the namespace it discovers.
                out.push(Owner::ns(tenant, &meta.namespace));
            } else {
                out.push(queue_owner(r, tenant, queue));
            }
        }
        Effect::GroupDelete { tenant, queue, .. } => {
            if queue.is_empty() {
                out.push(Owner::Tenant(tenant.clone()));
            } else {
                out.push(queue_owner(r, tenant, queue));
            }
        }
        Effect::PartitionDelete { pid }
        | Effect::Append { pid, .. }
        | Effect::CursorSet { pid, .. }
        | Effect::CursorDelete { pid, .. }
        | Effect::Watermark { pid, .. }
        | Effect::StreamsStatePut { pid, .. }
        | Effect::StreamsStateDelete { pid, .. } => out.push(pid_owner(r, *pid)),
        Effect::KvPut {
            tenant, ns, key, ..
        }
        | Effect::KvDelete {
            tenant, ns, key, ..
        } => out.push(kv_owner(r, tenant, ns, Some(key))),
        Effect::StreamsQueryUpsert { tenant, row, .. } => {
            out.push(queue_owner(r, tenant, &row.source_queue))
        }
        Effect::TenantPurge { tenant } => out.push(Owner::Tenant(tenant.clone())),
        Effect::EphemeralConfigSet {
            tenant,
            queue,
            options,
            ..
        } => {
            let new = Owner::ns(tenant, &namespace_of_eph_options(options));
            if let Some(old_ns) = r.eph_namespace(tenant, queue) {
                let old = Owner::ns(tenant, &old_ns);
                if old != new {
                    out.push(old);
                }
            }
            out.push(new);
        }
        Effect::EphemeralConfigDelete { tenant, queue } => {
            let ns = r.eph_namespace(tenant, queue).unwrap_or_default();
            out.push(Owner::ns(tenant, &ns));
        }
        // Bookkeeping of the group: partitions it already retired (their
        // queue is gone), its clock of request ids, its version, its members,
        // its flags and quotas, and traces, which stay where they were written.
        Effect::GarbageAdd { .. }
        | Effect::DeleteChunk { .. }
        | Effect::RequestIdsExpire { .. }
        | Effect::ClusterVersionSet { .. }
        | Effect::MembershipNote { .. }
        | Effect::FlagSet { .. }
        | Effect::QuotaSet { .. }
        | Effect::TraceAppend { .. }
        | Effect::TraceExpire { .. }
        | Effect::TraceRecord { .. }
        | Effect::TraceTrim { .. }
        | Effect::CountersRaise { .. } => out.push(Owner::Group),
        // A move's own effects write a namespace that is not active here:
        // the guard lets them through by kind (`rsm/moving.rs`).
        Effect::MoveUnindex { tenant, namespace }
        | Effect::MoveDrop {
            tenant, namespace, ..
        } => out.push(Owner::ns(tenant, namespace)),
        Effect::ImportRows { rows } => {
            let r = &Importing::new(r, rows);
            for row in rows {
                let Some(ks) = crate::rsm::store::Keyspace::ALL.get(row.ks as usize) else {
                    continue;
                };
                // A delete is judged by the row it removes (Gemini's review,
                // point 6): that row's namespace is the one it writes.
                let old = match &row.value {
                    Some(_) => None,
                    None => r.row_value(*ks, &row.key),
                };
                if let Some(v) = row.value.as_deref().or(old.as_deref()) {
                    if let Some(o) = row_owner(*ks, &row.key, v, r) {
                        if !out.contains(&o) {
                            out.push(o);
                        }
                    }
                }
            }
        }
    }
}

/// What the rows of an import are judged by: the queues and partitions the
/// import itself brings, then those that are here. A namespace's queue comes
/// with its groups and partitions, which only the queue's row says the owner
/// of. A queue that neither has says nothing of whose a row of it is, least of
/// all the default namespace's: no first contact made it.
struct Importing<'a> {
    here: &'a dyn OwnerReads,
    queues: RefCell<HashMap<(String, String), Option<Option<String>>>>,
    parts: RefCell<HashMap<Pid, Option<(String, String)>>>,
}

impl<'a> Importing<'a> {
    fn new(here: &'a dyn OwnerReads, import: &[ImportedRow]) -> Importing<'a> {
        let mut queues = HashMap::new();
        let mut parts = HashMap::new();
        for row in import {
            match imported_name(row) {
                Some(ImportedName::Queue(t, q, Some(label))) => {
                    queues.insert((t, q), Some(label));
                }
                Some(ImportedName::Partition(pid, Some(tq))) => {
                    parts.insert(pid, Some(tq));
                }
                // A delete is judged by the row it removes, which is here.
                _ => {}
            }
        }
        Importing {
            here,
            queues: RefCell::new(queues),
            parts: RefCell::new(parts),
        }
    }
}

impl OwnerReads for Importing<'_> {
    fn missing_queue(&self, _tenant: &str) -> Owner {
        Owner::Group
    }

    fn queue_label(&self, tenant: &str, queue: &str) -> Option<Option<String>> {
        let k = (tenant.to_string(), queue.to_string());
        let mut known = self.queues.borrow_mut();
        known
            .entry(k)
            .or_insert_with(|| self.here.queue_label(tenant, queue))
            .clone()
    }

    fn partition_queue(&self, pid: Pid) -> Option<(String, String)> {
        let mut known = self.parts.borrow_mut();
        known
            .entry(pid)
            .or_insert_with(|| self.here.partition_queue(pid))
            .clone()
    }

    fn kv_alias(&self, tenant: &str, kv_ns: &str) -> Option<String> {
        self.here.kv_alias(tenant, kv_ns)
    }

    fn lock_alias(&self, tenant: &str, name: &str) -> Option<String> {
        self.here.lock_alias(tenant, name)
    }

    fn row_value(&self, ks: Keyspace, key: &[u8]) -> Option<Vec<u8>> {
        self.here.row_value(ks, key)
    }

    fn has_placement(&self, tenant: &str, ns: &str) -> bool {
        self.here.has_placement(tenant, ns)
    }
}

/// What an imported row says that others are judged by.
pub(crate) enum ImportedName {
    /// Tenant, name and label of a queue (`None`: the queue goes).
    Queue(String, String, Option<Option<String>>),
    /// Id, and tenant and queue, of a partition (`None`: it goes).
    Partition(Pid, Option<(String, String)>),
}

/// The queue or partition that `row` brings or takes away; `None` for a row of
/// another keyspace, and for one that does not read as its keyspace's.
pub(crate) fn imported_name(row: &ImportedRow) -> Option<ImportedName> {
    let value = row.value.as_deref();
    match Keyspace::ALL.get(row.ks as usize)? {
        Keyspace::Queues => {
            let (t, at) = keys::read_name(&row.key, 0)?;
            let (q, _) = keys::read_name(&row.key, at)?;
            let cfg = value.map(rows::queue_decode).transpose().ok()?;
            Some(ImportedName::Queue(t, q, cfg.map(|c| c.namespace)))
        }
        Keyspace::Partitions => {
            let part = value.map(rows::partition_decode).transpose().ok()?;
            let named = part.map(|p| (p.tenant, p.queue));
            Some(ImportedName::Partition(keys::pid_of(&row.key)?, named))
        }
        _ => None,
    }
}

/// What the rows of a keyspace are, for a move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyspaceRole {
    /// A namespace's rows: copied by a move.
    Row,
    /// Built from rows of another keyspace: rebuilt where the rows arrive,
    /// never copied.
    Index,
    /// The group's own bookkeeping: never copied.
    Group,
    /// The node's own, outside the replicated state: never copied.
    Node,
}

/// [`KeyspaceRole`] of every keyspace.
pub fn keyspace_role(ks: Keyspace) -> KeyspaceRole {
    use KeyspaceRole::*;
    match ks {
        Keyspace::Queues
        | Keyspace::Groups
        | Keyspace::Partitions
        | Keyspace::Cursors
        | Keyspace::Pending
        | Keyspace::Dlq
        | Keyspace::Dedup
        | Keyspace::Txns
        | Keyspace::Counters
        | Keyspace::Kv
        | Keyspace::Timers
        | Keyspace::StreamsQueries
        | Keyspace::StreamsState
        | Keyspace::EphConfig => Row,
        Keyspace::PartitionsByKey
        | Keyspace::QueuePartitions
        | Keyspace::LeasesByWorker
        | Keyspace::DlqByPos
        | Keyspace::KvExpiry
        | Keyspace::TimersDue => Index,
        Keyspace::Meta
        | Keyspace::Garbage
        | Keyspace::RequestIds
        | Keyspace::RequestExpiry
        | Keyspace::Flags
        | Keyspace::Quotas
        | Keyspace::Traces
        | Keyspace::TraceNames
        | Keyspace::TraceExpiry => Group,
        Keyspace::PartitionFiles | Keyspace::SegLoc | Keyspace::Files => Node,
    }
}

/// The owner of one stored row, read from its key and its value. `None` when
/// the key or the value cannot be read as the keyspace's (a corrupt row: the
/// caller says so). Counters of a tenant are the group's, like every row of
/// a [`KeyspaceRole::Group`] keyspace.
pub fn row_owner(ks: Keyspace, key: &[u8], value: &[u8], r: &dyn OwnerReads) -> Option<Owner> {
    match keyspace_role(ks) {
        KeyspaceRole::Group => return Some(Owner::Group),
        KeyspaceRole::Node => return Some(Owner::Node),
        KeyspaceRole::Row | KeyspaceRole::Index => {}
    }
    let tenant_queue = |k: &[u8], at: usize| -> Option<(String, String, usize)> {
        let (t, at) = keys::read_name(k, at)?;
        let (q, at) = keys::read_name(k, at)?;
        Some((t, q, at))
    };
    Some(match ks {
        Keyspace::Queues => {
            let (t, _q, _) = tenant_queue(key, 0)?;
            let cfg = rows::queue_decode(value).ok()?;
            Owner::ns(&t, namespace_of_config(&cfg))
        }
        Keyspace::Groups => {
            let (t, q, _) = tenant_queue(key, 0)?;
            if q.is_empty() {
                let g = rows::group_decode(value).ok()?;
                Owner::ns(&t, &g.meta.namespace)
            } else {
                queue_owner(r, &t, &q)
            }
        }
        Keyspace::Pending
        | Keyspace::Dlq
        | Keyspace::Timers
        | Keyspace::PartitionsByKey
        | Keyspace::QueuePartitions => {
            let (t, q, _) = tenant_queue(key, 0)?;
            queue_owner(r, &t, &q)
        }
        Keyspace::Partitions => {
            let p = rows::partition_decode(value).ok()?;
            queue_owner(r, &p.tenant, &p.queue)
        }
        Keyspace::Cursors | Keyspace::Dedup | Keyspace::Txns | Keyspace::DlqByPos => {
            pid_owner(r, keys::read_u64(key, 0)?)
        }
        Keyspace::LeasesByWorker => {
            let (_w, pid, _g) = keys::leases_by_worker_parts(key)?;
            pid_owner(r, pid)
        }
        Keyspace::StreamsState => pid_owner(r, keys::read_u64(key, 16)?),
        Keyspace::StreamsQueries => {
            let (t, _) = keys::read_name(key, 0)?;
            let q = rows::streams_query_decode(value).ok()?;
            queue_owner(r, &t, &q.source_queue)
        }
        Keyspace::Kv => {
            let (t, kv_ns, k) = keys::kv_parts(key)?;
            kv_owner(r, &t, &kv_ns, Some(&k))
        }
        Keyspace::KvExpiry => {
            let kv_key = rows::kv_expiry_decode(value).ok()?;
            let (t, kv_ns, k) = keys::kv_parts(&kv_key)?;
            kv_owner(r, &t, &kv_ns, Some(&k))
        }
        Keyspace::TimersDue => {
            let (_due, t, q, _key) = keys::timers_due_parts(key)?;
            queue_owner(r, &t, &q)
        }
        Keyspace::Counters => match *key.first()? {
            s if s == CounterScope::Partition as u8 => pid_owner(r, keys::read_u64(key, 1)?),
            s if s == CounterScope::Queue as u8 || s == CounterScope::Group as u8 => {
                let (t, q, _) = tenant_queue(key, 1)?;
                if q.is_empty() {
                    Owner::Tenant(t)
                } else {
                    queue_owner(r, &t, &q)
                }
            }
            s if s == CounterScope::Tenant as u8 => Owner::Group,
            _ => return None,
        },
        Keyspace::EphConfig => {
            let (t, _q, _) = tenant_queue(key, 0)?;
            let row = rows::eph_config_decode(value).ok()?;
            Owner::ns(&t, &namespace_of_eph_options(&row.options))
        }
        Keyspace::Meta
        | Keyspace::Garbage
        | Keyspace::RequestIds
        | Keyspace::RequestExpiry
        | Keyspace::Flags
        | Keyspace::Quotas
        | Keyspace::Traces
        | Keyspace::TraceNames
        | Keyspace::TraceExpiry
        | Keyspace::PartitionFiles
        | Keyspace::SegLoc
        | Keyspace::Files => unreachable!("answered by the role above"),
    })
}

/// [`OwnerReads`] over a store's committed state.
pub struct StoreOwner<'a, R: Reads + ?Sized>(pub &'a R);

impl<R: Reads + ?Sized> OwnerReads for StoreOwner<'_, R> {
    fn queue_label(&self, tenant: &str, queue: &str) -> Option<Option<String>> {
        self.0
            .queue(tenant, queue)
            .ok()
            .flatten()
            .map(|c| c.namespace)
    }

    fn partition_queue(&self, pid: Pid) -> Option<(String, String)> {
        self.0
            .partition(pid)
            .ok()
            .flatten()
            .map(|p| (p.tenant, p.queue))
    }

    fn kv_alias(&self, tenant: &str, kv_ns: &str) -> Option<String> {
        alias_of(self.0, tenant, namespaces::ALIAS_KV, kv_ns)
            .ok()
            .flatten()
    }

    fn lock_alias(&self, tenant: &str, name: &str) -> Option<String> {
        alias_of(self.0, tenant, namespaces::ALIAS_LOCK, name)
            .ok()
            .flatten()
    }

    fn row_value(&self, ks: crate::rsm::store::Keyspace, key: &[u8]) -> Option<Vec<u8>> {
        self.0.get_raw(ks, key).ok().flatten().map(|v| v.to_vec())
    }

    fn has_placement(&self, tenant: &str, ns: &str) -> bool {
        if ns.is_empty() {
            return false;
        }
        self.0
            .kv(tenant, CATALOG_KV_NS, &namespaces::namespace_key(ns))
            .ok()
            .flatten()
            .is_some()
    }
}

// ---------------------------------------------------------------------------
// A namespace's rows
// ---------------------------------------------------------------------------

/// The KV namespaces of namespace `ns`: its own (when non-empty), its locks',
/// its connectors' runtime state, its feed streams', its Kafka topic records',
/// and its S3 sink state. The default namespace has no KV namespace of its own
/// name; its broker-prefixed state lives in `queen-locks`, `queen-pg`,
/// `queen-feed`, `queen-kafka` and `queen-s3`.
pub fn kv_namespaces_of(ns: &str) -> Vec<String> {
    let mut out = Vec::with_capacity(6);
    if !ns.is_empty() {
        out.push(ns.to_string());
    }
    out.push(namespaces::locks_kv_ns(ns));
    out.push(namespaces::pg_kv_ns(ns));
    out.push(namespaces::feed_kv_ns(ns));
    out.push(namespaces::kafka_kv_ns(ns));
    out.push(namespaces::s3_kv_ns(ns));
    out
}

/// The declared ephemeral queues of namespace `k`, read from `r`: every
/// ephemeral config row of the tenant whose options name the namespace.
pub fn eph_queues_of<R: Reads + ?Sized>(r: &R, k: &NsKey) -> StoreResult<Vec<String>> {
    let mut out = Vec::new();
    r.scan_raw(
        Keyspace::EphConfig,
        &[],
        &keys::eph_config_prefix(&k.tenant),
        usize::MAX,
        &mut |key, v| {
            if let (Some((_t, at)), Ok(row)) = (keys::read_name(key, 0), rows::eph_config_decode(v))
            {
                if let Some((q, _)) = keys::read_name(key, at) {
                    if namespace_of_eph_options(&row.options) == k.namespace {
                        out.push(q);
                    }
                }
            }
            true
        },
    )?;
    out.sort();
    Ok(out)
}

/// The queues of namespace `k`, read from `r`: every queue of the tenant whose
/// label is the namespace.
pub fn queues_of<R: Reads + ?Sized>(r: &R, k: &NsKey) -> StoreResult<Vec<String>> {
    let mut out = Vec::new();
    r.scan_queues(&k.tenant, usize::MAX, &mut |q, cfg| {
        if namespace_of_config(&cfg) == k.namespace {
            out.push(q.to_string());
        }
        true
    })?;
    Ok(out)
}

/// Every declared namespace of `tenant` that has an explicit `ns/<ns>`
/// placement row in `queen-catalog` (never `""`, which is the home row `ns/`).
pub fn placed_namespaces<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
) -> StoreResult<std::collections::HashSet<String>> {
    let mut out = std::collections::HashSet::new();
    r.scan_kv(
        tenant,
        CATALOG_KV_NS,
        "ns/",
        None,
        usize::MAX,
        &mut |key, _| {
            if let Some(ns) = key.strip_prefix("ns/") {
                if !ns.is_empty() {
                    out.insert(ns.to_string());
                }
            }
            true
        },
    )?;
    Ok(out)
}

/// Whether `key` inside `queen-catalog` is a tenant directory row that travels
/// with a tenant home move (`ns/<x>` for `x != ""`, `q/*`, `eph/*`, `alias/*`),
/// never `"ns/"` itself (which is the home move's own Rule 1 owner row).
pub fn is_home_catalog_key(key: &str) -> bool {
    (key.starts_with("ns/") && key.len() > 3)
        || key.starts_with("q/")
        || key.starts_with("eph/")
        || key.starts_with("alias/")
}

/// Whether `ns` is governed by `tenant`'s home (empty or has no `ns/<ns>` row).
pub fn is_unplaced(placed: &std::collections::HashSet<String>, ns: &str) -> bool {
    ns.is_empty() || !placed.contains(ns)
}

/// All queues of `tenant` that belong to its home move, sorted:
/// default-namespace queues, any queue whose label has no explicit
/// `ns/<label>` placement, and each queue without a row that has timers. The
/// first of them to fire makes the queue in the home ([`queue_owner`]). One
/// that the tenant's directory lists in a namespace with a placement is left
/// out: that namespace, and the queue's row, can be in the very group the home
/// goes to, where its timers are not the home's.
///
/// Until 2026-12-23 every queue without a row was left out. The home moved, and
/// its timers for such a queue stayed behind, where nothing fired or deleted
/// them. Both sides of the move left them out, so the compare said nothing.
///
/// One seek for each queue that has timers, whatever their number: a tenant can
/// have millions of them.
pub fn home_queues_of<R: Reads + ?Sized>(r: &R, tenant: &str) -> StoreResult<Vec<String>> {
    let placed = placed_namespaces(r, tenant)?;
    let mut out = Vec::new();
    r.scan_queues(tenant, usize::MAX, &mut |q, cfg| {
        if is_unplaced(&placed, namespace_of_config(&cfg)) {
            out.push(q.to_string());
        }
        true
    })?;
    let all = keys::timers_tenant_prefix(tenant);
    let mut from = all.clone();
    loop {
        let mut key: Option<Vec<u8>> = None;
        r.scan_raw(Keyspace::Timers, &from, &all, 1, &mut |k, _| {
            key = Some(k.to_vec());
            false
        })?;
        let Some(key) = key else { break };
        let (q, _) = keys::read_name(&key, all.len())
            .ok_or_else(|| StoreError::corrupt(Keyspace::Timers, "timer key"))?;
        from = crate::rsm::moving::past(keys::timers_prefix(tenant, &q));
        if r.queue(tenant, &q)?.is_some() {
            continue;
        }
        let listed = r
            .kv(tenant, CATALOG_KV_NS, &namespaces::queue_key(&q))?
            .and_then(|row| serde_json::from_slice::<serde_json::Value>(&row.value).ok())
            .and_then(|v| namespaces::QueueRow::from_json(&v));
        if listed.is_none_or(|l| is_unplaced(&placed, &l.namespace)) {
            out.push(q);
        }
    }
    out.sort();
    Ok(out)
}

/// Every lock name of `tenant` aliased to a placed namespace (`alias/lock/*`).
pub fn placed_lock_aliases<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    placed: &std::collections::HashSet<String>,
) -> StoreResult<std::collections::HashSet<String>> {
    let mut out = std::collections::HashSet::new();
    let prefix = format!("alias/{}/", namespaces::ALIAS_LOCK);
    r.scan_kv(
        tenant,
        CATALOG_KV_NS,
        &prefix,
        None,
        usize::MAX,
        &mut |key, row| {
            if let Some(name) = key.strip_prefix(&prefix) {
                let target = serde_json::from_slice::<serde_json::Value>(&row.value)
                    .ok()
                    .and_then(|v| {
                        v.get("namespace")
                            .and_then(|n| n.as_str())
                            .map(str::to_string)
                    });
                if target.as_deref().is_some_and(|ns| placed.contains(ns)) {
                    out.insert(name.to_string());
                }
            }
            true
        },
    )?;
    Ok(out)
}

/// Every KV namespace of `tenant` belonging to its home move: all broker
/// default-namespace KV namespaces plus every unplaced user KV namespace
/// present in `Keyspace::Kv` for `tenant` (excluding `queen-catalog`,
/// `queen-cross`, placed namespaces and their broker-prefixed siblings, and KV
/// namespaces aliased to placed namespaces).
pub fn home_kv_scopes_of<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
) -> StoreResult<Vec<(String, String)>> {
    let placed = placed_namespaces(r, tenant)?;
    let mut ns_set: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for kv_ns in kv_namespaces_of(namespaces::DEFAULT) {
        match alias_of(r, tenant, namespaces::ALIAS_KV, &kv_ns)? {
            Some(other) if placed.contains(&other) => {}
            _ => {
                ns_set.insert(kv_ns);
            }
        }
    }
    let prefix = keys::kv_tenant_prefix(tenant);
    let mut seen_kv_ns: std::collections::HashSet<String> = std::collections::HashSet::new();
    r.scan_raw(Keyspace::Kv, &[], &prefix, usize::MAX, &mut |key, _| {
        if let Some((_, kv_ns, _)) = keys::kv_parts(key) {
            seen_kv_ns.insert(kv_ns);
        }
        true
    })?;
    for kv_ns in seen_kv_ns {
        if kv_ns == CATALOG_KV_NS || kv_ns == namespaces::CROSS_KV_NS {
            continue;
        }
        let owner_ns = match alias_of(r, tenant, namespaces::ALIAS_KV, &kv_ns)? {
            Some(aliased) => aliased,
            None => namespaces::namespace_of_kv_ns(&kv_ns).to_string(),
        };
        if is_unplaced(&placed, &owner_ns) {
            ns_set.insert(kv_ns);
        }
    }
    Ok(ns_set.into_iter().map(|ns| (ns, String::new())).collect())
}

/// Queues included in a move of `k`: `home_queues_of` for a tenant home move
/// (`k.namespace.is_empty()`), else `queues_of`.
pub fn move_queues_of<R: Reads + ?Sized>(r: &R, k: &NsKey) -> StoreResult<Vec<String>> {
    if k.namespace.is_empty() {
        home_queues_of(r, &k.tenant)
    } else {
        queues_of(r, k)
    }
}

/// Every [`KeyspaceRole::Row`] row of a move of `k`: for a declared namespace
/// (`!k.namespace.is_empty()`), delegates to [`for_each_row`]; for a tenant
/// home move (`k.namespace.is_empty()`), walks all unplaced queues, unplaced KV
/// namespaces, unplaced discovery groups, unplaced ephemeral queue configs, and
/// (when `include_catalog` is true) `queen-catalog` directory rows.
pub fn move_for_each_row<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    extra_kv: &[String],
    include_catalog: bool,
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
) -> StoreResult<bool> {
    if !k.namespace.is_empty() {
        return for_each_row(r, k, extra_kv, f);
    }
    let placed = placed_namespaces(r, &k.tenant)?;
    let placed_locks = placed_lock_aliases(r, &k.tenant, &placed)?;
    let mut go = true;
    let queues = home_queues_of(r, &k.tenant)?;
    let query_ids = crate::rsm::moving::query_ids_of(r, k, &queues)?;
    for q in &queues {
        let qk = keys::queues(&k.tenant, q);
        one(r, Keyspace::Queues, &qk, f, &mut go)?;
        scan_into(
            r,
            Keyspace::Groups,
            &keys::groups_prefix(&k.tenant, q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Pending,
            &keys::queues(&k.tenant, q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Dlq,
            &keys::dlq_prefix(&k.tenant, q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Timers,
            &keys::timers_prefix(&k.tenant, q),
            f,
            &mut go,
        )?;
        let mut qc = vec![CounterScope::Queue as u8];
        keys::push_name(&mut qc, &k.tenant);
        keys::push_name(&mut qc, q);
        scan_into(r, Keyspace::Counters, &qc, f, &mut go)?;
        let mut gc = vec![CounterScope::Group as u8];
        keys::push_name(&mut gc, &k.tenant);
        keys::push_name(&mut gc, q);
        scan_into(r, Keyspace::Counters, &gc, f, &mut go)?;
        let mut pids = Vec::new();
        r.scan_queue_partitions(&k.tenant, q, None, usize::MAX, &mut |p| {
            pids.push(p);
            true
        })?;
        for pid in pids {
            one(r, Keyspace::Partitions, &keys::pid_key(pid), f, &mut go)?;
            scan_into(r, Keyspace::Cursors, &keys::cursors_prefix(pid), f, &mut go)?;
            scan_into(r, Keyspace::Dedup, &keys::dedup_prefix(pid), f, &mut go)?;
            scan_into(r, Keyspace::Txns, &keys::txns_prefix(pid), f, &mut go)?;
            scan_into(
                r,
                Keyspace::Counters,
                &keys::counter_partition_prefix(pid),
                f,
                &mut go,
            )?;
            for id in &query_ids {
                scan_into(
                    r,
                    Keyspace::StreamsState,
                    &keys::streams_state_prefix(id, pid),
                    f,
                    &mut go,
                )?;
            }
        }
    }
    for id in &query_ids {
        one(
            r,
            Keyspace::StreamsQueries,
            &keys::streams_query(&k.tenant, id),
            f,
            &mut go,
        )?;
    }
    let mut scopes = home_kv_scopes_of(r, &k.tenant)?;
    scopes.extend(extra_kv.iter().map(|ns| (ns.clone(), String::new())));
    for (kv_ns, prefix) in scopes {
        if !go {
            break;
        }
        if kv_ns == namespaces::LOCKS_KV_NS && !placed_locks.is_empty() {
            r.scan_raw(
                Keyspace::Kv,
                &[],
                &keys::kv(&k.tenant, &kv_ns, &prefix),
                usize::MAX,
                &mut |key, v| {
                    let skip = keys::kv_parts(key)
                        .and_then(|(_, _, kk)| {
                            namespaces::lock_name_of_key(&kk).map(|n| placed_locks.contains(n))
                        })
                        .unwrap_or(false);
                    if !skip {
                        go = f(Keyspace::Kv, key, v);
                    }
                    go
                },
            )?;
        } else {
            scan_into(
                r,
                Keyspace::Kv,
                &keys::kv(&k.tenant, &kv_ns, &prefix),
                f,
                &mut go,
            )?;
        }
    }
    if include_catalog && go {
        r.scan_raw(
            Keyspace::Kv,
            &[],
            &keys::kv(&k.tenant, CATALOG_KV_NS, ""),
            usize::MAX,
            &mut |key, v| {
                let ours = keys::kv_parts(key).is_some_and(|(_, _, kk)| is_home_catalog_key(&kk));
                if ours {
                    go = f(Keyspace::Kv, key, v);
                }
                go
            },
        )?;
    }
    let mut disc = Vec::new();
    r.scan_raw(
        Keyspace::Groups,
        &[],
        &keys::groups_prefix(&k.tenant, ""),
        usize::MAX,
        &mut |key, v| {
            if let Ok(g) = rows::group_decode(v) {
                if is_unplaced(&placed, &g.meta.namespace) {
                    disc.push((key.to_vec(), v.to_vec()));
                }
            }
            true
        },
    )?;
    for (key, v) in disc {
        if go {
            go = f(Keyspace::Groups, &key, &v);
        }
    }
    let mut ephs = Vec::new();
    r.scan_raw(
        Keyspace::EphConfig,
        &[],
        &keys::eph_config_prefix(&k.tenant),
        usize::MAX,
        &mut |key, v| {
            if let Ok(row) = rows::eph_config_decode(v) {
                if is_unplaced(&placed, &namespace_of_eph_options(&row.options)) {
                    ephs.push((key.to_vec(), v.to_vec()));
                }
            }
            true
        },
    )?;
    for (key, v) in ephs {
        if go {
            go = f(Keyspace::EphConfig, &key, &v);
        }
    }
    Ok(go)
}

/// Indexed rows of a move of `k` (`MoveUnindex`): for a tenant home move
/// (`k.namespace.is_empty()`), unindexes all unplaced queues and unplaced KV
/// namespaces; otherwise delegates to [`for_each_indexed_row`].
pub fn move_for_each_indexed_row<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
) -> StoreResult<bool> {
    if !k.namespace.is_empty() {
        return for_each_indexed_row(r, k, f);
    }
    let placed = placed_namespaces(r, &k.tenant)?;
    let placed_locks = placed_lock_aliases(r, &k.tenant, &placed)?;
    let mut go = true;
    for q in home_queues_of(r, &k.tenant)? {
        scan_into(
            r,
            Keyspace::Pending,
            &keys::queues(&k.tenant, &q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Timers,
            &keys::timers_prefix(&k.tenant, &q),
            f,
            &mut go,
        )?;
        let mut pids = Vec::new();
        r.scan_queue_partitions(&k.tenant, &q, None, usize::MAX, &mut |p| {
            pids.push(p);
            true
        })?;
        for pid in pids {
            scan_into(r, Keyspace::Cursors, &keys::cursors_prefix(pid), f, &mut go)?;
        }
    }
    for (kv_ns, prefix) in home_kv_scopes_of(r, &k.tenant)? {
        if !go {
            break;
        }
        if kv_ns == namespaces::LOCKS_KV_NS && !placed_locks.is_empty() {
            r.scan_raw(
                Keyspace::Kv,
                &[],
                &keys::kv(&k.tenant, &kv_ns, &prefix),
                usize::MAX,
                &mut |key, v| {
                    let skip = keys::kv_parts(key)
                        .and_then(|(_, _, kk)| {
                            namespaces::lock_name_of_key(&kk).map(|n| placed_locks.contains(n))
                        })
                        .unwrap_or(false);
                    if !skip {
                        go = f(Keyspace::Kv, key, v);
                    }
                    go
                },
            )?;
        } else {
            scan_into(
                r,
                Keyspace::Kv,
                &keys::kv(&k.tenant, &kv_ns, &prefix),
                f,
                &mut go,
            )?;
        }
    }
    Ok(go)
}

/// Every [`KeyspaceRole::Row`] row of namespace `k`, in a fixed order —
/// queue by queue, then KV — with prefix scans only: `f(keyspace, key, value)`
/// for each, until it returns false. `extra_kv` adds KV namespaces an alias
/// gives it. Returns whether the walk ran to the end.
///
/// What a move copies is exactly this, and what the compare digests.
pub fn for_each_row<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    extra_kv: &[String],
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
) -> StoreResult<bool> {
    let mut go = true;
    let queues = queues_of(r, k)?;
    let mut query_ids: Vec<[u8; 16]> = Vec::new();
    r.scan_streams_queries(&k.tenant, usize::MAX, &mut |id, row| {
        if queues.iter().any(|q| *q == row.source_queue) {
            query_ids.push(id);
        }
        true
    })?;
    for q in &queues {
        let qk = keys::queues(&k.tenant, q);
        one(r, Keyspace::Queues, &qk, f, &mut go)?;
        scan_into(
            r,
            Keyspace::Groups,
            &keys::groups_prefix(&k.tenant, q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Pending,
            &keys::queues(&k.tenant, q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Dlq,
            &keys::dlq_prefix(&k.tenant, q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Timers,
            &keys::timers_prefix(&k.tenant, q),
            f,
            &mut go,
        )?;
        let mut qc = vec![CounterScope::Queue as u8];
        keys::push_name(&mut qc, &k.tenant);
        keys::push_name(&mut qc, q);
        scan_into(r, Keyspace::Counters, &qc, f, &mut go)?;
        let mut gc = vec![CounterScope::Group as u8];
        keys::push_name(&mut gc, &k.tenant);
        keys::push_name(&mut gc, q);
        scan_into(r, Keyspace::Counters, &gc, f, &mut go)?;
        let mut pids = Vec::new();
        r.scan_queue_partitions(&k.tenant, q, None, usize::MAX, &mut |p| {
            pids.push(p);
            true
        })?;
        for pid in pids {
            one(r, Keyspace::Partitions, &keys::pid_key(pid), f, &mut go)?;
            scan_into(r, Keyspace::Cursors, &keys::cursors_prefix(pid), f, &mut go)?;
            scan_into(r, Keyspace::Dedup, &keys::dedup_prefix(pid), f, &mut go)?;
            scan_into(r, Keyspace::Txns, &keys::txns_prefix(pid), f, &mut go)?;
            scan_into(
                r,
                Keyspace::Counters,
                &keys::counter_partition_prefix(pid),
                f,
                &mut go,
            )?;
            for id in &query_ids {
                scan_into(
                    r,
                    Keyspace::StreamsState,
                    &keys::streams_state_prefix(id, pid),
                    f,
                    &mut go,
                )?;
            }
        }
    }
    for id in &query_ids {
        one(
            r,
            Keyspace::StreamsQueries,
            &keys::streams_query(&k.tenant, id),
            f,
            &mut go,
        )?;
    }
    let mut scopes = kv_scopes_of(r, k)?;
    scopes.extend(extra_kv.iter().map(|ns| (ns.clone(), String::new())));
    for (kv_ns, prefix) in scopes {
        scan_into(
            r,
            Keyspace::Kv,
            &keys::kv(&k.tenant, &kv_ns, &prefix),
            f,
            &mut go,
        )?;
    }
    // Discovery groups of the namespace (no queue): their rows sit under the
    // tenant with an empty queue name.
    let mut disc = Vec::new();
    r.scan_raw(
        Keyspace::Groups,
        &[],
        &keys::groups_prefix(&k.tenant, ""),
        usize::MAX,
        &mut |key, v| {
            if let Ok(g) = rows::group_decode(v) {
                if g.meta.namespace == k.namespace {
                    disc.push((key.to_vec(), v.to_vec()));
                }
            }
            true
        },
    )?;
    for (key, v) in disc {
        if go {
            go = f(Keyspace::Groups, &key, &v);
        }
    }
    // Declared ephemeral queues of the namespace.
    let mut ephs = Vec::new();
    r.scan_raw(
        Keyspace::EphConfig,
        &[],
        &keys::eph_config_prefix(&k.tenant),
        usize::MAX,
        &mut |key, v| {
            if let Ok(row) = rows::eph_config_decode(v) {
                if namespace_of_eph_options(&row.options) == k.namespace {
                    ephs.push((key.to_vec(), v.to_vec()));
                }
            }
            true
        },
    )?;
    for (key, v) in ephs {
        if go {
            go = f(Keyspace::EphConfig, &key, &v);
        }
    }
    Ok(go)
}

/// `f` over every row of `ks` under `prefix`, while `go` holds.
/// The rows of namespace `k` that carry an index of their own, and only
/// those: its pending rows and timers (per queue), its cursors (per
/// partition, a worker's lease), and its KV rows (an expiry). What a move's
/// give-away takes the indexes of ([`crate::rsm::apply`] `move_unindex`),
/// without walking the rows that carry none — dedup, transactions, counters,
/// partitions — which are most of a busy namespace.
pub fn for_each_indexed_row<R: Reads + ?Sized>(
    r: &R,
    k: &NsKey,
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
) -> StoreResult<bool> {
    let mut go = true;
    for q in queues_of(r, k)? {
        scan_into(
            r,
            Keyspace::Pending,
            &keys::queues(&k.tenant, &q),
            f,
            &mut go,
        )?;
        scan_into(
            r,
            Keyspace::Timers,
            &keys::timers_prefix(&k.tenant, &q),
            f,
            &mut go,
        )?;
        let mut pids = Vec::new();
        r.scan_queue_partitions(&k.tenant, &q, None, usize::MAX, &mut |p| {
            pids.push(p);
            true
        })?;
        for pid in pids {
            scan_into(r, Keyspace::Cursors, &keys::cursors_prefix(pid), f, &mut go)?;
        }
    }
    for (kv_ns, prefix) in kv_scopes_of(r, k)? {
        scan_into(
            r,
            Keyspace::Kv,
            &keys::kv(&k.tenant, &kv_ns, &prefix),
            f,
            &mut go,
        )?;
    }
    Ok(go)
}

fn scan_into<R: Reads + ?Sized>(
    r: &R,
    ks: Keyspace,
    prefix: &[u8],
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
    go: &mut bool,
) -> StoreResult<()> {
    if !*go {
        return Ok(());
    }
    r.scan_raw(ks, &[], prefix, usize::MAX, &mut |key, v| {
        *go = f(ks, key, v);
        *go
    })?;
    Ok(())
}

/// `f` over the one row of `ks` at `key`, when it exists and `go` holds.
fn one<R: Reads + ?Sized>(
    r: &R,
    ks: Keyspace,
    key: &[u8],
    f: &mut dyn FnMut(Keyspace, &[u8], &[u8]) -> bool,
    go: &mut bool,
) -> StoreResult<()> {
    if !*go {
        return Ok(());
    }
    if let Some(v) = r.get_raw(ks, key)?.map(<[u8]>::to_vec) {
        *go = f(ks, key, &v);
    }
    Ok(())
}
