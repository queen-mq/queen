//! Namespaces: the unit that commits together, and the raft group each one
//! lives in (`PLAN_NAMESPACES.md`).
//!
//! # What a namespace is
//!
//! Every queue, KV namespace, timer and lock belongs to exactly one namespace
//! of its tenant. A step inside one namespace is one entry in one group's log,
//! as every step is today; the namespace is the unit an application chooses so
//! that what must commit together lives together. The default namespace is the
//! empty name, [`DEFAULT`]: everything that never names one, which is every
//! object a cluster held before namespaces existed. It lives in the tenant's
//! group as it always did (`QUEEN_TENANT_GROUPS`, else the hash of the tenant,
//! `rsm::facade::groups::group_of`).
//!
//! - A queue is in a namespace only when its configure names one
//!   (`.namespace()`): that configure makes it in the namespace's group. Every
//!   other queue, every queue a first contact makes (a push, a timer, a pop),
//!   is in the default namespace, in the default group. A queue's name says
//!   nothing about its namespace (the label a first contact stamps from the
//!   name, `billing.invoices` → `billing`, stays a label: discovery pops, the
//!   console). A queue configured into a namespace of another group than the
//!   default has a catalog row there ([`queue_key`]), written BEFORE the queue
//!   is made and removed when it is deleted: the default group refuses to make
//!   it, and every router finds it.
//! - A KV op is in the namespace its `ns` names, the same string, except the
//!   broker's own KV namespaces ([`namespace_of_kv_ns`]).
//! - A lock or a semaphore is in the namespace its call names; its rows live
//!   in that namespace's own KV namespace for permits ([`locks_kv_ns`]).
//! - Timers, consumer groups, cursors and dead letters are in their queue's.
//!
//! # The rules every node applies alone
//!
//! Routing must not cost a round trip, so what a request already carries says
//! where it goes:
//!
//! - a partition id carries its group: group `g` ≥ 1 numbers its partitions
//!   from [`pid_floor`]`(g)`, and [`group_of_pid`] reads it back;
//! - a lease id carries its group: group `g` ≥ 1 mints [`tag_lease`]`(g, …)`,
//!   and [`group_of_lease`] reads it back;
//! - a name with neither (a queue, a KV namespace) is looked up in the
//!   tenant's catalog, which the router caches.
//!
//! An id below the ranges, and a lease without a tag, are of the group that
//! `QUEEN_RAFT_GROUPS` and `QUEEN_TENANT_GROUPS` place the tenant in, as every
//! id a cluster gave out before namespaces is.
//!
//! An id says which group gave it out. A partition and its leases move with
//! their namespace and keep their ids, so the group of an id is only the first
//! one to ask. One that does not have the partition says so
//! ([`UNKNOWN_PARTITION`]), and the router finds the one that has it
//! (`rsm/facade/groups/nsroute/acks.rs`).
//!
//! # The catalog
//!
//! Rows of an ordinary KV namespace, [`CATALOG_KV_NS`], in the tenant's default
//! group, the way locks live in `queen-locks` (`crate::locks`): an operator
//! reads them through the KV routes. [`namespace_key`] names a declared
//! namespace's row, whose value is its group ([`PlacementRow`]); [`queue_key`]
//! names a queue's row, whose value is its namespace ([`QueueRow`]). A
//! namespace's row changes when the namespace moves, and a queue's row goes
//! with the queue. A router caches them, and what it has can be old by any age:
//! it only sends a call by them, and a group refuses a write to an object that
//! lives elsewhere ([`WRONG_GROUP`]), which sends the router back to the
//! catalog. For the name of a queue that is made, a router asks the default
//! group (`rsm/facade/groups/nsroute/names.rs`).

use std::collections::HashMap;
use std::sync::Arc;

/// The default namespace: every object that names none.
pub const DEFAULT: &str = "";

/// The KV namespace of a tenant's catalog, in its default group.
pub const CATALOG_KV_NS: &str = "queen-catalog";

/// The KV namespace of the permits of the default namespace's locks, as
/// `crate::locks` has always written them.
pub const LOCKS_KV_NS: &str = "queen-locks";

/// The prefix of the KV namespaces that hold the permits of a declared
/// namespace's locks: `queen-locks.<namespace>`.
pub const LOCKS_KV_NS_PREFIX: &str = "queen-locks.";

/// The KV namespace of the Postgres/MySQL connectors' configuration documents
/// (`SYSTEM_TENANT`) and default-namespace runtime state (`pointer`, `lease`).
pub const PG_KV_NS: &str = "queen-pg";

/// The prefix of a declared namespace's connector runtime KV namespace:
/// `queen-pg.<namespace>`. Shorter than [`LOCKS_KV_NS_PREFIX`], so every
/// [`valid_name`] fits the 64-byte KV namespace ceiling.
pub const PG_KV_NS_PREFIX: &str = "queen-pg.";

/// The KV namespace of default-namespace feed stream state (positions,
/// layouts, descriptions and snapshots).
pub const FEED_KV_NS: &str = "queen-feed";

/// The prefix of a declared namespace's feed stream KV namespace:
/// `queen-feed.<namespace>`. Shorter than [`LOCKS_KV_NS_PREFIX`], so every
/// [`valid_name`] fits the 64-byte KV namespace ceiling.
pub const FEED_KV_NS_PREFIX: &str = "queen-feed.";

/// The KV namespace of the Kafka facade's coordinator state (consumer group
/// index, live presence, transactions) and default-namespace topic records.
pub const KAFKA_KV_NS: &str = "queen-kafka";

/// The prefix of a declared namespace's Kafka topic records KV namespace:
/// `queen-kafka.<namespace>`. Same 12-byte length as [`LOCKS_KV_NS_PREFIX`],
/// so every [`valid_name`] fits the 64-byte KV namespace ceiling.
pub const KAFKA_KV_NS_PREFIX: &str = "queen-kafka.";

/// The KV namespace of default-namespace S3 data-lake sink state (leases,
/// intents, commit pointers) and node presence rows.
pub const S3_KV_NS: &str = "queen-s3";

/// The prefix of a declared namespace's S3 sink KV namespace:
/// `queen-s3.<namespace>`. Shorter than [`LOCKS_KV_NS_PREFIX`], so every
/// [`valid_name`] fits the 64-byte KV namespace ceiling.
pub const S3_KV_NS_PREFIX: &str = "queen-s3.";

/// The longest namespace name. A KV namespace is at most 64 bytes, and a
/// namespace's locks live in `queen-locks.<namespace>`, 12 bytes more (the
/// longest of the broker's `<prefix>.<namespace>` KV prefixes).
pub const MAX_NAME_LEN: usize = 64 - LOCKS_KV_NS_PREFIX.len();

/// The KV namespace of steps across namespaces (phase 3,
/// `rsm::planner::cross`): in each group a step touches, its prepared part
/// (`p/<step>`), its holds on the keys it writes, checks or reads
/// (`h/<kv ns>/<key>`) and its finished mark (`f/<step>`); in its decision
/// group (the lowest of its groups), its decision (`d/<step>`). Written only
/// by the cross-step commands.
pub const CROSS_KV_NS: &str = "queen-cross";

/// The KV namespace of the operator's write probe
/// ([`crate::rsm::facade::Rsm::raft_probe`]), in its own tenant
/// ([`crate::config::PROBE_TENANT`]) only: like the steps' rows, each raft
/// group's own, so the probe commits in the group it is sent to. A client's
/// write to it is refused.
pub const PROBE_KV_NS: &str = "queen-probe";

/// Whether a KV op of `tenant` on `kv_ns` is the operator's probe: a row of
/// the group it is written in, of no namespace.
pub fn is_probe_kv(tenant: &str, kv_ns: &str) -> bool {
    kv_ns == PROBE_KV_NS && tenant == crate::config::PROBE_TENANT
}

/// The tenant whose `queen-cross` rows list every group's prepared steps
/// (`p/<step>` → `{"tenant", "deadlineUs"}`), so the group router finds the
/// ones whose router went away without a tenant to look under. No client
/// addresses it (`crate::config::is_reserved_tenant`).
pub const CROSS_INDEX_TENANT: &str = "00000000-0000-0000-0000-00000000fffc";

/// A step's prepared part in a group.
pub fn cross_prep_key(step: &str) -> String {
    format!("p/{step}")
}

/// A step's hold on KV key `key` of KV namespace `kv_ns`.
pub fn cross_hold_key(kv_ns: &str, key: &str) -> String {
    format!("h/{kv_ns}/{key}")
}

/// A step's hold on partition `partition` of queue `queue`: the partitions a
/// part pushes to are held like the keys it writes, so two steps never append
/// to the same two partitions of two groups in opposite orders.
pub fn cross_part_hold_key(queue: &str, partition: &str) -> String {
    format!("q/{queue}/{partition}")
}

/// A step's decision, in its decision group.
pub fn cross_decision_key(step: &str) -> String {
    format!("d/{step}")
}

/// A step's finished mark in a group.
pub fn cross_done_key(step: &str) -> String {
    format!("f/{step}")
}

/// A step's pin on the cursor of consumer group `group` on partition `pid`,
/// in [`CROSS_INDEX_TENANT`]: the part its prepare reserved, which a leader
/// that begins to lead holds for it until its finish
/// (`crate::rsm::consume::steps`).
pub fn cross_pin_key(pid: u64, group: &str) -> String {
    format!("a/{pid}/{group}")
}

/// How many parts of steps across namespaces are open (prepared, not yet
/// finished) on namespace `namespace` of the tenant, in this group: a part
/// finishes into its namespaces, so a move's freeze waits for none
/// (`crate::rsm::planner::cross`).
pub fn cross_open_key(namespace: &str) -> String {
    format!("o/{namespace}")
}

/// The pins' prefix ([`cross_pin_key`]).
pub const CROSS_PIN_PREFIX: &str = "a/";

/// `(pid, group)` of a pin's key, or `None` for another key.
pub fn parse_cross_pin_key(key: &str) -> Option<(u64, &str)> {
    let rest = key.strip_prefix(CROSS_PIN_PREFIX)?;
    let (pid, group) = rest.split_once('/')?;
    Some((pid.parse().ok()?, group))
}

/// The refusal of a write that reached a group its namespace does not live in:
/// retryable, the router looks the namespace up again and sends it on.
pub const WRONG_GROUP: &str = "wrong_group";

/// The refusal of a feed read whose position is from before the namespace came
/// to this group: the group that gave it reads on from the copy it keeps. The
/// message is a [`WrongGroup::message`]; the router alone sees it.
pub const FEED_BEFORE: &str = "feed_before_move";

/// The refusal of a feed read whose position is from before a move, with the
/// copy the move left behind deleted.
pub const FEED_GONE: &str = "feed_position_gone";

/// The `code` of an ack, and of a transaction, that names a partition this
/// raft group does not have. The group did nothing with it, and cannot tell
/// where the partition is: the router asks the other groups. In an answer to a
/// client it says that no group has it: the partition was deleted, or the id
/// was never one.
pub const UNKNOWN_PARTITION: &str = "unknown_partition";

/// The refusal of a call whose objects live in more than one sub-cluster: a KV
/// call, a timer call, a stream whose queues do, or a feed that names or selects
/// such queues.
pub const CROSS_NAMESPACE: &str = "cross_namespace";

/// Whether `name` may name a declared namespace: a KV namespace's characters
/// (`^[a-z0-9][a-z0-9._-]*$`), at most [`MAX_NAME_LEN`] bytes, and none of the
/// broker's own `queen-` names. The default namespace is never declared.
pub fn valid_name(name: &str) -> bool {
    let b = name.as_bytes();
    if b.is_empty() || b.len() > MAX_NAME_LEN || name.starts_with("queen-") {
        return false;
    }
    let first_ok = b[0].is_ascii_lowercase() || b[0].is_ascii_digit();
    first_ok
        && b.iter().all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'_' | b'-')
        })
}

// ---------------------------------------------------------------------------
// A group's place among the node's groups
// ---------------------------------------------------------------------------

/// What one raft group knows of its place: its number, how many groups place
/// tenants (`QUEEN_RAFT_GROUPS`, the first ones), and the tenants pinned to a
/// group (`QUEEN_TENANT_GROUPS`). Every group after the tenant groups is a
/// NAMESPACE group (`QUEEN_NAMESPACE_GROUPS`): it is no tenant's default and
/// holds only the namespaces declared in it.
#[derive(Clone, Debug)]
pub struct GroupPlace {
    pub group: usize,
    pub tenant_groups: usize,
    pub pins: Arc<HashMap<String, usize>>,
}

impl Default for GroupPlace {
    fn default() -> GroupPlace {
        GroupPlace::single()
    }
}

impl GroupPlace {
    /// The one group of a node that runs one.
    pub fn single() -> GroupPlace {
        GroupPlace {
            group: 0,
            tenant_groups: 1,
            pins: Arc::new(HashMap::new()),
        }
    }

    /// The group `tenant`'s default namespace lives in: where everything of
    /// the tenant lived before namespaces, and where its catalog is.
    pub fn default_group(&self, tenant: &str) -> usize {
        crate::rsm::facade::groups::group_of(tenant, self.tenant_groups, &self.pins)
    }

    /// Whether this group is a namespace group, numbered after the tenant
    /// groups.
    pub fn is_namespace_group(&self) -> bool {
        self.group >= self.tenant_groups
    }

    /// Where the rows this group holds put a namespace, given the group its
    /// catalog row names (`None`: no row here).
    ///
    /// In the tenant's default group the catalog is the whole truth: a row
    /// names the namespace's group, and a namespace with none lives here. In
    /// any other group a row is this group's own acceptance of a namespace
    /// declared in it, and a namespace without one is not here.
    pub fn judge(&self, tenant: &str, row_group: Option<usize>) -> Placed {
        match row_group {
            Some(g) if g == self.group => Placed::Here,
            Some(g) => Placed::Elsewhere(g),
            None => {
                let d = self.default_group(tenant);
                if d == self.group {
                    Placed::Here
                } else {
                    Placed::Elsewhere(d)
                }
            }
        }
    }
}

/// [`GroupPlace::judge`]'s verdict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placed {
    Here,
    /// Not here: the group to ask, as far as this group knows (the
    /// namespace's group from the catalog, or the tenant's default group,
    /// which holds the catalog).
    Elsewhere(usize),
}

// ---------------------------------------------------------------------------
// The refusal of a write that reached the wrong group
// ---------------------------------------------------------------------------

/// Where a [`WRONG_GROUP`] refusal says to go.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct WrongGroup {
    /// The group to send it to. From the tenant's default group it is the
    /// namespace's own, read off a COMMITTED catalog row; from any other
    /// group it is the tenant's default group, which holds the catalog.
    pub group: usize,
    /// The namespace the object is in, when the refusing group knows it.
    pub namespace: Option<String>,
    /// The queue the refusal is about, when it is about one.
    pub queue: Option<String>,
    /// Whether `group` is the namespace's own group read off the catalog
    /// (true), or only the catalog's group (false): a router caches the first
    /// and drops what it holds for the object on the second.
    pub placed: bool,
    /// The placement's version, when the refusing group read it off an owner
    /// row (PLAN_GROUPS_AND_MOVES.md, rule 4): a router never replaces what
    /// it holds by an older one.
    pub version: Option<u64>,
}

impl WrongGroup {
    /// The refusal's message: human first, then the fields a router reads
    /// back ([`WrongGroup::parse`]). Push answers carry a refused item's
    /// message only, so the message is the whole of what a router gets.
    pub fn message(&self) -> String {
        let mut out = format!(
            "{WRONG_GROUP}: not in this raft group; group={}",
            self.group
        );
        out.push_str(if self.placed {
            " placed=1"
        } else {
            " placed=0"
        });
        if let Some(v) = self.version {
            out.push_str(&format!(" version={v}"));
        }
        if let Some(ns) = &self.namespace {
            out.push_str(" namespace=");
            out.push_str(ns);
        }
        if let Some(q) = &self.queue {
            // Last: a queue name may hold spaces.
            out.push_str(" queue=");
            out.push_str(q);
        }
        out
    }

    /// The fields of a [`WrongGroup::message`], wherever it sits in `message`
    /// (a refused push item says `<code>: <message>`); `None` for any other
    /// text.
    pub fn parse(message: &str) -> Option<WrongGroup> {
        const MARK: &str = "wrong_group: not in this raft group; ";
        let at = message.find(MARK)?;
        let rest = &message[at + MARK.len()..];
        let (head, queue) = match rest.split_once(" queue=") {
            Some((h, q)) => (h, Some(q.to_string())),
            None => (rest, None),
        };
        let (mut group, mut placed, mut namespace, mut version) = (None, None, None, None);
        for word in head.split(' ') {
            match word.split_once('=') {
                Some(("group", v)) => group = v.parse::<usize>().ok(),
                Some(("placed", v)) => placed = Some(v == "1"),
                Some(("version", v)) => version = v.parse::<u64>().ok(),
                Some(("namespace", v)) => namespace = Some(v.to_string()),
                _ => {}
            }
        }
        Some(WrongGroup {
            group: group.filter(|g| *g < MAX_GROUPS)?,
            namespace,
            queue,
            placed: placed?,
            version,
        })
    }
}

// ---------------------------------------------------------------------------
// Partition ids
// ---------------------------------------------------------------------------

/// The bits of a partition id below its group: group `g` ≥ 1 numbers its
/// partitions in `[g << 40, (g + 1) << 40)`. With at most 4,096 groups the
/// largest id is below 2^52, so a JavaScript client that reads one as a
/// number still holds it exactly (2^53).
pub const PID_GROUP_SHIFT: u32 = 40;

/// The most raft group NUMBERS a cluster may ever use: a sub-cluster's data
/// group and the catalog (PLAN_GROUPS_AND_MOVES.md). A number is in every
/// partition id and lease the group mints, so it is never used twice.
/// `QUEEN_RAFT_GROUPS`, the groups one process runs, stays at most 64.
pub const MAX_GROUPS: usize = 4096;

/// The number of the catalog group: the last one.
pub const CATALOG_GROUP: usize = MAX_GROUPS - 1;

/// The first partition id group `group` mints: 1 for group 0, as a fresh
/// store always began, and `group << 40` for every other group.
pub fn pid_floor(group: usize) -> u64 {
    debug_assert!(group < MAX_GROUPS, "group {group} out of range");
    if group == 0 {
        1
    } else {
        (group as u64) << PID_GROUP_SHIFT
    }
}

/// Where the feed positions of a namespace begin in group `group` when it was
/// placed there, or came there by a move. The positions of the tenant's home are
/// the numbers of its log entries, far below: one of them is never taken for a
/// place in the log of another group. The largest is 2^52, for the reason of
/// [`PID_GROUP_SHIFT`].
pub const fn feed_floor(group: usize) -> u64 {
    (group as u64 + 1) << PID_GROUP_SHIFT
}

/// The group that made partition `pid`, or `None` for an id below every
/// group's range: the tenant groups all number from 1. A partition keeps its
/// id when its namespace moves to another group.
pub fn group_of_pid(pid: u64) -> Option<usize> {
    let g = pid >> PID_GROUP_SHIFT;
    if g == 0 || g >= MAX_GROUPS as u64 {
        None
    } else {
        Some(g as usize)
    }
}

// ---------------------------------------------------------------------------
// Lease ids
// ---------------------------------------------------------------------------

/// The lease id group `group` hands out for the lease `lease`: `lease` itself
/// for group 0, `g<group>.<lease>` for every other group. Clients keep a lease
/// id as an opaque string, so the tag costs them nothing.
pub fn tag_lease(group: usize, lease: &str) -> String {
    if group == 0 {
        lease.to_string()
    } else {
        format!("g{group}.{lease}")
    }
}

/// The group that gave out lease `lease`, or `None` for an untagged one. Only
/// the groups after the tenant groups tag theirs
/// (`RaftFacade::mint_lease_id`), so an untagged lease is of the group the
/// tenant is placed in (`rsm::facade::groups::group_of`), wherever its home
/// lives now. A tag is `g`, a group number from 1 with no leading zero, a dot,
/// and the lease.
pub fn group_of_lease(lease: &str) -> Option<usize> {
    let rest = lease.strip_prefix('g')?;
    let dot = rest.find('.')?;
    let (digits, tail) = (&rest[..dot], &rest[dot + 1..]);
    if digits.is_empty()
        || digits.len() > 4
        || digits.starts_with('0')
        || !digits.bytes().all(|c| c.is_ascii_digit())
        || tail.is_empty()
    {
        return None;
    }
    let g: usize = digits.parse().ok()?;
    (1..MAX_GROUPS).contains(&g).then_some(g)
}

// ---------------------------------------------------------------------------
// KV namespaces
// ---------------------------------------------------------------------------

/// The namespace a KV op of KV namespace `kv_ns` belongs to: `kv_ns` itself,
/// except the broker's own. The catalog, cross-step state, and the default
/// namespace's locks, connectors, feed streams and Kafka state are the default
/// namespace's; `queen-locks.<namespace>`, `queen-pg.<namespace>`,
/// `queen-feed.<namespace>` and `queen-kafka.<namespace>` are `<namespace>`'s.
pub fn namespace_of_kv_ns(kv_ns: &str) -> &str {
    if kv_ns == CATALOG_KV_NS
        || kv_ns == LOCKS_KV_NS
        || kv_ns == CROSS_KV_NS
        || kv_ns == PG_KV_NS
        || kv_ns == FEED_KV_NS
        || kv_ns == KAFKA_KV_NS
        || kv_ns == S3_KV_NS
    {
        return DEFAULT;
    }
    for prefix in [
        LOCKS_KV_NS_PREFIX,
        PG_KV_NS_PREFIX,
        FEED_KV_NS_PREFIX,
        KAFKA_KV_NS_PREFIX,
        S3_KV_NS_PREFIX,
    ] {
        if let Some(ns) = kv_ns.strip_prefix(prefix) {
            if !ns.is_empty() {
                return ns;
            }
        }
    }
    kv_ns
}

/// An alias row (PLAN_GROUPS_AND_MOVES.md, part 5): a KV namespace (`kv`) or
/// the locks of a name (`lock`) that belong to a namespace other than their
/// own name's. Its catalog key.
pub fn alias_key(kind: &str, name: &str) -> String {
    format!("alias/{kind}/{name}")
}

/// [`alias_key`]'s kinds.
pub const ALIAS_KV: &str = "kv";
pub const ALIAS_LOCK: &str = "lock";

/// The lock a key of a locks KV namespace is a permit of: the part before
/// the slot separator (`<name>#<slot>`).
pub fn lock_name_of_key(key: &str) -> Option<&str> {
    key.split_once(crate::locks::SLOT_SEP).map(|(name, _)| name)
}

/// The KV namespace that holds the permits of `namespace`'s locks.
pub fn locks_kv_ns(namespace: &str) -> String {
    if namespace.is_empty() {
        LOCKS_KV_NS.to_string()
    } else {
        format!("{LOCKS_KV_NS_PREFIX}{namespace}")
    }
}

/// The KV namespace that holds the runtime pointer and lease of `namespace`'s
/// Postgres/MySQL connectors.
pub fn pg_kv_ns(namespace: &str) -> String {
    if namespace.is_empty() {
        PG_KV_NS.to_string()
    } else {
        format!("{PG_KV_NS_PREFIX}{namespace}")
    }
}

/// The KV namespace that holds the positions, layouts and snapshots of
/// `namespace`'s feed streams.
pub fn feed_kv_ns(namespace: &str) -> String {
    if namespace.is_empty() {
        FEED_KV_NS.to_string()
    } else {
        format!("{FEED_KV_NS_PREFIX}{namespace}")
    }
}

/// The KV namespace that holds the Kafka topic records (`qk:topiccfg:<topic>`)
/// of `namespace`'s topics.
pub fn kafka_kv_ns(namespace: &str) -> String {
    if namespace.is_empty() {
        KAFKA_KV_NS.to_string()
    } else {
        format!("{KAFKA_KV_NS_PREFIX}{namespace}")
    }
}

/// The KV namespace that holds the S3 data-lake sink leases, intents and
/// commit pointers (`s3:<sink>:<esc queue>:{lease,intent,committed}`) of
/// `namespace`'s queues.
pub fn s3_kv_ns(namespace: &str) -> String {
    if namespace.is_empty() {
        S3_KV_NS.to_string()
    } else {
        format!("{S3_KV_NS_PREFIX}{namespace}")
    }
}

// ---------------------------------------------------------------------------
// The catalog
// ---------------------------------------------------------------------------

/// The catalog key of the declared namespace `namespace`.
pub fn namespace_key(namespace: &str) -> String {
    format!("ns/{namespace}")
}

/// The catalog key of queue `queue`.
pub fn queue_key(queue: &str) -> String {
    format!("q/{queue}")
}

/// The catalog key of declared ephemeral queue `queue`. Separate from
/// [`queue_key`] because an ephemeral queue and a durable queue may share the
/// same name.
pub fn eph_queue_key(queue: &str) -> String {
    format!("eph/{queue}")
}

/// A declared namespace's catalog row: the group it lives in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacementRow {
    pub group: usize,
}

impl PlacementRow {
    pub fn to_json(self) -> serde_json::Value {
        serde_json::json!({ "group": self.group })
    }

    /// The row a catalog value holds, or `None` when it is not one.
    pub fn from_json(v: &serde_json::Value) -> Option<PlacementRow> {
        let g = v.get("group")?.as_u64()?;
        (g < MAX_GROUPS as u64).then_some(PlacementRow { group: g as usize })
    }
}

/// The row of a namespace in the group it was placed in, which is not its
/// tenant's home: the placement, and where the positions of its feed begin
/// ([`feed_floor`], `rsm/moving.rs`, `FeedNumbers`).
pub fn acceptance_row(group: usize) -> serde_json::Value {
    serde_json::json!({ "group": group, "feed": { "start": feed_floor(group), "first": 0 } })
}

/// Whether `v` is the row of a namespace that was placed in `group` and has not
/// moved since: [`acceptance_row`], or the plain placement that was written in
/// its place until 2026-12-30.
pub fn is_acceptance(v: &serde_json::Value, group: usize) -> bool {
    *v == acceptance_row(group) || *v == PlacementRow { group }.to_json()
}

/// A queue's catalog row: the namespace it is in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueRow {
    pub namespace: String,
}

impl QueueRow {
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({ "namespace": self.namespace })
    }

    /// The row a catalog value holds, or `None` when it is not one.
    pub fn from_json(v: &serde_json::Value) -> Option<QueueRow> {
        let ns = v.get("namespace")?.as_str()?;
        valid_name(ns).then(|| QueueRow {
            namespace: ns.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_0_keeps_the_ids_every_store_began_with() {
        assert_eq!(pid_floor(0), 1);
        for pid in [0, 1, 2, 7, (1u64 << PID_GROUP_SHIFT) - 1] {
            assert_eq!(group_of_pid(pid), None, "pid {pid}");
        }
    }

    #[test]
    fn every_other_group_numbers_from_its_own_range() {
        for g in 1..MAX_GROUPS {
            let floor = pid_floor(g);
            assert_eq!(group_of_pid(floor), Some(g));
            assert_eq!(group_of_pid(floor + 12_345), Some(g));
            let last = ((g as u64 + 1) << PID_GROUP_SHIFT) - 1;
            assert_eq!(group_of_pid(last), Some(g));
        }
        // The largest id any group mints stays exact as a JavaScript number.
        let top = ((MAX_GROUPS as u64) << PID_GROUP_SHIFT) - 1;
        assert!(top < (1u64 << 53));
        // An id past the last group is nobody's.
        assert_eq!(group_of_pid((MAX_GROUPS as u64) << PID_GROUP_SHIFT), None);
    }

    #[test]
    fn a_lease_tag_names_its_group_and_nothing_else_does() {
        let uuid = "0193b1c2-7f3a-7c11-9a2b-3c4d5e6f7a8b";
        assert_eq!(tag_lease(0, uuid), uuid);
        assert_eq!(group_of_lease(uuid), None);
        for g in 1..MAX_GROUPS {
            let tagged = tag_lease(g, uuid);
            assert_eq!(group_of_lease(&tagged), Some(g), "{tagged}");
            assert!(tagged.ends_with(uuid));
        }
        for bad in [
            "g0.x", "g01.x", "g4096.x", "g10000.x", "g.x", "g1.", "gx.y", "G1.x", "g1", "", "1.x",
        ] {
            assert_eq!(group_of_lease(bad), None, "{bad}");
        }
    }

    #[test]
    fn namespace_names_follow_the_kv_charset_and_leave_room_for_locks() {
        for ok in [
            "billing",
            "a",
            "0",
            "shop.eu-1",
            "x_y",
            &"a".repeat(MAX_NAME_LEN),
        ] {
            assert!(valid_name(ok), "{ok}");
            assert!(locks_kv_ns(ok).len() <= 64, "{ok}");
            assert!(pg_kv_ns(ok).len() <= 64, "{ok}");
            assert!(feed_kv_ns(ok).len() <= 64, "{ok}");
            assert!(kafka_kv_ns(ok).len() <= 64, "{ok}");
            assert!(s3_kv_ns(ok).len() <= 64, "{ok}");
        }
        for bad in [
            "",
            "Billing",
            "-a",
            ".a",
            "_a",
            "a b",
            "a/b",
            "queen-locks",
            "queen-x",
            &"a".repeat(MAX_NAME_LEN + 1),
        ] {
            assert!(!valid_name(bad), "{bad}");
        }
    }

    #[test]
    fn the_brokers_own_kv_namespaces_map_to_their_namespace() {
        assert_eq!(namespace_of_kv_ns("sessions"), "sessions");
        assert_eq!(namespace_of_kv_ns(CATALOG_KV_NS), DEFAULT);
        assert_eq!(namespace_of_kv_ns(LOCKS_KV_NS), DEFAULT);
        assert_eq!(namespace_of_kv_ns(PG_KV_NS), DEFAULT);
        assert_eq!(namespace_of_kv_ns(FEED_KV_NS), DEFAULT);
        assert_eq!(namespace_of_kv_ns(KAFKA_KV_NS), DEFAULT);
        assert_eq!(namespace_of_kv_ns(S3_KV_NS), DEFAULT);
        assert_eq!(namespace_of_kv_ns("queen-locks.billing"), "billing");
        assert_eq!(namespace_of_kv_ns(&locks_kv_ns("billing")), "billing");
        assert_eq!(locks_kv_ns(DEFAULT), LOCKS_KV_NS);
        assert_eq!(namespace_of_kv_ns("queen-pg.billing"), "billing");
        assert_eq!(namespace_of_kv_ns(&pg_kv_ns("billing")), "billing");
        assert_eq!(pg_kv_ns(DEFAULT), PG_KV_NS);
        assert_eq!(namespace_of_kv_ns("queen-feed.billing"), "billing");
        assert_eq!(namespace_of_kv_ns(&feed_kv_ns("billing")), "billing");
        assert_eq!(feed_kv_ns(DEFAULT), FEED_KV_NS);
        assert_eq!(namespace_of_kv_ns("queen-kafka.billing"), "billing");
        assert_eq!(namespace_of_kv_ns(&kafka_kv_ns("billing")), "billing");
        assert_eq!(kafka_kv_ns(DEFAULT), KAFKA_KV_NS);
        assert_eq!(namespace_of_kv_ns("queen-s3.billing"), "billing");
        assert_eq!(namespace_of_kv_ns(&s3_kv_ns("billing")), "billing");
        assert_eq!(s3_kv_ns(DEFAULT), S3_KV_NS);
        // Empty suffix after the dot is just a name.
        assert_eq!(namespace_of_kv_ns("queen-locks."), "queen-locks.");
        assert_eq!(namespace_of_kv_ns("queen-pg."), "queen-pg.");
        assert_eq!(namespace_of_kv_ns("queen-feed."), "queen-feed.");
        assert_eq!(namespace_of_kv_ns("queen-kafka."), "queen-kafka.");
        assert_eq!(namespace_of_kv_ns("queen-s3."), "queen-s3.");
    }

    #[test]
    fn a_group_judges_a_namespace_by_its_own_rows() {
        // One tenant group and two namespace groups.
        let place = |group| GroupPlace {
            group,
            tenant_groups: 1,
            pins: Arc::new(HashMap::new()),
        };
        let (d, g1, g2) = (place(0), place(1), place(2));
        assert!(!d.is_namespace_group() && g1.is_namespace_group());
        assert_eq!(d.default_group("acme"), 0);
        // No row: the default group holds it, the others send it there.
        assert_eq!(d.judge("acme", None), Placed::Here);
        assert_eq!(g1.judge("acme", None), Placed::Elsewhere(0));
        // A row: its group holds it, every other group sends it there.
        assert_eq!(d.judge("acme", Some(2)), Placed::Elsewhere(2));
        assert_eq!(g2.judge("acme", Some(2)), Placed::Here);
        assert_eq!(g1.judge("acme", Some(2)), Placed::Elsewhere(2));
        // A namespace pinned to its own default group stays there.
        assert_eq!(d.judge("acme", Some(0)), Placed::Here);
    }

    #[test]
    fn a_wrong_group_message_round_trips() {
        for w in [
            WrongGroup {
                group: 3,
                namespace: Some("billing".into()),
                queue: Some("orders with spaces".into()),
                placed: true,
                version: None,
            },
            WrongGroup {
                group: 7,
                namespace: Some("billing".into()),
                queue: None,
                placed: true,
                version: Some(4),
            },
            WrongGroup {
                group: 0,
                namespace: None,
                queue: None,
                placed: false,
                version: None,
            },
        ] {
            let m = w.message();
            assert!(m.starts_with(WRONG_GROUP), "{m}");
            assert_eq!(WrongGroup::parse(&m), Some(w), "{m}");
        }
        assert_eq!(WrongGroup::parse("partition vanished"), None);
        assert_eq!(
            WrongGroup::parse("wrong_group: not in this raft group; group=4096 placed=1"),
            None
        );
    }

    #[test]
    fn catalog_rows_round_trip_and_refuse_what_they_are_not() {
        assert_eq!(namespace_key("billing"), "ns/billing");
        assert_eq!(queue_key("orders"), "q/orders");
        let p = PlacementRow { group: 3 };
        assert_eq!(PlacementRow::from_json(&p.to_json()), Some(p));
        assert_eq!(
            PlacementRow::from_json(&serde_json::json!({"group": MAX_GROUPS})),
            None
        );
        assert_eq!(PlacementRow::from_json(&serde_json::json!({"g": 1})), None);
        let accepted = acceptance_row(3);
        assert_eq!(PlacementRow::from_json(&accepted), Some(p));
        assert!(is_acceptance(&accepted, 3) && is_acceptance(&p.to_json(), 3));
        assert!(!is_acceptance(&accepted, 2) && !is_acceptance(&p.to_json(), 2));
        let moved = serde_json::json!({"group": 3, "version": 2, "move": "m-1"});
        assert!(!is_acceptance(&moved, 3));
        let q = QueueRow {
            namespace: "billing".into(),
        };
        assert_eq!(QueueRow::from_json(&q.to_json()), Some(q));
        assert_eq!(
            QueueRow::from_json(&serde_json::json!({"namespace": "Not Valid"})),
            None
        );
    }
}
