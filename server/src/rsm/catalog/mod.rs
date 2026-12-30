//! The cluster's catalog and the node report (PLAN_GROUPS_AND_MOVES.md,
//! part 1).
//!
//! The catalog is one more Raft group ([`GROUP`]), run by the nodes started
//! with `QUEEN_CATALOG_PEERS` naming them. Its rows are KV rows of a reserved
//! tenant ([`TENANT`], KV namespace [`KV_NS`]): the nodes, the sub-clusters
//! and their state, and the moves with their step. A row's version is the
//! KV version of its last write: one counter per group that only rises, so
//! "the changes since version v" is every row above v. Rows are never
//! deleted: a sub-cluster is retired, a move ends.
//!
//! It decides nothing about who owns a namespace (the sub-clusters' own logs
//! do): it is the directory and the register of moves.
//!
//! Every 5 seconds each node sends its [`NodeReport`] to every catalog member
//! and gets the catalog's changes since the version it holds. Members keep
//! the reports in memory only ([`Reports`]); nothing of a report enters a
//! Raft log.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::rsm::moving::{MoveSpec, OwnerRow, OwnerState};

pub mod advice;
pub mod overview;

/// The catalog's group number.
pub const GROUP: usize = crate::namespaces::CATALOG_GROUP;

/// The reserved tenant whose KV rows the catalog is.
pub const TENANT: &str = "queen-cluster";

/// The KV namespace of the catalog's rows.
pub const KV_NS: &str = "cluster";

/// The catalog group's place: its reserved tenant lives in it, every other
/// tenant elsewhere (the catalog takes no client traffic).
pub fn place() -> crate::namespaces::GroupPlace {
    let pins = std::sync::Arc::new(std::collections::HashMap::from([(
        TENANT.to_string(),
        GROUP,
    )]));
    crate::rsm::facade::groups::group_place(GROUP, 1, &pins)
}

/// How often a node reports.
pub const REPORT_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

/// A report is cut to this size: the most loaded namespaces and pairs first,
/// the rest summed.
pub const REPORT_CAP_BYTES: usize = 64 << 10;

/// Namespaces and pairs a report names at most.
pub const REPORT_TOP: usize = 200;

/// A node: its number for life, its sub-cluster, where it listens.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NodeRow {
    pub id: u64,
    /// Unique in the cluster; the node id when nothing else is given.
    pub name: String,
    pub sub_cluster: usize,
    /// The node's base Raft address (group `g` is reached at its port + `g`,
    /// or on this one port when the node shares it).
    pub raft: String,
    /// The node's client address.
    pub http: String,
    /// The node's advertised Kafka listener (`host:port`), when it runs the
    /// in-process Kafka facade (`QUEEN_KAFKA_EMBEDDED=true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    #[serde(default)]
    pub catalog_member: bool,
}

/// Where a sub-cluster stands.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum SubState {
    /// Listed, its group still forming.
    Joining,
    Active,
    /// Owns nothing; its number is never used again.
    Retired,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SubClusterRow {
    pub id: usize,
    pub state: SubState,
    pub created_us: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_us: Option<i64>,
}

/// One step of a move and when it was reached.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StepAt {
    pub step: String,
    pub at_us: i64,
}

/// A move as the catalog registers it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MoveRow {
    pub id: String,
    pub tenant: String,
    pub namespace: String,
    pub from: usize,
    pub to: usize,
    /// registered, copyingMessages, copyingRows, following, frozen,
    /// givenAway, taken, keeping, cleaning, done, calledOff, failed.
    pub step: String,
    pub started_us: i64,
    pub updated_us: i64,
    #[serde(default)]
    pub steps: Vec<StepAt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub bytes_copied: u64,
    #[serde(default)]
    pub rows_copied: u64,
    #[serde(default)]
    pub rows_total: u64,
    #[serde(default)]
    pub passes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_pause_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_until_us: Option<i64>,
    /// The move this one undoes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undoes: Option<String>,
    /// The move copies only what consumers still need (`skipConsumed`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub skip_consumed: bool,
    /// Whether this move transfers the tenant's home sub-cluster (default
    /// namespace, unplaced namespaces/KV, and tenant catalog directory).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub home: bool,
    /// Since when the source keeps its copy past the keep time, because the
    /// target does not say that it serves the namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unconfirmed_us: Option<i64>,
}

impl MoveRow {
    /// A move whose copy is over, one way or the other: from `keeping` on,
    /// clients are served by the new owner and another move may start.
    pub fn ended(&self) -> bool {
        matches!(
            self.step.as_str(),
            "keeping" | "cleaning" | "done" | "calledOff" | "failed"
        )
    }

    /// Whether the move still keeps its source's copy at `now_us`: from
    /// `keeping` until its keep time, while an undo can bring the namespace
    /// back. A move's row stays at `keeping` once that time passed (its
    /// source's copy is dropped by the source's watcher, which writes `done`
    /// once it is gone): past it, the move holds nothing in either
    /// sub-cluster.
    ///
    /// Unless its target does not say that it serves the namespace
    /// ([`MoveRow::unconfirmed_us`]): the copy may be all there is.
    pub fn keeps_copy(&self, now_us: i64) -> bool {
        self.step == "keeping"
            && (self.unconfirmed_us.is_some() || self.keep_until_us.is_none_or(|k| now_us < k))
    }

    /// When the source gave the namespace away: what clients wrote since is in
    /// the target alone. The start of the move when no step says it.
    pub fn given_away_us(&self) -> i64 {
        self.steps
            .iter()
            .find(|s| s.step == "givenAway")
            .map_or(self.started_us, |s| s.at_us)
    }
}

pub fn cancel_key(id: &str) -> String {
    format!("cancel/{id}")
}

pub fn advice_key(id: &str) -> String {
    format!("advice/{id}")
}

/// The catalog key of one of the four switches (e.g. `flag/ephemeral_enabled`),
/// alike in every sub-cluster (`rsm/limits.rs`).
pub fn flag_key(key: &str) -> String {
    format!("flag/{key}")
}

/// The catalog key of a tenant's grant of one kind (e.g.
/// `quota/ephemeral/<tenant>`), alike in every sub-cluster (`rsm/limits.rs`).
pub fn quota_key(surface: &str, tenant: &str) -> String {
    format!("quota/{surface}/{tenant}")
}

/// A tenant's home sub-cluster row in the cluster catalog (`home/<tenant>`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HomeRow {
    pub tenant: String,
    pub sub_cluster: usize,
    pub version: u64,
    pub updated_us: i64,
}

/// Catalog key for `tenant`'s home sub-cluster placement (`home/<tenant>`).
pub fn home_key(tenant: &str) -> String {
    format!("home/{tenant}")
}

/// The home of a tenant without a `home/<tenant>` row: sub-cluster 0, always.
/// Every sub-cluster's own log judges so (`GroupPlace::default_group`, with one
/// tenant group), and no log holds a row of the catalog: a router with another
/// rule sends the tenant to a sub-cluster that refuses it.
pub const HOME_WITHOUT_A_ROW: usize = 0;

/// Catalog key of the row that named another home for tenants without a
/// `home/<tenant>` row (`default-home`). No router goes by it since 2026-12-30
/// ([`HOME_WITHOUT_A_ROW`]). An older release wrote it, and its nodes still
/// follow it.
pub const DEFAULT_HOME_KEY: &str = "default-home";

/// Catalog key written on a standby cluster once `POST /api/v1/system/link/promote`
/// promotes it: stops logical source-catalog mirroring permanently.
pub const LINK_PROMOTED_KEY: &str = "link/promoted";

/// Whether a catalog row key holds logical, topology-independent state that a
/// standby cluster's catalog mirrors from its source cluster (`home/*`,
/// `default-home`, `flag/*`, `quota/*`). Physical cluster topology (`node/*`,
/// `sub/*`), operational state (`move/*`, `cancel/*`, `advice/*`), and link
/// markers (`link/*`) are never mirrored.
pub fn is_mirrored_key(key: &str) -> bool {
    key == DEFAULT_HOME_KEY
        || key.starts_with("home/")
        || key.starts_with("flag/")
        || key.starts_with("quota/")
}

/// Whether `key` is a grant's or a switch's row ([`quota_key`], [`flag_key`]).
fn is_limit_key(key: &str) -> bool {
    key.starts_with("flag/") || key.starts_with("quota/")
}

/// Read logical catalog rows above `since` directly from a store (used by the
/// source's `/link/v1/catalog` handler).
pub fn logical_rows_since<R: crate::rsm::store::TypedReads + ?Sized>(
    r: &R,
    since: u64,
) -> crate::rsm::store::Result<(u64, Vec<CatalogRow>)> {
    let mut rows = Vec::new();
    let mut top = since;
    let mut bad: Option<String> = None;
    r.scan_kv(TENANT, KV_NS, "", None, usize::MAX, &mut |key, row| {
        if !is_mirrored_key(key) {
            return true;
        }
        top = top.max(row.version);
        if row.version > since {
            match serde_json::from_slice::<Value>(&row.value) {
                Ok(value) => rows.push(CatalogRow {
                    key: key.to_string(),
                    value,
                    version: row.version,
                }),
                Err(e) => {
                    bad = Some(format!("catalog row {key}: {e}"));
                    return false;
                }
            }
        }
        true
    })?;
    if let Some(b) = bad {
        return Err(crate::rsm::store::StoreError::corrupt(
            crate::rsm::store::Keyspace::Kv,
            b,
        ));
    }
    Ok((top, rows))
}

/// A node's key in the cluster: its id is unique only inside its
/// sub-cluster (the operator numbers each sub-cluster's pods from 1).
pub fn gid(sub_cluster: usize, id: u64) -> u64 {
    ((sub_cluster as u64) << 32) | (id & 0xffff_ffff)
}

pub fn node_key(sub_cluster: usize, id: u64) -> String {
    format!("node/{sub_cluster}/{id}")
}

impl NodeRow {
    /// [`gid`] of this node.
    pub fn gid(&self) -> u64 {
        gid(self.sub_cluster, self.id)
    }
}

impl NodeReport {
    /// [`gid`] of the node that made it.
    pub fn gid(&self) -> u64 {
        gid(self.sub_cluster, self.node)
    }
}

pub fn sub_key(n: usize) -> String {
    format!("sub/{n}")
}

pub fn move_key(id: &str) -> String {
    format!("move/{id}")
}

/// The key of the row that takes move `id` back ([`TakeBackRow`]).
pub fn take_back_key(id: &str) -> String {
    format!("take-back/{id}")
}

/// A namespace taken back from a sub-cluster that is lost
/// (`POST /api/v1/cluster/moves/<id>/take-back`): the target of the move is
/// gone for good, and its source serves the copy it kept.
///
/// This row shuts the lost sub-cluster out: a node of it that comes back
/// gives the namespace up with its first answered report. It is written
/// before the source serves the namespace, and never taken back itself. A row
/// of its own and no field of the move's: a node of an older release that
/// writes the move's row would drop the field.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TakeBackRow {
    /// The move whose copy serves again.
    #[serde(rename = "move")]
    pub move_id: String,
    pub tenant: String,
    /// Empty: the tenant's home.
    pub namespace: String,
    /// The lost sub-cluster, the move's target.
    pub from: usize,
    /// The move's source, which serves the namespace from now on.
    pub to: usize,
    /// The namespace's version in `to`: above every one it had in `from`.
    pub version: u64,
    /// When a person took it back.
    pub at_us: i64,
    /// When `to` had begun to serve it and the tenant's directory said so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done_us: Option<i64>,
}

impl TakeBackRow {
    /// The id under which the groups' owner rows know the take-back of move
    /// `move_id`: it is a move of its own, from the lost sub-cluster back.
    pub fn id_of(move_id: &str) -> String {
        format!("{move_id}-taken-back")
    }

    pub fn id(&self) -> String {
        TakeBackRow::id_of(&self.move_id)
    }

    /// The take-back as the groups' commands name it.
    pub fn spec(&self) -> MoveSpec {
        MoveSpec {
            id: self.id(),
            tenant: self.tenant.clone(),
            namespace: self.namespace.clone(),
            from: self.from,
            to: self.to,
            version: self.version,
        }
    }

    /// Whether the lost sub-cluster, whose own row of the namespace is `row`,
    /// has given it up. One that was restored after the loss marks its row
    /// with the take-back's id at the version it has there.
    pub fn obeyed(&self, row: Option<&OwnerRow>) -> bool {
        row.is_some_and(|o| {
            o.version >= self.version
                || (o.state == Some(OwnerState::Moved)
                    && o.move_id.as_deref() == Some(self.id().as_str()))
        })
    }

    /// The take-back as the move it is, for those who go through the moves to
    /// learn where a namespace went: from the lost sub-cluster to the one that
    /// serves it now.
    pub fn as_move(&self) -> MoveRow {
        let step = |step: &str, at_us: i64| StepAt {
            step: step.to_string(),
            at_us,
        };
        MoveRow {
            id: self.id(),
            tenant: self.tenant.clone(),
            namespace: self.namespace.clone(),
            from: self.from,
            to: self.to,
            step: "done".into(),
            started_us: self.at_us,
            updated_us: self.done_us.unwrap_or(self.at_us),
            steps: vec![
                step("givenAway", self.at_us),
                step("done", self.done_us.unwrap_or(self.at_us)),
            ],
            error: None,
            bytes_copied: 0,
            rows_copied: 0,
            rows_total: 0,
            passes: 0,
            estimated_pause_ms: None,
            paused_ms: None,
            keep_until_us: None,
            undoes: Some(self.move_id.clone()),
            skip_consumed: false,
            home: self.namespace.is_empty(),
            unconfirmed_us: None,
        }
    }
}

/// One row of the catalog as read: key, value and the version of its last
/// write.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct CatalogRow {
    pub key: String,
    pub value: Value,
    pub version: u64,
}

/// A grant's or a switch's row (`rsm/limits.rs`): its value and the version of
/// its last write.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct LimitRow {
    pub value: Value,
    pub version: u64,
}

/// [`CatalogCopy::limits`] in the copy's file: the map itself (serde writes no
/// `Arc` unless its feature `rc` is on).
mod limits_file {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        limits: &Arc<BTreeMap<String, LimitRow>>,
        to: S,
    ) -> Result<S::Ok, S::Error> {
        limits.as_ref().serialize(to)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        from: D,
    ) -> Result<Arc<BTreeMap<String, LimitRow>>, D::Error> {
        BTreeMap::deserialize(from).map(Arc::new)
    }
}

/// A node's copy of the catalog, kept in memory and in a file for its next
/// boot: it routes before the first report is answered.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct CatalogCopy {
    /// This copy holds every row up to this version. A row above it may be
    /// here too: one that this node wrote itself ([`CatalogCopy::note`]).
    pub version: u64,
    pub nodes: BTreeMap<u64, NodeRow>,
    pub subs: BTreeMap<usize, SubClusterRow>,
    pub moves: BTreeMap<String, MoveRow>,
    /// Moves a person asked to cancel.
    #[serde(default)]
    pub cancels: std::collections::BTreeSet<String>,
    /// Moves that were taken back from a lost target, by the move's id.
    #[serde(default)]
    pub take_backs: BTreeMap<String, TakeBackRow>,
    /// The pieces of advice (part 6), as written.
    #[serde(default)]
    pub advice: BTreeMap<String, Value>,
    /// Every tenant's grants and the switches (`rsm/limits.rs`), by the keys of
    /// their rows (`quota/…`, `flag/…`). Shared, because a caller that needs
    /// more than one thing of this copy clones it whole, and there may be
    /// thousands of tenants.
    #[serde(default, with = "limits_file")]
    pub limits: Arc<BTreeMap<String, LimitRow>>,
    /// Per-tenant home sub-cluster overrides (`home/<tenant>`).
    #[serde(default)]
    pub homes: BTreeMap<String, HomeRow>,
    /// The sub-cluster that row `default-home` names, `0` without one. No router
    /// goes by it ([`DEFAULT_HOME_KEY`]).
    #[serde(default)]
    pub default_home: usize,
    /// Whether `default-home` has been explicitly written to the catalog.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_default_home: bool,
    /// Whether this cluster's standby link has been promoted (`link/promoted`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub link_promoted: bool,
}

impl CatalogCopy {
    /// Take `rows` in (rows at or below the copy's version are known).
    /// Whether anything changed.
    pub fn apply(&mut self, rows: &[CatalogRow]) -> bool {
        let mut changed = false;
        for r in rows {
            if r.version <= self.version && self.has(&r.key) {
                continue;
            }
            changed = true;
            if r.key.starts_with("node/") {
                if let Ok(row) = serde_json::from_value::<NodeRow>(r.value.clone()) {
                    self.nodes.insert(row.gid(), row);
                }
            } else if let Some(n) = r.key.strip_prefix("sub/") {
                if let (Ok(n), Ok(row)) = (
                    n.parse::<usize>(),
                    serde_json::from_value::<SubClusterRow>(r.value.clone()),
                ) {
                    self.subs.insert(n, row);
                }
            } else if let Some(id) = r.key.strip_prefix("move/") {
                if let Ok(row) = serde_json::from_value::<MoveRow>(r.value.clone()) {
                    self.moves.insert(id.to_string(), row);
                }
            } else if let Some(id) = r.key.strip_prefix("cancel/") {
                self.cancels.insert(id.to_string());
            } else if let Some(id) = r.key.strip_prefix("take-back/") {
                if let Ok(row) = serde_json::from_value::<TakeBackRow>(r.value.clone()) {
                    self.take_backs.insert(id.to_string(), row);
                }
            } else if let Some(id) = r.key.strip_prefix("advice/") {
                self.advice.insert(id.to_string(), r.value.clone());
            } else if is_limit_key(&r.key) {
                self.put_limit(&r.key, r.value.clone(), r.version);
            } else if let Some(tenant) = r.key.strip_prefix("home/") {
                if let Ok(row) = serde_json::from_value::<HomeRow>(r.value.clone()) {
                    let keep = self
                        .homes
                        .get(tenant)
                        .is_none_or(|have| row.version >= have.version);
                    if keep {
                        self.homes.insert(tenant.to_string(), row);
                    }
                }
            } else if r.key == DEFAULT_HOME_KEY {
                if let Some(sc) = r.value.get("subCluster").and_then(Value::as_u64) {
                    self.default_home = sc as usize;
                    self.has_default_home = true;
                }
            } else if r.key == LINK_PROMOTED_KEY {
                self.link_promoted = true;
            }
        }
        if let Some(v) = rows.iter().map(|r| r.version).max() {
            self.version = self.version.max(v);
        }
        changed
    }

    fn has(&self, key: &str) -> bool {
        if let Some(rest) = key.strip_prefix("node/") {
            return rest.split_once('/').is_some_and(|(s, id)| {
                matches!(
                    (s.parse::<usize>(), id.parse::<u64>()),
                    (Ok(s), Ok(id)) if self.nodes.contains_key(&gid(s, id))
                )
            });
        }
        if let Some(n) = key.strip_prefix("sub/") {
            return n.parse::<usize>().is_ok_and(|n| self.subs.contains_key(&n));
        }
        if let Some(id) = key.strip_prefix("move/") {
            return self.moves.contains_key(id);
        }
        if let Some(id) = key.strip_prefix("cancel/") {
            return self.cancels.contains(id);
        }
        if let Some(id) = key.strip_prefix("take-back/") {
            return self.take_backs.contains_key(id);
        }
        if let Some(id) = key.strip_prefix("advice/") {
            return self.advice.contains_key(id);
        }
        if is_limit_key(key) {
            return self.limits.contains_key(key);
        }
        if let Some(t) = key.strip_prefix("home/") {
            return self.homes.contains_key(t);
        }
        if key == DEFAULT_HOME_KEY {
            return self.has_default_home;
        }
        if key == LINK_PROMOTED_KEY {
            return self.link_promoted;
        }
        false
    }

    /// Take in row `key` of a grant or a switch, written at `version`. The row
    /// a node has just written may come before a report that is older: that
    /// one does not put the row before it back.
    pub fn put_limit(&mut self, key: &str, value: Value, version: u64) {
        let known = self.limits.get(key).is_some_and(|r| r.version > version);
        if !known {
            Arc::make_mut(&mut self.limits).insert(key.to_string(), LimitRow { value, version });
        }
    }

    /// Take in a row that this node has just written. The copy's version
    /// stays: a report asks for every row above it, so one that another node
    /// wrote in between still comes. Until 2026-12-23 the version went up to
    /// the written row's, and this node never saw the rows in between, not
    /// after a restart either.
    pub fn note(&mut self, row: CatalogRow) {
        let version = self.version;
        self.apply(&[row]);
        self.version = version;
    }

    /// The home sub-cluster of `tenant`: its explicit `home/<tenant>` row if
    /// present, otherwise [`HOME_WITHOUT_A_ROW`].
    pub fn home_of(&self, tenant: &str) -> usize {
        self.homes
            .get(tenant)
            .map_or(HOME_WITHOUT_A_ROW, |h| h.sub_cluster)
    }

    /// The base Raft addresses of the nodes of sub-cluster `n`, in node order.
    pub fn raft_addrs_of(&self, n: usize) -> Vec<String> {
        self.nodes
            .values()
            .filter(|node| node.sub_cluster == n)
            .map(|node| node.raft.clone())
            .collect()
    }

    /// The client HTTP base URLs (`http://<http>`) of the nodes of
    /// sub-cluster `n`, in node order.
    pub fn http_addrs_of(&self, n: usize) -> Vec<String> {
        self.nodes
            .values()
            .filter(|node| node.sub_cluster == n && !node.http.is_empty())
            .map(|node| {
                if node.http.starts_with("http://") || node.http.starts_with("https://") {
                    node.http.clone()
                } else {
                    format!("http://{}", node.http)
                }
            })
            .collect()
    }

    /// Sorted ids of every active sub-cluster listed in this copy.
    pub fn active_subs(&self) -> Vec<usize> {
        let mut ids: Vec<usize> = self
            .subs
            .values()
            .filter(|s| s.state == SubState::Active)
            .map(|s| s.id)
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The sub-clusters that a call to all of them goes to: each one listed,
    /// but the retired, and those without a node. A sub-cluster without a node
    /// never had one, for no row is deleted, and holds nothing: its first node
    /// was refused, or its row has not come yet.
    pub fn subs_to_ask(&self) -> std::collections::BTreeSet<usize> {
        let mut to_ask: std::collections::BTreeSet<usize> =
            self.nodes.values().map(|node| node.sub_cluster).collect();
        to_ask.retain(|n| {
            let row = self.subs.get(n);
            *n < GROUP && row.is_some_and(|s| s.state != SubState::Retired)
        });
        to_ask
    }

    /// How many nodes sub-cluster `n` has.
    pub fn nodes_of(&self, n: usize) -> usize {
        self.nodes
            .values()
            .filter(|node| node.sub_cluster == n)
            .count()
    }

    /// Whether a move that started after `since_us` brought `namespace` of
    /// `tenant` to sub-cluster `to`, or is bringing it there.
    pub fn brought(&self, to: usize, tenant: &str, namespace: &str, since_us: i64) -> bool {
        self.moves.values().any(|m| {
            m.to == to
                && m.tenant == tenant
                && m.namespace == namespace
                && m.started_us > since_us
                && !matches!(m.step.as_str(), "calledOff" | "failed")
        })
    }

    /// Whether take-back `t` is still the last word about the sub-cluster it
    /// took the namespace from: until a later move brings the namespace there
    /// again.
    pub fn shuts_out(&self, t: &TakeBackRow) -> bool {
        !self.brought(t.from, &t.tenant, &t.namespace, t.at_us)
    }

    /// Whether another sub-cluster may have taken `namespace` of `tenant` back
    /// from sub-cluster `me`, whose own row of it is `row`, as far as this copy
    /// tells: it may be old, for a node reads it as it starts. The one that can
    /// is the source of a move that brought the namespace to `me`, while it
    /// keeps its copy: until that move is `done`. Not one that is retired. A
    /// move that the copy does not know is later than the copy.
    pub fn may_be_taken_back(
        &self,
        me: usize,
        tenant: &str,
        namespace: &str,
        row: &OwnerRow,
    ) -> bool {
        let same = |t: &str, ns: &str| t == tenant && ns == namespace;
        let taken = self.take_backs.values().any(|t| {
            t.from == me
                && same(&t.tenant, &t.namespace)
                && !t.obeyed(Some(row))
                && self.shuts_out(t)
        });
        let unknown = row.move_id.as_ref().is_some_and(|id| {
            !self.moves.contains_key(id) && !self.take_backs.values().any(|t| t.id() == *id)
        });
        let retired = |n: &usize| {
            let sub = self.subs.get(n);
            sub.is_some_and(|s| s.state == SubState::Retired)
        };
        let kept = self.moves.values().any(|m| {
            m.to == me
                && same(&m.tenant, &m.namespace)
                && !matches!(m.step.as_str(), "done" | "calledOff" | "failed")
                && !retired(&m.from)
        });
        taken || unknown || kept
    }

    /// The copy written at boot by an earlier run, if any.
    pub fn load(path: &Path) -> Option<CatalogCopy> {
        let bytes = std::fs::read(path).ok()?;
        let mut copy: CatalogCopy = serde_json::from_slice(&bytes).ok()?;
        // A release before 2026-12-23 kept only the ephemeral switch and
        // grants of all the limits' rows, and none of the take-backs, and a
        // report brings no row again that is not above the version: the first
        // one asks for all of them.
        let file: Value = serde_json::from_slice(&bytes).ok()?;
        if file.get("limits").is_none() || file.get("take_backs").is_none() {
            copy.version = 0;
        }
        Some(copy)
    }

    /// Write the copy for the next boot: a temporary file, then a rename, and
    /// both are on the disk when this returns. Until 2026-12-25 they were left to
    /// the system, and a power loss took the copy with it.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        let tmp = path.with_extension("tmp");
        let bytes = serde_json::to_vec(self).map_err(std::io::Error::other)?;
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        std::fs::rename(&tmp, path)?;
        match path.parent() {
            Some(dir) => std::fs::File::open(dir)?.sync_all(),
            None => Ok(()),
        }
    }
}

/// A namespace's load, as its sub-cluster's leader sees it.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NsLoad {
    pub tenant: String,
    pub namespace: String,
    pub queues: u64,
    pub partitions: u64,
    pub messages: u64,
    pub bytes: u64,
    /// Messages pushed per second, over the last report interval.
    pub push_per_s: f64,
    /// Messages acknowledged and delivered, ever (counters).
    #[serde(default)]
    pub acked: u64,
    #[serde(default)]
    pub consumed: u64,
    #[serde(default)]
    pub ack_per_s: f64,
    #[serde(default)]
    pub pop_per_s: f64,
    /// Messages in the dead-letter queues.
    #[serde(default)]
    pub dead_letters: u64,
    /// The placement's version, from the namespace's owner row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
}

/// Two namespaces one transaction touched together.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PairLoad {
    pub tenant: String,
    pub a: String,
    pub b: String,
    pub steps_per_s: f64,
}

/// What a node reports every 5 seconds.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NodeReport {
    pub node: u64,
    pub sub_cluster: usize,
    pub at_us: i64,
    /// leader, follower, catchingUp, or unknown.
    pub role: String,
    /// The binary's release.
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub uptime_seconds: u64,
    pub term: u64,
    pub applied: u64,
    pub lag_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_version: Option<u32>,
    /// Cores used, over the last interval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_cores: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpus: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_limit_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_used_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_total_bytes: Option<u64>,
    /// Bytes per second in and out over the network, over the last interval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_in_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_out_per_s: Option<f64>,
    /// When it leads: its sub-cluster's namespaces, most loaded first.
    #[serde(default)]
    pub namespaces: Vec<NsLoad>,
    /// When it leads: pairs of namespaces touched together, most first.
    #[serde(default)]
    pub pairs: Vec<PairLoad>,
    /// The namespaces past the cap, summed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rest: Option<NsLoad>,
    /// Pairs past the cap.
    #[serde(default)]
    pub pairs_rest: u64,
    /// Its log, store, Raft traffic, work and disk gate ([`NodeLive`]); `None`
    /// from a node of an older release. Kept in the last report only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live: Option<NodeLive>,
}

/// What a node says of itself beyond its machine, for the views of every
/// node in `GET /api/v1/cluster` (the console's Nodes and Log and store
/// tabs, its top bar): its data group's log and store, the Raft port's
/// traffic, its work, its disk gate's lines and, on a leader, how it hears
/// each follower. Each is read from the node's own block of
/// `GET /api/v1/raft/status` (`phase2/admin.rs` `local_node_json`), the
/// block `GET /api/v1/raft/members` lists, so the two never disagree.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct NodeLive {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_files: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_used_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_used_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readers: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_readers: Option<u64>,
    /// Bytes a second on the Raft port over the metrics collector's last
    /// interval, and the part of them that is a snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_sent_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_received_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_sent_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_received_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traffic_window_s: Option<u64>,
    /// Entries its log committed, commands it planned and transactions it
    /// answered, a second over the same interval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commands_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transactions_per_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_window_s: Option<u64>,
    /// Connections open now, every listener of the node together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connections: Option<u64>,
    /// The disk gate: whether it is on, its two lines, whether it refuses
    /// writes now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_gate: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_low_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_high_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writes_refused: Option<bool>,
    /// On a leader: its log's last entry, and when each follower last
    /// answered it and which entry it holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_log_index: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub followers: Vec<FollowerSeen>,
}

/// A follower as its leader hears it.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct FollowerSeen {
    pub node: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_age_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_index: Option<u64>,
}

impl NodeLive {
    /// From a node's block of `GET /api/v1/raft/status`. What the block does
    /// not say stays `None`.
    pub fn from_block(b: &Value) -> NodeLive {
        let u = |p: &str| b.pointer(p).and_then(Value::as_u64);
        let f = |p: &str| b.pointer(p).and_then(Value::as_f64);
        let connections = b
            .pointer("/work/connections")
            .and_then(Value::as_object)
            .filter(|m| !m.is_empty())
            .map(|m| m.values().filter_map(Value::as_u64).sum());
        let followers = b
            .get("replication")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|x| {
                        Some(FollowerSeen {
                            node: x.get("nodeId")?.as_u64()?,
                            heartbeat_age_ms: x.get("heartbeatAgeMs").and_then(Value::as_u64),
                            match_index: x.get("matchIndex").and_then(Value::as_u64),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        NodeLive {
            log_bytes: u("/log/bytes"),
            log_files: u("/log/files"),
            map_bytes: u("/store/mapBytes"),
            map_used_bytes: u("/store/usedBytes"),
            map_used_pct: f("/store/mapUsedPct"),
            readers: u("/store/readersInUse"),
            max_readers: u("/store/maxReaders"),
            raft_sent_per_s: f("/traffic/raft/sentBytesPerSec"),
            raft_received_per_s: f("/traffic/raft/receivedBytesPerSec"),
            snapshot_sent_per_s: f("/traffic/raft/snapshot/sentBytesPerSec"),
            snapshot_received_per_s: f("/traffic/raft/snapshot/receivedBytesPerSec"),
            traffic_window_s: u("/traffic/windowSeconds"),
            commits_per_s: f("/work/commitsPerSec"),
            commands_per_s: f("/work/commandsPerSec"),
            transactions_per_s: f("/work/transactionsPerSec"),
            work_window_s: u("/work/windowSeconds"),
            connections,
            disk_gate: b.pointer("/host/disk/gate").and_then(Value::as_bool),
            disk_low_pct: f("/host/disk/lowPct"),
            disk_high_pct: f("/host/disk/highPct"),
            writes_refused: b
                .pointer("/host/disk/writesRefused")
                .and_then(Value::as_bool),
            last_log_index: u("/lastLogIndex"),
            followers,
        }
    }
}

impl NodeReport {
    /// Cut the report to [`REPORT_TOP`] namespaces and pairs and to
    /// [`REPORT_CAP_BYTES`]: the most loaded kept, the rest summed. A report
    /// is cut, never refused.
    pub fn cap(&mut self) {
        let load = |n: &NsLoad| n.push_per_s * 1e6 + n.bytes as f64;
        self.namespaces.sort_by(|a, b| {
            load(b)
                .partial_cmp(&load(a))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        self.pairs.sort_by(|a, b| {
            b.steps_per_s
                .partial_cmp(&a.steps_per_s)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let mut top = REPORT_TOP;
        loop {
            self.cut(top);
            let size = serde_json::to_vec(self).map(|v| v.len()).unwrap_or(0);
            if size <= REPORT_CAP_BYTES || top == 0 {
                return;
            }
            top /= 2;
        }
    }

    fn cut(&mut self, top: usize) {
        if self.namespaces.len() > top {
            let rest = self.namespaces.split_off(top);
            let sum = self.rest.get_or_insert_with(|| NsLoad {
                namespace: "(rest)".into(),
                ..NsLoad::default()
            });
            for n in rest {
                sum.queues += n.queues;
                sum.partitions += n.partitions;
                sum.messages += n.messages;
                sum.bytes += n.bytes;
                sum.push_per_s += n.push_per_s;
                sum.ack_per_s += n.ack_per_s;
                sum.pop_per_s += n.pop_per_s;
            }
        }
        if self.pairs.len() > top {
            self.pairs_rest += (self.pairs.len() - top) as u64;
            self.pairs.truncate(top);
        }
    }
}

/// A node's report to a catalog member, with the catalog version it holds.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ReportIn {
    pub node: NodeRow,
    pub report: NodeReport,
    pub have: u64,
}

/// A member's answer: the catalog's changes above `have`, and why the node
/// is refused when it is (a sub-cluster number seen before, a node that
/// changed sub-cluster).
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct ReportOut {
    pub version: u64,
    pub rows: Vec<CatalogRow>,
    #[serde(default)]
    pub refused: Option<String>,
    /// Each sub-cluster's latest Raft leader node id as observed from recent
    /// node reports (`sub_cluster → node_id`).
    #[serde(default)]
    pub leaders: BTreeMap<usize, u64>,
}

/// A conditional write of one catalog row.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct CatalogWrite {
    pub key: String,
    pub value: Value,
    /// `Some(0)`: only when the row is absent; `Some(v)`: only when its
    /// version is `v`; `None`: whatever it is.
    pub if_version: Option<u64>,
}

/// A call to the catalog group (`Rsm::cluster`).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum ClusterReq {
    Report(ReportIn),
    /// The rows above version `since`.
    Rows {
        since: u64,
    },
    Write(CatalogWrite),
    /// `GET /api/v1/cluster`, answered from the member's reports.
    Overview,
    /// `GET /api/v1/cluster/history` between two instants (µs).
    History {
        from_us: i64,
        to_us: i64,
    },
    /// The catalog leader writes its advice from the reports it holds
    /// (part 6); another member does nothing.
    Advise,
}

/// Its answer.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum ClusterOut {
    Report(ReportOut),
    Rows(ReportOut),
    /// The row's version after the write; `None`: its condition did not hold.
    Written(Option<u64>),
    /// A JSON answer (the overview, the history).
    Json(Value),
}

/// The reports a catalog member holds: each node's last, and one per minute
/// for 24 hours.
#[derive(Default)]
pub struct Reports {
    by_node: Mutex<HashMap<u64, NodeReports>>,
}

struct NodeReports {
    last: NodeReport,
    /// (minute, the last report of that minute), oldest first.
    minutes: VecDeque<(i64, NodeReport)>,
}

/// Minutes of history a member keeps.
const HISTORY_MINUTES: usize = 24 * 60;

impl Reports {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<u64, NodeReports>> {
        self.by_node.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn put(&self, r: NodeReport) {
        let minute = r.at_us.div_euclid(60_000_000);
        // The history keeps what it draws; a node's log, store and traffic
        // are for its last report only (a day of minutes per node).
        let kept = NodeReport {
            live: None,
            ..r.clone()
        };
        let mut all = self.lock();
        let e = all.entry(r.gid()).or_insert_with(|| NodeReports {
            last: r.clone(),
            minutes: VecDeque::new(),
        });
        match e.minutes.back_mut() {
            Some((m, last)) if *m == minute => *last = kept,
            _ => {
                e.minutes.push_back((minute, kept));
                while e.minutes.len() > HISTORY_MINUTES {
                    e.minutes.pop_front();
                }
            }
        }
        e.last = r;
    }

    /// Each node's last report, by node.
    pub fn last(&self) -> Vec<NodeReport> {
        let mut v: Vec<NodeReport> = self.lock().values().map(|n| n.last.clone()).collect();
        v.sort_by_key(|r| r.gid());
        v
    }

    /// Each sub-cluster's latest known Raft leader (`sub_cluster → node_id`),
    /// choosing the highest `(term, at_us)` among nodes reporting `role == "leader"`.
    pub fn leaders(&self) -> BTreeMap<usize, u64> {
        let mut best: BTreeMap<usize, (u64, i64, u64)> = BTreeMap::new();
        for n in self.lock().values() {
            let r = &n.last;
            if r.role != "leader" {
                continue;
            }
            let cand = (r.term, r.at_us, r.node);
            match best.get(&r.sub_cluster) {
                Some(&(t, at, _)) if (t, at) >= (r.term, r.at_us) => {}
                _ => {
                    best.insert(r.sub_cluster, cand);
                }
            }
        }
        best.into_iter().map(|(sc, (_, _, id))| (sc, id)).collect()
    }

    /// Node `node`'s reports by minute since `since_us`.
    pub fn history(&self, node: u64, since_us: i64) -> Vec<NodeReport> {
        self.lock()
            .get(&node)
            .map(|n| {
                n.minutes
                    .iter()
                    .filter(|(_, r)| r.at_us >= since_us)
                    .map(|(_, r)| r.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// The catalog members as `QUEEN_CATALOG_PEERS` lists them (the format of
/// `QUEEN_RAFT_PEERS`: `id=raft/http,...`): `(id, raft, http)`.
pub fn members_from_env() -> Result<Vec<(u64, String, String)>, String> {
    let Ok(v) = std::env::var("QUEEN_CATALOG_PEERS") else {
        return Ok(Vec::new());
    };
    parse_members(&v)
}

/// [`members_from_env`]'s parser.
pub fn parse_members(v: &str) -> Result<Vec<(u64, String, String)>, String> {
    let mut out = Vec::new();
    for part in v.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (id, rest) = part
            .split_once('=')
            .ok_or_else(|| format!("QUEEN_CATALOG_PEERS: `{part}` is not id=raft/http"))?;
        let id: u64 = id
            .trim()
            .parse()
            .map_err(|_| format!("QUEEN_CATALOG_PEERS: `{id}` is not a node id"))?;
        let (raft, http) = rest.split_once('/').unwrap_or((rest, ""));
        out.push((id, raft.trim().to_string(), http.trim().to_string()));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A move keeps its source's copy only until its keep time: a
    /// sub-cluster a move ever touched can be retired once that passed, also
    /// while its row still says `keeping`. Unless the target does not say that
    /// it has the namespace: the copy may be all there is then.
    #[test]
    fn a_move_keeps_its_copy_only_until_its_keep_time() {
        let mut m: MoveRow = serde_json::from_value(serde_json::json!({
            "id": "m-1", "tenant": "t", "namespace": "billing", "from": 0, "to": 1,
            "step": "keeping", "startedUs": 1, "updatedUs": 2, "keepUntilUs": 1_000,
        }))
        .expect("a move row");
        assert!(m.keeps_copy(999));
        assert!(!m.keeps_copy(1_000), "past its keep time it keeps nothing");
        m.unconfirmed_us = Some(1_000);
        assert!(m.keeps_copy(i64::MAX), "its target is silent: it is kept");
        m.unconfirmed_us = None;
        m.keep_until_us = None;
        assert!(m.keeps_copy(i64::MAX), "a keep without a time is kept");
        m.step = "done".into();
        assert!(!m.keeps_copy(0));
    }

    fn row(key: &str, value: Value, version: u64) -> CatalogRow {
        CatalogRow {
            key: key.into(),
            value,
            version,
        }
    }

    #[test]
    fn a_copy_takes_changes_in_and_says_who_is_where() {
        let mut c = CatalogCopy::default();
        let n1 = serde_json::to_value(NodeRow {
            id: 1,
            name: "n1".into(),
            sub_cluster: 0,
            raft: "10.0.0.1:6633".into(),
            http: "10.0.0.1:6632".into(),
            kafka: None,
            zone: None,
            catalog_member: true,
        })
        .unwrap();
        let n4 = serde_json::to_value(NodeRow {
            id: 4,
            name: "n4".into(),
            sub_cluster: 1,
            raft: "10.0.0.4:6633".into(),
            http: "10.0.0.4:6632".into(),
            kafka: Some("10.0.0.4:9092".into()),
            zone: None,
            catalog_member: false,
        })
        .unwrap();
        let s1 = serde_json::to_value(SubClusterRow {
            id: 1,
            state: SubState::Active,
            created_us: 5,
            retired_us: None,
        })
        .unwrap();
        assert!(c.apply(&[
            row("node/0/1", n1, 3),
            row("node/1/4", n4, 7),
            row("sub/1", s1, 8)
        ]));
        assert_eq!(c.version, 8);
        assert_eq!(c.raft_addrs_of(1), vec!["10.0.0.4:6633".to_string()]);
        assert_eq!(c.nodes_of(0), 1);
        assert!(!c.apply(&[]), "nothing new");
        let dir = std::env::temp_dir().join(format!("queen-catalog-copy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("catalog.json");
        c.save(&p).unwrap();
        assert_eq!(CatalogCopy::load(&p), Some(c));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn nodes_with_one_id_in_two_sub_clusters_are_two_nodes() {
        let node = |sub: usize| NodeRow {
            id: 1,
            name: format!("queen-{sub}-0"),
            sub_cluster: sub,
            raft: format!("queen-{sub}-0:7400"),
            http: format!("queen-{sub}-0:6632"),
            kafka: None,
            zone: None,
            catalog_member: sub == 0,
        };
        let mut c = CatalogCopy::default();
        c.apply(&[
            row(&node_key(0, 1), serde_json::to_value(node(0)).unwrap(), 1),
            row(&node_key(1, 1), serde_json::to_value(node(1)).unwrap(), 2),
        ]);
        assert_eq!(c.nodes.len(), 2);
        assert_eq!(c.raft_addrs_of(1), vec!["queen-1-0:7400".to_string()]);
        let reports = Reports::default();
        for sub in [0, 1] {
            reports.put(NodeReport {
                node: 1,
                sub_cluster: sub,
                ..NodeReport::default()
            });
        }
        assert_eq!(reports.last().len(), 2, "two nodes, two reports");
    }

    /// A row that this node wrote does not hide one that another node wrote
    /// right before it: the next report brings every row above the copy's
    /// version. Until 2026-12-23 the copy took the version of its own row.
    #[test]
    fn a_nodes_own_row_leaves_the_copys_version() {
        let home = |tenant: &str, version: u64| {
            let home = HomeRow {
                tenant: tenant.into(),
                sub_cluster: 1,
                version: 1,
                updated_us: 1,
            };
            row(&home_key(tenant), serde_json::json!(home), version)
        };
        let mut c = CatalogCopy::default();
        c.apply(&[home("acme", 4)]);
        c.note(home("initech", 6));
        assert_eq!((c.version, c.home_of("initech")), (4, 1));
        assert_eq!(c.home_of("globex"), 0, "not known yet");
        c.apply(&[home("globex", 5), home("initech", 6)]);
        assert_eq!((c.version, c.home_of("globex")), (6, 1));
        // A report can bring a later row of another node before this node has
        // the answer to its own write: the later one stays.
        let default_home = |sub: usize, version: u64| {
            let value = serde_json::json!({"subCluster": sub});
            row(DEFAULT_HOME_KEY, value, version)
        };
        c.apply(&[default_home(2, 8)]);
        c.note(default_home(1, 7));
        assert_eq!((c.version, c.default_home), (8, 2));
        assert_eq!(c.home_of("hooli"), 0, "no home is read off that row");
    }

    /// A call to every sub-cluster is for those that are listed and not retired.
    /// One that is listed and never had a node has nothing to answer with.
    #[test]
    fn a_retired_sub_cluster_is_not_among_those_to_ask() {
        let mut c = CatalogCopy::default();
        for (id, state, nodes) in [
            (0, SubState::Active, 1),
            (1, SubState::Retired, 1),
            (3, SubState::Joining, 1),
            (4, SubState::Active, 0),
        ] {
            let sub = SubClusterRow {
                id,
                state,
                created_us: 1,
                retired_us: None,
            };
            c.subs.insert(id, sub);
            for n in 1..=nodes {
                let node = NodeRow {
                    id: n,
                    name: format!("queen-{id}-{n}"),
                    sub_cluster: id,
                    raft: format!("queen-{id}-{n}:7400"),
                    http: format!("queen-{id}-{n}:6632"),
                    kafka: None,
                    zone: None,
                    catalog_member: false,
                };
                c.nodes.insert(node.gid(), node);
            }
        }
        assert!(c.subs_to_ask().into_iter().eq([0, 3]), "{c:?}");
    }

    #[test]
    fn a_report_over_the_cap_is_cut_not_refused() {
        let mut r = NodeReport {
            node: 1,
            ..NodeReport::default()
        };
        for i in 0..1_000u64 {
            r.namespaces.push(NsLoad {
                tenant: "acme".into(),
                namespace: format!("ns-{i:04}-with-a-long-name-to-fill-the-report"),
                bytes: i,
                push_per_s: i as f64,
                ..NsLoad::default()
            });
            r.pairs.push(PairLoad {
                tenant: "acme".into(),
                a: format!("a-{i}"),
                b: format!("b-{i}"),
                steps_per_s: i as f64,
            });
        }
        r.cap();
        assert!(r.namespaces.len() <= REPORT_TOP);
        assert!(serde_json::to_vec(&r).unwrap().len() <= REPORT_CAP_BYTES);
        assert_eq!(r.namespaces[0].bytes, 999, "the most loaded kept first");
        let rest = r.rest.as_ref().expect("the rest summed");
        let kept: u64 = r.namespaces.iter().map(|n| n.bytes).sum();
        assert_eq!(
            rest.bytes + kept,
            (0..1_000u64).sum::<u64>(),
            "nothing lost"
        );
        assert_eq!(r.pairs_rest + r.pairs.len() as u64, 1_000);
    }

    #[test]
    fn members_parse_as_the_raft_peers_do() {
        assert_eq!(
            parse_members("1=10.0.0.1:6633/10.0.0.1:6632, 2=10.0.0.2:6633").unwrap(),
            vec![
                (1, "10.0.0.1:6633".into(), "10.0.0.1:6632".into()),
                (2, "10.0.0.2:6633".into(), "".into())
            ]
        );
        assert!(parse_members("x=1").is_err());
        assert!(parse_members("1").is_err());
    }

    #[test]
    fn reports_keep_the_last_and_one_a_minute() {
        let reports = Reports::default();
        for s in 0..180 {
            reports.put(NodeReport {
                node: 7,
                at_us: s * 1_000_000,
                applied: s as u64,
                ..NodeReport::default()
            });
        }
        assert_eq!(reports.last()[0].applied, 179);
        let h = reports.history(gid(0, 7), 0);
        assert_eq!(h.len(), 3, "three minutes");
        assert_eq!(h[0].applied, 59, "the last of each minute");
    }

    /// A node's log, store, traffic, work and gate are read from its block
    /// of `GET /api/v1/raft/status` as `local_node_json` writes it.
    #[test]
    fn a_report_takes_its_log_store_traffic_and_work_from_the_nodes_block() {
        let block = serde_json::json!({
            "nodeId": 1, "state": "leader", "appliedIndex": 85428, "lastLogIndex": 85431,
            "log": {"files": 8, "bytes": 25165824},
            "store": {"mapBytes": 2147483648u64, "usedBytes": 6710886, "mapUsedPct": 0.31,
                      "readersInUse": 1, "maxReaders": 126},
            "host": {"cpuPct": 6.0, "disk": {"totalBytes": 100, "usedBytes": 91, "usedPct": 91.0,
                     "gate": true, "highPct": 99.0, "lowPct": 98.5, "writesRefused": false}},
            "traffic": {"windowSeconds": 5, "raft": {
                "sentBytesPerSec": 270000.0, "receivedBytesPerSec": 1200.0,
                "snapshot": {"sentBytesPerSec": 0.0, "receivedBytesPerSec": 512.0}}},
            "work": {"windowSeconds": 5, "commitsPerSec": 79.0, "commandsPerSec": 126.0,
                     "transactionsPerSec": 0.0, "connections": {"broker": 30, "proxy": 1}},
            "replication": [{"nodeId": 2, "matchIndex": 85420, "heartbeatAgeMs": 41},
                            {"nodeId": 3, "matchIndex": null, "heartbeatAgeMs": null}],
        });
        let l = NodeLive::from_block(&block);
        assert_eq!(l.log_bytes, Some(25_165_824));
        assert_eq!(l.log_files, Some(8));
        assert_eq!(l.map_bytes, Some(2_147_483_648));
        assert_eq!(l.map_used_bytes, Some(6_710_886));
        assert_eq!(l.map_used_pct, Some(0.31));
        assert_eq!(l.readers, Some(1));
        assert_eq!(l.max_readers, Some(126));
        assert_eq!(l.raft_sent_per_s, Some(270_000.0));
        assert_eq!(l.raft_received_per_s, Some(1_200.0));
        assert_eq!(l.snapshot_received_per_s, Some(512.0));
        assert_eq!(l.traffic_window_s, Some(5));
        assert_eq!(l.commits_per_s, Some(79.0));
        assert_eq!(l.commands_per_s, Some(126.0));
        assert_eq!(l.connections, Some(31), "every listener's together");
        assert_eq!(l.disk_gate, Some(true));
        assert_eq!(l.disk_high_pct, Some(99.0));
        assert_eq!(l.disk_low_pct, Some(98.5));
        assert_eq!(l.writes_refused, Some(false));
        assert_eq!(l.last_log_index, Some(85_431));
        assert_eq!(
            l.followers,
            vec![
                FollowerSeen {
                    node: 2,
                    heartbeat_age_ms: Some(41),
                    match_index: Some(85_420),
                },
                FollowerSeen {
                    node: 3,
                    heartbeat_age_ms: None,
                    match_index: None,
                },
            ]
        );
        // A block that says nothing (a follower before its first interval).
        assert_eq!(
            NodeLive::from_block(&serde_json::json!({"nodeId": 2})),
            NodeLive::default()
        );
    }

    /// The last report keeps a node's log, store and traffic; the minutes
    /// of the history do not.
    #[test]
    fn the_history_keeps_no_nodes_live_numbers() {
        let reports = Reports::default();
        reports.put(NodeReport {
            node: 7,
            at_us: 1_000_000,
            live: Some(NodeLive {
                log_bytes: Some(1),
                ..NodeLive::default()
            }),
            ..NodeReport::default()
        });
        assert_eq!(
            reports.last()[0].live.as_ref().and_then(|l| l.log_bytes),
            Some(1)
        );
        let h = reports.history(gid(0, 7), 0);
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].live, None);
    }
}
