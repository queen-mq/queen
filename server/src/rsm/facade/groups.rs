//! Tenants spread over several Raft groups in one process
//! (`QUEEN_RAFT_GROUPS`, default 1).
//!
//! Each group is a whole Queen state machine — its own log, store, batcher,
//! leader and data directory — and a tenant lives in exactly one group. The
//! Queen contract makes that sound with no cross-group protocol: a command
//! (a transaction included) carries ONE tenant, so it only ever touches its
//! own group; tenants never share a queue, a log or a leader election, and
//! each group scales (and fails over) on its own.
//!
//! Placement is a pure function every node computes the same way: an explicit
//! `QUEEN_TENANT_GROUPS=tenant=group,...` entry, else a stable hash of the
//! tenant name. A tenant's group never changes while it has data (there is no
//! migration yet), so the override is for NEW tenants: pin a big tenant to its
//! own group before it writes.
//!
//! On a cluster, group `g`'s Raft RPCs listen on the node's raft port + `g`,
//! and group `g` prefers the member at position `g mod n` as its leader, so
//! with as many groups as nodes every node leads one group and follows the
//! others: the followers are no longer idle.
//!
//! [`GroupRouter`] implements [`Rsm`] by dispatching every call on its
//! tenant, so the HTTP layer is unchanged.
//!
//! # A standby with several groups
//!
//! The cluster link ([`crate::rsm::link`]) is group by group: a standby's
//! group `g` replays the source's group `g`, read on the source's Raft port
//! plus `g`, and each group has its own position in its own source log. That
//! holds a tenant where this router looks for it only while both clusters
//! place tenants the same way, so every link call carries the group's
//! [`placement`] and the source refuses another's.
//!
//! Nothing ties the groups' positions together, and nothing has to: no
//! command touches two groups, so every tenant's state is a prefix of one
//! log. A promoted standby holds each group up to the point that group had
//! reached, which is not one instant of the source.
//!
//! The link's two routes speak for the whole node — its status lists every
//! group, a promotion promotes every group ([`GroupRouter::link_promote`]) —
//! where every other route is one tenant's and so one group's.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

use super::*;
use crate::rsm::link::wire::Placement;

/// A node of a cluster made of sub-clusters: its catalog copy and report.
pub mod cluster;
/// The driver of a namespace move (PLAN_GROUPS_AND_MOVES.md, part 4).
pub mod mover;
/// Namespace routing (`QUEEN_NAMESPACE_GROUPS`, PLAN_NAMESPACES.md phase 1).
pub(crate) mod nsroute;
/// A raft group this node does not run (`QUEEN_GROUP_MEMBERS`, phase 2).
pub mod remote;
/// Which group served a request and who leads it: the answer's headers.
pub mod served;
/// Streams (`/streams/v1/*`) over the groups.
mod streams;

/// `QUEEN_RAFT_GROUPS`: how many Raft groups this node runs (default 1, at
/// most 64). Every node of a cluster must use the same value.
pub fn groups_from_env() -> usize {
    crate::config::env_usize("QUEEN_RAFT_GROUPS")
        .unwrap_or(1)
        .clamp(1, 64)
}

/// `QUEEN_NAMESPACE_GROUPS`: how many raft groups this node runs AFTER the
/// tenant groups, for declared namespaces (`crate::namespaces`; default 0).
/// A namespace group is no tenant's default: it holds only the namespaces
/// declared in it, and numbers its partitions in its own range. Adding some
/// leaves every tenant where `QUEEN_RAFT_GROUPS` puts it, which is why they
/// are counted apart. Every node of a cluster must use the same value; the
/// groups together are at most 64.
pub fn namespace_groups_from_env(tenant_groups: usize) -> usize {
    crate::config::env_usize("QUEEN_NAMESPACE_GROUPS")
        .unwrap_or(0)
        .min(crate::namespaces::MAX_GROUPS.saturating_sub(tenant_groups))
}

/// `QUEEN_GROUP_MEMBERS`: the nodes each raft group runs on, as
/// `group=node,node;group=node,...` (node ids of `QUEEN_RAFT_PEERS`), so a
/// group can live on nodes of its own (PLAN_NAMESPACES.md phase 2). A group
/// not listed runs on every node, as every group did before. `peers`: the
/// cluster's node ids. The answer has one member list per group, in id order.
pub fn group_members_from_env(groups: usize, peers: &[u64]) -> Result<Vec<Vec<u64>>, String> {
    parse_group_members(
        &std::env::var("QUEEN_GROUP_MEMBERS").unwrap_or_default(),
        groups,
        peers,
    )
}

/// [`group_members_from_env`]'s parser.
pub fn parse_group_members(
    raw: &str,
    groups: usize,
    peers: &[u64],
) -> Result<Vec<Vec<u64>>, String> {
    let mut all: Vec<u64> = peers.to_vec();
    all.sort_unstable();
    let mut out: Vec<Vec<u64>> = vec![all.clone(); groups];
    let mut seen = vec![false; groups];
    for part in raw.split(';').map(str::trim).filter(|p| !p.is_empty()) {
        let (g, ids) = part
            .split_once('=')
            .ok_or_else(|| format!("QUEEN_GROUP_MEMBERS: `{part}` is not `group=node,node`"))?;
        let g: usize = g
            .trim()
            .parse()
            .map_err(|_| format!("QUEEN_GROUP_MEMBERS: `{g}` is not a group number"))?;
        if g >= groups {
            return Err(format!(
                "QUEEN_GROUP_MEMBERS: group {g}, but this cluster runs {groups} groups"
            ));
        }
        if std::mem::replace(&mut seen[g], true) {
            return Err(format!("QUEEN_GROUP_MEMBERS: group {g} is listed twice"));
        }
        let mut members = Vec::new();
        for id in ids.split(',').map(str::trim).filter(|i| !i.is_empty()) {
            let id: u64 = id
                .parse()
                .map_err(|_| format!("QUEEN_GROUP_MEMBERS: `{id}` is not a node id"))?;
            if !all.contains(&id) {
                return Err(format!(
                    "QUEEN_GROUP_MEMBERS: node {id} of group {g} is not in QUEEN_RAFT_PEERS"
                ));
            }
            if members.contains(&id) {
                return Err(format!(
                    "QUEEN_GROUP_MEMBERS: node {id} is twice in group {g}"
                ));
            }
            members.push(id);
        }
        if members.is_empty() {
            return Err(format!("QUEEN_GROUP_MEMBERS: group {g} has no member"));
        }
        members.sort_unstable();
        out[g] = members;
    }
    Ok(out)
}

/// Group `group`'s [`crate::namespaces::GroupPlace`]: what its namespace
/// fences judge by.
pub fn group_place(
    group: usize,
    tenant_groups: usize,
    overrides: &Arc<HashMap<String, usize>>,
) -> crate::namespaces::GroupPlace {
    crate::namespaces::GroupPlace {
        group,
        tenant_groups: tenant_groups.max(1),
        pins: overrides.clone(),
    }
}

/// `QUEEN_TENANT_GROUPS`: `tenant=group,...` placements that override the hash.
pub fn overrides_from_env(groups: usize) -> Result<HashMap<String, usize>, String> {
    let raw = std::env::var("QUEEN_TENANT_GROUPS").unwrap_or_default();
    let mut out = HashMap::new();
    for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (tenant, g) = part
            .rsplit_once('=')
            .ok_or_else(|| format!("QUEEN_TENANT_GROUPS: `{part}` is not `tenant=group`"))?;
        let g: usize = g
            .trim()
            .parse()
            .map_err(|_| format!("QUEEN_TENANT_GROUPS: `{g}` is not a group number"))?;
        if g >= groups {
            return Err(format!(
                "QUEEN_TENANT_GROUPS: group {g} for `{tenant}`, but QUEEN_RAFT_GROUPS={groups}"
            ));
        }
        out.insert(tenant.trim().to_string(), g);
    }
    Ok(out)
}

/// The group `tenant` lives in: the override, else a stable hash.
pub fn group_of(tenant: &str, groups: usize, overrides: &HashMap<String, usize>) -> usize {
    if let Some(g) = overrides.get(tenant) {
        return *g;
    }
    if groups <= 1 {
        return 0;
    }
    (xxhash_rust::xxh3::xxh3_64(tenant.as_bytes()) % groups as u64) as usize
}

/// Group `group`'s [`Placement`] in a cluster of `groups`: what a link call
/// of that group states.
///
/// The pins are a digest of the `overrides` that put a tenant somewhere else
/// than its name does. A pin that names the group the hash gives changes
/// nothing and is left out, so two clusters that write their pins differently
/// and place every tenant alike still link.
pub fn placement(group: usize, groups: usize, overrides: &HashMap<String, usize>) -> Placement {
    placement_with(group, groups, 0, overrides)
}

/// [`placement`] in a cluster that also runs `nsgroups` namespace groups.
pub fn placement_with(
    group: usize,
    groups: usize,
    nsgroups: usize,
    overrides: &HashMap<String, usize>,
) -> Placement {
    let none = HashMap::new();
    let mut moved: Vec<(&str, usize)> = overrides
        .iter()
        .filter(|(tenant, g)| group_of(tenant, groups, &none) != **g)
        .map(|(tenant, g)| (tenant.as_str(), *g))
        .collect();
    moved.sort_unstable();
    let pins = if moved.is_empty() {
        String::new()
    } else {
        // `tenant=group`, a line each: the group is digits, so the last `=`
        // of a line ends the tenant's name whatever the name holds.
        let mut text = String::new();
        for (tenant, g) in moved {
            text.push_str(&format!("{tenant}={g}\n"));
        }
        format!("{:016x}", xxhash_rust::xxh3::xxh3_64(text.as_bytes()))
    };
    Placement {
        group,
        groups,
        nsgroups,
        pins,
    }
}

/// Several groups behind one [`Rsm`].
pub struct GroupRouter {
    /// Who answers for each group number, and whether this node runs it:
    /// swapped whole when a sub-cluster joins (part 2 of
    /// PLAN_GROUPS_AND_MOVES.md). Read with no lock (an `ArcSwap`): nearly
    /// every request reads it, often once per item, on every core.
    table: arc_swap::ArcSwap<Table>,
    /// How many of the groups, from the first, place tenants
    /// (`QUEEN_RAFT_GROUPS`); the rest are namespace groups.
    tenant_groups: usize,
    /// The first local group's notifier, kept: the trait hands out a
    /// reference, and the table is swapped.
    notifier: Option<Arc<Notifier>>,
    overrides: HashMap<String, usize>,
    /// Every tenant's namespace catalog as this node last read it
    /// ([`nsroute`]): used only with namespace groups.
    catalogs: Arc<nsroute::Catalogs>,
    /// Which group had each stream query last.
    queries: streams::Queries,
    /// Steps across namespaces this node ran, by how they ended, and the
    /// ones its resolver finished for a router that went away.
    steps: nsroute::StepCounters,
    /// On a node of sub-clusters: its catalog copy and report (part 1).
    cluster: Option<Arc<cluster::ClusterView>>,
}

/// The router's groups ([`GroupRouter::table`]).
pub struct Table {
    /// The handle of each group number: this node's facade, or a remote one.
    pub groups: Vec<Arc<dyn Rsm>>,
    /// Whether this node runs each group.
    pub local: Vec<bool>,
}

/// Group `g`'s part of an answer about the cluster link: what the group
/// answered, with its number — and its status when that is not 200, so a
/// group that could not answer reads as one beside those that did.
fn link_part(g: usize, out: Result<ApiOut, RsmError>) -> (u16, serde_json::Value) {
    let (status, body) = match out {
        Ok(out) => (out.status, serde_json::from_str(&out.body).ok()),
        Err(e) => (
            503,
            Some(serde_json::json!({"code": e.code(), "error": e.to_string()})),
        ),
    };
    let mut part = match body {
        Some(serde_json::Value::Object(fields)) => serde_json::Value::Object(fields),
        _ => serde_json::json!({}),
    };
    part["group"] = serde_json::json!(g);
    if status != 200 {
        part["status"] = serde_json::json!(status);
    }
    (status, part)
}

/// What the groups' parts say together, in the shape one group's answer has:
/// a `role`, and every group's own part under `groups`. The role is the one
/// every group has; `mixed` when they differ or one did not say — a standby
/// promoted in part, or made of groups that were not all standbys.
fn link_of(parts: Vec<serde_json::Value>) -> serde_json::Value {
    let mut roles = parts.iter().map(|p| p["role"].as_str());
    let role = match roles.next().flatten() {
        Some(role) if roles.all(|r| r == Some(role)) => role.to_string(),
        _ => "mixed".to_string(),
    };
    let mut out = serde_json::Map::new();
    out.insert("role".into(), role.into());
    out.insert("groups".into(), serde_json::Value::Array(parts));
    serde_json::Value::Object(out)
}

impl GroupRouter {
    /// Every group a tenant group.
    pub fn new(groups: Vec<Arc<dyn Rsm>>, overrides: HashMap<String, usize>) -> GroupRouter {
        let tenant_groups = groups.len();
        GroupRouter::with_namespaces(groups, tenant_groups, overrides)
    }

    /// The first `tenant_groups` of `groups` place tenants; the rest are
    /// namespace groups (`QUEEN_NAMESPACE_GROUPS`).
    pub fn with_namespaces(
        groups: Vec<Arc<dyn Rsm>>,
        tenant_groups: usize,
        overrides: HashMap<String, usize>,
    ) -> GroupRouter {
        assert!(!groups.is_empty(), "a group router needs a group");
        let local = vec![true; groups.len()];
        GroupRouter::with_remote(groups, local, tenant_groups, overrides)
    }

    /// [`GroupRouter::with_namespaces`] on a node that runs some of the groups
    /// only: `local[g]` says whether it runs group `g`.
    pub fn with_remote(
        groups: Vec<Arc<dyn Rsm>>,
        local: Vec<bool>,
        tenant_groups: usize,
        overrides: HashMap<String, usize>,
    ) -> GroupRouter {
        assert!(!groups.is_empty(), "a group router needs a group");
        assert!(
            (1..=groups.len()).contains(&tenant_groups),
            "a group router places tenants over 1..=its groups"
        );
        assert_eq!(local.len(), groups.len(), "one flag a group");
        assert!(local.iter().any(|l| *l), "a node runs a group");
        let first = local.iter().position(|l| *l).unwrap_or(0);
        let notifier = groups[first].notifier().cloned();
        GroupRouter {
            table: arc_swap::ArcSwap::from_pointee(Table { groups, local }),
            tenant_groups,
            notifier,
            overrides,
            catalogs: Default::default(),
            queries: Default::default(),
            steps: Default::default(),
            cluster: None,
        }
    }

    /// The groups as they are now: a guard on the current table, taken with
    /// no lock and no write to memory another core reads. Hold it briefly: a
    /// caller that keeps the table across an await takes [`Self::table_owned`].
    pub(crate) fn table(&self) -> arc_swap::Guard<Arc<Table>> {
        self.table.load()
    }

    /// The groups as they are now, owned.
    pub(crate) fn table_owned(&self) -> Arc<Table> {
        self.table.load_full()
    }

    /// Group `g`'s handle. A number past the table is a broken caller, as an
    /// index past a vector was.
    pub(crate) fn group(&self, g: usize) -> Arc<dyn Rsm> {
        self.table().groups[g].clone()
    }

    /// Group `g`'s handle, when the table has it.
    pub(crate) fn group_opt(&self, g: usize) -> Option<Arc<dyn Rsm>> {
        self.table().groups.get(g).cloned()
    }

    /// How many group numbers the table holds.
    pub(crate) fn group_count(&self) -> usize {
        self.table().groups.len()
    }

    /// Whether this node runs group `g`.
    pub(crate) fn is_local(&self, g: usize) -> bool {
        self.table().local.get(g).copied().unwrap_or(false)
    }

    /// Put `handle` at group number `g`: a sub-cluster that joined, or new
    /// addresses for one. Numbers between the last and `g` get a handle with
    /// no address, which answers that it cannot reach its group. The table is
    /// swapped whole: a call in flight keeps the one it started with.
    pub fn set_group(&self, g: usize, handle: Arc<dyn Rsm>, local: bool) {
        // A writer is rare (a sub-cluster joins, or gets new addresses): the
        // new table is made from the newest one and swapped in, again if
        // another writer swapped first.
        self.table.rcu(|t| {
            let mut groups = t.groups.clone();
            let mut flags = t.local.clone();
            while groups.len() <= g {
                let n = groups.len();
                groups.push(Arc::new(remote::RemoteGroup::new(n, Vec::new(), None)));
                flags.push(false);
            }
            groups[g] = handle.clone();
            flags[g] = local;
            Table {
                groups,
                local: flags,
            }
        });
    }

    /// The first group this node runs: the one that answers for the node
    /// where one group must (its bootstrap, its notifier, its cluster id).
    fn first_local(&self) -> Arc<dyn Rsm> {
        let t = self.table();
        let g = t.local.iter().position(|l| *l).unwrap_or(0);
        t.groups[g].clone()
    }

    /// The group number of `tenant`'s default namespace (its home sub-cluster):
    /// honours the highest-versioned home known from either a `WrongGroup`
    /// redirect (`Catalogs`) or the cluster catalog (`CatalogCopy.homes` /
    /// `default_home`), falling back to static tenant hashing / pins.
    fn default_group(&self, tenant: &str) -> usize {
        // Nearly every request asks this, often once per item, on every core:
        // the table, the learned homes and the catalog's homes are each read
        // through a snapshot swapped whole on a change, with no lock.
        let n = self.group_count();
        let learned = self.catalogs.home_of(tenant).filter(|(g, _)| *g < n);
        let from_cluster = self
            .cluster
            .as_ref()
            .map(|v| v.home_of(tenant))
            .filter(|(g, _)| *g < n);
        match (learned, from_cluster) {
            (Some((lg, lv)), Some((cg, cv))) => {
                if lv >= cv {
                    lg
                } else {
                    cg
                }
            }
            (Some((lg, _)), None) => lg,
            (None, Some((cg, _))) => cg,
            (None, None) => group_of(tenant, self.tenant_groups, &self.overrides),
        }
    }

    fn pick(&self, tenant: &str) -> Arc<dyn Rsm> {
        self.group(self.default_group(tenant))
    }

    /// Note that group `g` answers the request in flight: the HTTP edge names
    /// it and its leader in the answer's headers ([`served`]). Its leader is
    /// read only inside a request's scope.
    fn note(&self, g: usize) {
        if let Some(r) = self.group_opt(g) {
            served::note(g, || r.group_leader());
        }
    }

    /// Group `g`, noted as the one that answers ([`GroupRouter::note`]): for a
    /// call sent to one group, with no refusal to send it elsewhere.
    fn serving(&self, g: usize) -> Arc<dyn Rsm> {
        self.note(g);
        self.group(g)
    }

    /// The tenant's default group, noted as the one that answers.
    fn serve(&self, tenant: &str) -> Arc<dyn Rsm> {
        self.serving(self.default_group(tenant))
    }

    /// One of the link's two routes, asked of every active group / sub-cluster
    /// at once. 200 when every target answered 200, else the first other
    /// status; the body lists every target's answer either way.
    async fn link_route(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let targets: Vec<(usize, Arc<dyn Rsm>)> = if let Some(view) = &self.cluster {
            let copy = view.copy();
            self.sub_clusters_to_ask(&copy)
                .into_iter()
                .filter_map(|n| self.group_opt(n).map(|g| (n, g)))
                .collect()
        } else {
            self.table().groups.iter().cloned().enumerate().collect()
        };
        let answers = futures_util::future::join_all(
            targets.iter().map(|(_, g)| g.api(ctx.clone(), req.clone())),
        )
        .await;
        let mut status = 200u16;
        let mut parts = Vec::with_capacity(answers.len());
        let is_cluster = self.cluster.is_some();
        for ((g, _), out) in targets.into_iter().zip(answers) {
            let (s, mut part) = link_part(g, out);
            if is_cluster {
                part["subCluster"] = serde_json::json!(g);
            }
            if s != 200 && status == 200 {
                status = s;
            }
            parts.push(part);
        }
        let mut body = link_of(parts);
        if let Some(view) = &self.cluster {
            let promoted = view.copy().link_promoted;
            if promoted {
                body["catalogPromoted"] = serde_json::json!(true);
            }
        }
        Ok(ApiOut::json(status, body.to_string()))
    }

    /// `POST /api/v1/system/link/promote` on a node of several groups /
    /// sub-clusters: every active group is promoted, each by its own leader,
    /// at the point its own replay had reached.
    ///
    /// On a sub-cluster deployment with a catalog, promotion also records
    /// `link/promoted` in the catalog so logical source-catalog mirroring stops
    /// permanently.
    async fn link_promote(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        let mut out = self.link_route(ctx, req).await?;
        if self.cluster.is_some() {
            let any_promoted = out.status == 200
                || serde_json::from_str::<serde_json::Value>(&out.body)
                    .ok()
                    .and_then(|v| {
                        v.get("groups").and_then(|g| g.as_array()).map(|arr| {
                            arr.iter()
                                .any(|p| p.get("role").and_then(|r| r.as_str()) == Some("promoted"))
                        })
                    })
                    .unwrap_or(false);
            if any_promoted {
                let marked = self.mark_catalog_link_promoted().await;
                if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(&out.body) {
                    v["catalogPromoted"] = serde_json::json!(marked);
                    out.body = v.to_string();
                }
            }
        }
        if out.status != 200 {
            tracing::error!(
                target: "rsm",
                status = out.status,
                answer = %out.body,
                "rsm link: not every raft group of this standby was promoted: repeat the call",
            );
        }
        Ok(out)
    }
}

/// A group's membership answer with the group it is of: `"group": g`, and
/// `"catalog": true` for the catalog's own, so a reader that asked for the
/// catalog can tell the answer of a node that knows no catalog (an older
/// release answers with its one group's) from the catalog's.
fn tag_group(out: ApiOut, group: usize) -> ApiOut {
    let Ok(serde_json::Value::Object(mut body)) =
        serde_json::from_str::<serde_json::Value>(&out.body)
    else {
        return out;
    };
    body.insert("group".into(), serde_json::json!(group));
    if group == crate::namespaces::CATALOG_GROUP {
        body.insert("catalog".into(), serde_json::Value::Bool(true));
    }
    ApiOut::json(out.status, serde_json::Value::Object(body).to_string())
}

/// Add `group="g"` to every sample line of a Prometheus exposition, so the
/// groups' identical metric names stay distinct series.
fn label_group(text: &str, g: usize, keep_meta: bool) -> String {
    let mut out = String::with_capacity(text.len() + text.len() / 8);
    for line in text.lines() {
        if line.starts_with('#') {
            if keep_meta {
                out.push_str(line);
                out.push('\n');
            }
            continue;
        }
        if line.trim().is_empty() {
            continue;
        }
        // name{labels} value  |  name value
        let name_end = line.find(['{', ' ']).unwrap_or(line.len());
        let (name, rest) = line.split_at(name_end);
        out.push_str(name);
        if let Some(inner) = rest.strip_prefix('{') {
            out.push_str(&format!("{{group=\"{g}\","));
            out.push_str(inner);
        } else {
            out.push_str(&format!("{{group=\"{g}\"}}"));
            out.push_str(rest);
        }
        out.push('\n');
    }
    out
}

#[async_trait]
impl Rsm for GroupRouter {
    fn bootstrap(&self) -> RsmBootstrap {
        let mut b = self.first_local().bootstrap();
        if let Some(view) = &self.cluster {
            let copy = view.copy();
            if let Some(&enabled) = copy.flags.get(crate::switches::Switches::KEY_EPHEMERAL) {
                b.ephemeral_enabled = enabled;
            }
            if !copy.ephemeral_grants.is_empty() {
                let mut by_tenant: std::collections::BTreeMap<
                    String,
                    crate::rsm::effect::QuotaGrant,
                > = b.ephemeral_grants.into_iter().collect();
                for (t, g) in copy.ephemeral_grants {
                    by_tenant.insert(t, g);
                }
                b.ephemeral_grants = by_tenant.into_iter().collect();
            }
        }
        b
    }

    fn route(&self) -> Route {
        // Several groups need every node to serve its own clients
        // (`QUEEN_RAFT_CLIENT_OFFLOAD`): the route is per group, and the HTTP
        // layer asks before it knows the tenant.
        Route::Local
    }

    async fn push(&self, ctx: ReqCtx, req: PushReq) -> Result<PushOut, RsmError> {
        if self.namespaces_on() {
            return self.ns_push(ctx, req).await;
        }
        self.serve(&ctx.tenant).push(ctx, req).await
    }
    async fn push_records(
        &self,
        ctx: ReqCtx,
        items: Vec<RecordPush>,
    ) -> Result<Vec<RecordPushed>, RsmError> {
        if self.namespaces_on() {
            return self.ns_push_records(ctx, items).await;
        }
        self.serve(&ctx.tenant).push_records(ctx, items).await
    }
    async fn fetch_records(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<super::RecordsHeld, RsmError> {
        if self.namespaces_on() {
            return self
                .ns_fetch_records(ctx, entries, max_wait_ms, min_bytes)
                .await;
        }
        self.serve(&ctx.tenant)
            .fetch_records(ctx, entries, max_wait_ms, min_bytes)
            .await
    }
    async fn fetch_log(
        &self,
        ctx: ReqCtx,
        entries: Vec<RecordFetch>,
        max_wait_ms: u64,
        min_bytes: usize,
    ) -> Result<Vec<RecordsFetched>, RsmError> {
        if self.namespaces_on() {
            return self
                .ns_fetch_log(ctx, entries, max_wait_ms, min_bytes)
                .await;
        }
        self.serve(&ctx.tenant)
            .fetch_log(ctx, entries, max_wait_ms, min_bytes)
            .await
    }
    async fn partitions_changed(
        &self,
        ctx: ReqCtx,
        asks: Vec<ChangedAsk>,
    ) -> Result<PartitionsChanged, RsmError> {
        if self.namespaces_on() {
            return self.ns_partitions_changed(ctx, asks).await;
        }
        self.serve(&ctx.tenant).partitions_changed(ctx, asks).await
    }
    async fn pop_wildcard(&self, ctx: ReqCtx, req: PopReq) -> Result<PopOut, RsmError> {
        if self.namespaces_on() {
            let tenant = ctx.tenant.clone();
            return self
                .routed(
                    &ctx,
                    |r, cat| Ok(r.group_of_queue(cat, &tenant, &req.queue)),
                    |g, ctx| {
                        let req = req.clone();
                        async move { g.pop_wildcard(ctx, req).await }
                    },
                )
                .await;
        }
        self.serve(&ctx.tenant).pop_wildcard(ctx, req).await
    }
    async fn pop_pinned(&self, ctx: ReqCtx, req: PopPinnedReq) -> Result<PopOut, RsmError> {
        if self.namespaces_on() {
            let tenant = ctx.tenant.clone();
            return self
                .routed(
                    &ctx,
                    |r, cat| Ok(r.group_of_queue(cat, &tenant, &req.queue)),
                    |g, ctx| {
                        let req = req.clone();
                        async move { g.pop_pinned(ctx, req).await }
                    },
                )
                .await;
        }
        self.serve(&ctx.tenant).pop_pinned(ctx, req).await
    }
    async fn pop_discover(&self, ctx: ReqCtx, req: PopDiscoverReq) -> Result<PopOut, RsmError> {
        if self.namespaces_on() && !req.namespace.is_empty() {
            let tenant = ctx.tenant.clone();
            return self
                .routed(
                    &ctx,
                    |r, cat| Ok(r.group_of_ns(cat, &tenant, &req.namespace)),
                    |g, ctx| {
                        let req = req.clone();
                        async move { g.pop_discover(ctx, req).await }
                    },
                )
                .await;
        }
        self.serve(&ctx.tenant).pop_discover(ctx, req).await
    }
    async fn ack(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError> {
        if self.namespaces_on() {
            return self.ns_ack(ctx, req).await;
        }
        self.serve(&ctx.tenant).ack(ctx, req).await
    }
    async fn renew(&self, ctx: ReqCtx, req: RenewReq) -> Result<RenewOut, RsmError> {
        if self.namespaces_on() {
            return self.ns_renew(ctx, req).await;
        }
        self.serve(&ctx.tenant).renew(ctx, req).await
    }
    async fn transaction(&self, ctx: ReqCtx, req: TxnReq) -> Result<TxnOut, RsmError> {
        if self.namespaces_on() {
            return self.ns_transaction(ctx, req).await;
        }
        self.serve(&ctx.tenant).transaction(ctx, req).await
    }
    async fn dlq_head(&self, ctx: ReqCtx, req: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
        if self.namespaces_on() {
            let g = self.queue_group(&ctx, &req.queue).await;
            return self.serving(g).dlq_head(ctx, req).await;
        }
        self.serve(&ctx.tenant).dlq_head(ctx, req).await
    }
    async fn has_pending(&self, ctx: ReqCtx, req: PendingReq) -> Result<bool, RsmError> {
        if self.namespaces_on() {
            let g = self.queue_group(&ctx, &req.queue).await;
            return self.serving(g).has_pending(ctx, req).await;
        }
        self.serve(&ctx.tenant).has_pending(ctx, req).await
    }
    async fn depth(&self, ctx: ReqCtx, req: DepthReq) -> Result<DepthOut, RsmError> {
        if self.namespaces_on() {
            let tenant = ctx.tenant.clone();
            return self
                .routed(
                    &ctx,
                    |r, cat| Ok(r.group_of_queue(cat, &tenant, &req.queue)),
                    |g, ctx| {
                        let req = req.clone();
                        async move { g.depth(ctx, req).await }
                    },
                )
                .await;
        }
        self.serve(&ctx.tenant).depth(ctx, req).await
    }
    async fn kv(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        if self.namespaces_on() {
            return self.ns_kv(ctx, req, false).await;
        }
        self.serve(&ctx.tenant).kv(ctx, req).await
    }
    async fn kv_raw(&self, ctx: ReqCtx, req: KvReq) -> Result<KvOut, KvFailure> {
        if self.namespaces_on() {
            return self.ns_kv(ctx, req, true).await;
        }
        self.serve(&ctx.tenant).kv_raw(ctx, req).await
    }
    async fn kv_list(&self, ctx: ReqCtx, req: KvListReq) -> Result<String, KvFailure> {
        if self.namespaces_on() {
            return self.ns_kv_list(ctx, req).await;
        }
        self.serve(&ctx.tenant).kv_list(ctx, req).await
    }
    async fn kv_namespaces(&self, ctx: ReqCtx) -> Result<String, KvFailure> {
        if self.namespaces_on() {
            return self.ns_kv_namespaces(ctx).await;
        }
        self.serve(&ctx.tenant).kv_namespaces(ctx).await
    }
    async fn timers_apply(&self, ctx: ReqCtx, req: TimersReq) -> Result<TimersOut, RsmError> {
        if self.namespaces_on() {
            return self.ns_timers_apply(ctx, req).await;
        }
        self.serve(&ctx.tenant).timers_apply(ctx, req).await
    }
    async fn timer_peek(&self, ctx: ReqCtx, req: TimerPeekReq) -> Result<TimerReadOut, RsmError> {
        if self.namespaces_on() {
            let tenant = ctx.tenant.clone();
            return self
                .routed(
                    &ctx,
                    |r, cat| Ok(r.group_of_queue(cat, &tenant, &req.queue)),
                    |g, ctx| {
                        let req = req.clone();
                        async move { g.timer_peek(ctx, req).await }
                    },
                )
                .await;
        }
        self.serve(&ctx.tenant).timer_peek(ctx, req).await
    }
    async fn timers_list(&self, ctx: ReqCtx, req: TimersListReq) -> Result<TimerReadOut, RsmError> {
        if self.namespaces_on() {
            let tenant = ctx.tenant.clone();
            return self
                .routed(
                    &ctx,
                    |r, cat| Ok(r.group_of_queue(cat, &tenant, &req.queue)),
                    |g, ctx| {
                        let req = req.clone();
                        async move { g.timers_list(ctx, req).await }
                    },
                )
                .await;
        }
        self.serve(&ctx.tenant).timers_list(ctx, req).await
    }
    async fn timers_count(
        &self,
        ctx: ReqCtx,
        req: TimersCountReq,
    ) -> Result<TimerReadOut, RsmError> {
        if self.namespaces_on() {
            let tenant = ctx.tenant.clone();
            return self
                .routed(
                    &ctx,
                    |r, cat| Ok(r.group_of_queue(cat, &tenant, &req.queue)),
                    |g, ctx| {
                        let req = req.clone();
                        async move { g.timers_count(ctx, req).await }
                    },
                )
                .await;
        }
        self.serve(&ctx.tenant).timers_count(ctx, req).await
    }
    async fn timers_list_all(
        &self,
        ctx: ReqCtx,
        req: TimersAllReq,
    ) -> Result<TimerReadOut, RsmError> {
        if self.namespaces_on() {
            return self.ns_timers_list_all(ctx, req).await;
        }
        self.serve(&ctx.tenant).timers_list_all(ctx, req).await
    }
    async fn api(&self, ctx: ReqCtx, req: ApiReq) -> Result<ApiOut, RsmError> {
        // The cluster link is the node's, not a tenant's: every group has its
        // own part in it.
        match (req.method.as_str(), req.path.as_str()) {
            ("GET", crate::rsm::link::STATUS_ROUTE) => return self.link_route(ctx, req).await,
            ("POST", crate::rsm::link::PROMOTE_ROUTE) => return self.link_promote(ctx, req).await,
            _ => {}
        }
        // A cluster of sub-clusters' own routes (part 7).
        if let Some(out) = self.cluster_api(&ctx, &req).await {
            return out;
        }
        // Its health score is every sub-cluster's (`cluster_health`); a
        // group's own part of it (`inputs=1`) goes on as any call.
        if self.cluster.is_some()
            && req.method == "GET"
            && req.path == "/api/v1/status/health"
            && !crate::health_score::asks_part(req.query.as_deref())
        {
            return self.cluster_health(ctx, req.query.as_deref()).await;
        }
        // So are its nodes' samples (the Cluster page's charts).
        if self.cluster.is_some()
            && req.method == "GET"
            && req.path == "/api/v1/analytics/system-metrics"
        {
            return self.cluster_system_metrics(ctx, req).await;
        }
        // The routing call (`GET /api/v1/namespaces`) is the router's own,
        // with or without namespace groups: a client learns from it where a
        // tenant's groups and their leaders are.
        let method = req.method.clone();
        let path = req.path.clone();
        let req_body = req.body.clone();
        let out = if self.namespaces_on() || nsroute::is_routing_call(&req) {
            self.ns_api(ctx, req).await?
        } else {
            let g = self.default_group(&ctx.tenant);
            self.note(g);
            self.api_in(g, ctx, req).await?
        };
        // Mirror cluster-wide ephemeral controls (kill switch and tenant
        // grants) into the catalog group so every sub-cluster converges on its
        // next report.
        if self.cluster.is_some() && (200..300).contains(&out.status) {
            match (method.as_str(), path.as_str()) {
                ("POST", "/api/v1/system/ephemeral") => {
                    if let Some(enabled) = serde_json::from_slice::<serde_json::Value>(&req_body)
                        .ok()
                        .and_then(|v| v.get("enabled").and_then(serde_json::Value::as_bool))
                    {
                        self.mirror_catalog_flag(crate::switches::Switches::KEY_EPHEMERAL, enabled)
                            .await;
                    }
                }
                ("POST", "/api/v1/resources/quota")
                | ("POST", "/api/v1/system/quota")
                | ("POST", "/api/v1/system/quotas") => {
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&req_body) {
                        if v.get("kind").and_then(serde_json::Value::as_str) == Some("ephemeral") {
                            if let Some(target) =
                                serde_json::from_str::<serde_json::Value>(&out.body)
                                    .ok()
                                    .and_then(|a| {
                                        a.get("tenant")
                                            .and_then(serde_json::Value::as_str)
                                            .map(str::to_string)
                                    })
                            {
                                let i64_f = |c: &str, s: &str| {
                                    v.get(c)
                                        .or_else(|| v.get(s))
                                        .and_then(serde_json::Value::as_i64)
                                };
                                let grant = crate::rsm::effect::QuotaGrant {
                                    enabled: v
                                        .get("enabled")
                                        .and_then(serde_json::Value::as_bool)
                                        .unwrap_or(true),
                                    max_rows: i64_f("maxRows", "max_rows"),
                                    max_bytes: i64_f("maxBytes", "max_bytes"),
                                    max_timers: i64_f("maxTimers", "max_timers"),
                                    max_timer_horizon_s: i64_f(
                                        "maxTimerHorizonS",
                                        "max_timer_horizon_s",
                                    ),
                                    max_reads_per_sec: i64_f("maxReadsPerSec", "max_reads_per_sec")
                                        .and_then(|n| i32::try_from(n).ok()),
                                    max_writes_per_sec: i64_f(
                                        "maxWritesPerSec",
                                        "max_writes_per_sec",
                                    )
                                    .and_then(|n| i32::try_from(n).ok()),
                                    max_queues: i64_f("maxQueues", "max_queues")
                                        .and_then(|n| i32::try_from(n).ok()),
                                    max_msgs_per_sec: i64_f("maxMsgsPerSec", "max_msgs_per_sec")
                                        .and_then(|n| i32::try_from(n).ok()),
                                    max_queries: i64_f("maxQueries", "max_queries"),
                                    updated_at_us: crate::util::now_epoch_ms()
                                        .saturating_mul(1_000),
                                };
                                self.mirror_catalog_ephemeral_grant(&target, grant).await;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(out)
    }

    /// Every group's membership: each group is a Raft cluster of its own.
    async fn raft_membership(&self, ctx: ReqCtx) -> Result<ApiOut, RsmError> {
        let mut groups = Vec::with_capacity(self.group_count());
        for (g, r) in self.table_owned().groups.iter().enumerate() {
            let out = r.raft_membership(ctx.clone()).await?;
            groups.push(serde_json::json!({
                "group": g,
                "status": out.status,
                "body": serde_json::from_str::<serde_json::Value>(&out.body)
                    .unwrap_or(serde_json::Value::String(out.body)),
            }));
        }
        Ok(ApiOut::json(
            200,
            serde_json::json!({"engine": "raft", "groups": groups}).to_string(),
        ))
    }

    /// A membership change is a change of every group: each is a Raft
    /// cluster of its own over the same nodes. Made group by group, in order,
    /// each on its own leader; group `g` reaches a node on its Raft port plus
    /// `g` (`cluster::group_raft_addr`). The answer lists every group's; the
    /// changes are idempotent, so a caller repeats the whole call after a
    /// group that failed.
    /// One group's change: to its own leader, through a member when this
    /// node does not run it.
    async fn raft_change_group_membership(
        &self,
        ctx: ReqCtx,
        group: usize,
        change: crate::rsm::replicator::MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        use crate::rsm::replicator::MembershipChange;
        let change = match change {
            MembershipChange::AddLearner { node, raft, http } => MembershipChange::AddLearner {
                node,
                raft: crate::rsm::replicator::raft::cluster::group_raft_addr(&raft, group)
                    .map_err(|e| RsmError::Rejected {
                        code: "bad_request".into(),
                        message: e,
                    })?,
                http,
            },
            other => other,
        };
        if group == crate::namespaces::CATALOG_GROUP {
            // The catalog's own Raft group: changed on its leader, which is
            // this node's own member when the operator sends the change
            // through the pod whose catalog leads; else each member in turn,
            // a follower answering with a retry.
            let (own, members) = self.catalog_handles()?;
            if let Some(own) = own {
                return own.raft_change_membership(ctx, change).await;
            }
            let mut last = RsmError::NoLeader;
            for m in members {
                match m.raft_change_membership(ctx.clone(), change.clone()).await {
                    Ok(out) => return Ok(out),
                    Err(e) => last = e,
                }
            }
            return Err(last);
        }
        let Some(r) = self.group_opt(group) else {
            return Err(RsmError::Rejected {
                code: "bad_request".into(),
                message: format!("this cluster runs {} raft groups", self.group_count()),
            });
        };
        r.raft_change_membership(ctx, change).await
    }

    /// One group's membership alone, in the shape of a node of one group: a
    /// data group's from its own handle (a member answers for a group this
    /// node does not run, and no other group is asked: one sub-cluster that
    /// is down hides nothing of the others), the catalog's from this node's
    /// own member, else from the first member that answers.
    async fn raft_group_membership(&self, ctx: ReqCtx, group: usize) -> Result<ApiOut, RsmError> {
        if group == crate::namespaces::CATALOG_GROUP {
            let (own, members) = self.catalog_handles()?;
            if let Some(own) = own {
                return Ok(tag_group(own.raft_membership(ctx).await?, group));
            }
            let mut last = RsmError::NoLeader;
            for m in members {
                match m.raft_membership(ctx.clone()).await {
                    Ok(out) => return Ok(tag_group(out, group)),
                    Err(e) => last = e,
                }
            }
            return Err(last);
        }
        let Some(r) = self.group_opt(group) else {
            return Ok(crate::rsm::facade::no_such_group(group));
        };
        Ok(tag_group(r.raft_membership(ctx).await?, group))
    }

    /// One write committed through group `group`, which this node must run
    /// (`None`: the first it runs). A group of another node is refused, not
    /// forwarded: the probe says that the group of the pod it is sent to
    /// commits, through that pod.
    async fn raft_probe(&self, ctx: ReqCtx, group: Option<usize>) -> Result<ApiOut, RsmError> {
        let t = self.table_owned();
        let g = match group {
            Some(g) => g,
            None => t.local.iter().position(|l| *l).unwrap_or(0),
        };
        if !t.local.get(g).copied().unwrap_or(false) {
            return Ok(ApiOut::json(
                409,
                serde_json::json!({
                    "applied": false,
                    "code": "not_local",
                    "error": format!("this node does not run raft group {g}: send the probe to a node of it"),
                })
                .to_string(),
            ));
        }
        t.groups[g].raft_probe(ctx, None).await
    }

    async fn raft_change_membership(
        &self,
        ctx: ReqCtx,
        change: crate::rsm::replicator::MembershipChange,
    ) -> Result<ApiOut, RsmError> {
        use crate::rsm::replicator::MembershipChange;
        // Groups on their own nodes: a change of "every group" would put a
        // node in groups it was not placed in. One group at a time.
        if self.table().local.iter().any(|l| !*l) {
            return Err(RsmError::Rejected {
                code: "group_required".into(),
                message: "this cluster runs raft groups on their own nodes \
                          (QUEEN_GROUP_MEMBERS): name the group of the change, ?group=g"
                    .into(),
            });
        }
        let mut groups = Vec::with_capacity(self.group_count());
        let mut status = 200u16;
        for (g, r) in self.table_owned().groups.iter().enumerate() {
            let this = match &change {
                MembershipChange::AddLearner { node, raft, http } => {
                    let raft = crate::rsm::replicator::raft::cluster::group_raft_addr(raft, g)
                        .map_err(|e| RsmError::Rejected {
                            code: "bad_request".into(),
                            message: e,
                        })?;
                    MembershipChange::AddLearner {
                        node: *node,
                        raft,
                        http: http.clone(),
                    }
                }
                other => other.clone(),
            };
            let out = match r.raft_change_membership(ctx.clone(), this).await {
                Ok(out) => out,
                Err(e) => ApiOut::json(
                    503,
                    serde_json::json!({"ok": false, "code": e.code(), "error": e.to_string()})
                        .to_string(),
                ),
            };
            if !(200..300).contains(&out.status) && status == 200 {
                status = out.status;
            }
            groups.push(serde_json::json!({
                "group": g,
                "status": out.status,
                "body": serde_json::from_str::<serde_json::Value>(&out.body)
                    .unwrap_or(serde_json::Value::String(out.body)),
            }));
            if status != 200 {
                // Later groups are not changed: the call is repeated whole.
                break;
            }
        }
        Ok(ApiOut::json(
            status,
            serde_json::json!({"engine": "raft", "ok": status == 200, "groups": groups})
                .to_string(),
        ))
    }

    /// Ready only when every group is: a tenant on a group without a leader
    /// cannot be served.
    fn leads(&self, tenant: &str) -> bool {
        self.pick(tenant).leads(tenant)
    }

    fn feed_followers(&self, tenant: &str) -> Vec<String> {
        self.pick(tenant).feed_followers(tenant)
    }

    fn leader_node(&self, tenant: &str) -> Option<u64> {
        self.pick(tenant).leader_node(tenant)
    }

    async fn owns_namespace(&self, tenant: &str, namespace: &str) -> bool {
        if self.namespaces_on() {
            let ctx = ReqCtx::new(tenant, Deadline::after(std::time::Duration::from_secs(5)));
            let g = self.namespace_group(&ctx, namespace).await;
            return self.is_local(g);
        }
        self.is_local(self.default_group(tenant))
    }

    async fn owns_queue(&self, tenant: &str, queue: &str) -> bool {
        if self.namespaces_on() {
            let ctx = ReqCtx::new(tenant, Deadline::after(std::time::Duration::from_secs(5)));
            let g = self.queue_group(&ctx, queue).await;
            return self.is_local(g);
        }
        self.is_local(self.default_group(tenant))
    }

    async fn queue_namespace(&self, tenant: &str, queue: &str) -> String {
        if self.namespaces_on() {
            let ctx = ReqCtx::new(tenant, Deadline::after(std::time::Duration::from_secs(5)));
            let cat = self.catalog(&ctx).await;
            let assigned = cat.home(queue);
            if !assigned.is_empty() {
                return assigned.to_string();
            }
            let g = self.group_of_queue(&cat, tenant, queue);
            if self.is_local(g) {
                return self.group(g).queue_namespace(tenant, queue).await;
            }
            return String::new();
        }
        self.pick(tenant).queue_namespace(tenant, queue).await
    }

    fn sub_cluster_id(&self) -> Option<usize> {
        if let Some(c) = &self.cluster {
            return Some(c.me.sub_cluster);
        }
        let t = self.table();
        if t.groups.len() > 1 {
            let mut local_ids = t
                .local
                .iter()
                .enumerate()
                .filter_map(|(g, &is_local)| is_local.then_some(g));
            if let (Some(g), None) = (local_ids.next(), local_ids.next()) {
                return Some(g);
            }
        }
        None
    }

    fn is_standby(&self) -> bool {
        self.first_local().is_standby()
    }

    fn health(&self) -> RaftHealth {
        // The groups this node runs, by number: a remote group's health is
        // its members' to say.
        let t = self.table();
        let mut all: Vec<(usize, RaftHealth)> = t
            .groups
            .iter()
            .enumerate()
            .filter(|(g, _)| t.local.get(*g).copied().unwrap_or(false))
            .map(|(g, r)| (g, r.health()))
            .collect();
        let applies: Vec<serde_json::Value> = all
            .iter()
            .filter_map(|(g, h)| {
                h.apply
                    .clone()
                    .map(|a| serde_json::json!({"group": g, "apply": a}))
            })
            .collect();
        // The link, when any group has a part in one: every group's, in the
        // shape the link's own route answers with. A group with none is an
        // ordinary cluster that follows nobody and that nobody reads.
        let link = all.iter().any(|(_, h)| h.link.is_some()).then(|| {
            link_of(
                all.iter()
                    .map(|(g, h)| {
                        let mut part = match &h.link {
                            Some(serde_json::Value::Object(fields)) => {
                                serde_json::Value::Object(fields.clone())
                            }
                            _ => serde_json::json!({"role": "primary"}),
                        };
                        part["group"] = serde_json::json!(g);
                        part
                    })
                    .collect(),
            )
        });
        let (_, mut h) = all.remove(0);
        h.link = link;
        for (_, o) in all {
            h.leader_known &= o.leader_known;
            h.storage_ready &= o.storage_ready;
            h.lag_ms = h.lag_ms.max(o.lag_ms);
            h.quorum_ack_ms = match (h.quorum_ack_ms, o.quorum_ack_ms) {
                (Some(a), Some(b)) => Some(a.max(b)),
                _ => None,
            };
            // Each group has its own cluster version: the lowest is what every
            // group writes.
            h.cluster_version = match (h.cluster_version, o.cluster_version) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            if o.role == "leader" && h.role != "leader" {
                h.role = format!("{}+leader", h.role);
            }
        }
        h.apply = (!applies.is_empty()).then_some(serde_json::Value::Array(applies));
        h
    }

    fn dlq_depth_by_queue(&self) -> Vec<(String, String, i64)> {
        // A tenant lives in exactly one group, so the groups' lists never
        // name the same queue twice.
        self.table()
            .groups
            .iter()
            .flat_map(|g| g.dlq_depth_by_queue())
            .collect()
    }

    fn prometheus(&self) -> String {
        let first = self.table().local.iter().position(|l| *l).unwrap_or(0);
        let mut out = String::new();
        for (g, r) in self.table_owned().groups.iter().enumerate() {
            if self.is_local(g) {
                out.push_str(&label_group(&r.prometheus(), g, g == first));
            }
        }
        if self.namespaces_on() {
            out.push_str(&self.steps.exposition());
        }
        out.push_str(&self.cluster_exposition());
        out
    }

    fn notifier(&self) -> Option<&Arc<Notifier>> {
        self.notifier.as_ref()
    }

    fn cluster_id(&self) -> Option<String> {
        self.first_local().cluster_id()
    }

    async fn hand_off_leadership(&self, wait: std::time::Duration) {
        futures_util::future::join_all(
            self.table()
                .groups
                .iter()
                .map(|g| g.hand_off_leadership(wait)),
        )
        .await;
    }

    fn members(&self) -> Option<crate::rsm::replicator::ClusterMembers> {
        self.first_local().members()
    }

    fn ephemeral_control(&self) -> Option<EphControl> {
        let mut ctl = self.first_local().ephemeral_control()?;
        if let Some(view) = &self.cluster {
            let copy = view.copy();
            if let Some(&enabled) = copy.flags.get(crate::switches::Switches::KEY_EPHEMERAL) {
                ctl.enabled = enabled;
            }
            if !copy.ephemeral_grants.is_empty() {
                let mut by_tenant: std::collections::BTreeMap<
                    String,
                    crate::rsm::effect::QuotaGrant,
                > = ctl.grants.into_iter().collect();
                for (t, g) in copy.ephemeral_grants {
                    by_tenant.insert(t, g);
                }
                ctl.grants = by_tenant.into_iter().collect();
            }
        }
        Some(ctl)
    }

    async fn ephemeral_sub_cluster_addrs(
        &self,
        tenant: &str,
        queue: &str,
        namespace: Option<&str>,
    ) -> Option<Vec<String>> {
        self.ephemeral_sub_cluster_addrs_impl(tenant, queue, namespace)
            .await
    }

    fn ephemeral_home(&self, tenant: &str, queue: &str, namespace: Option<&str>) -> EphHome {
        self.ephemeral_home_impl(tenant, queue, namespace)
    }

    fn learn_placement(&self, tenant: &str, at: &crate::namespaces::WrongGroup) {
        self.learn_placement_impl(tenant, at);
    }

    fn kafka_topology(&self, tenant: &str) -> Option<super::KafkaTopology> {
        let view = self.cluster.as_ref()?;
        let copy = view.copy();
        let mut leaders = view.leaders();
        let me = view.me.sub_cluster;
        let local_node_id = view.me.id;
        let leads_local = self.group(me).leads(tenant);
        if leads_local {
            leaders.insert(me, local_node_id);
        } else if let Some(l) = self.group(me).leader_node(tenant) {
            leaders.insert(me, l);
        } else {
            leaders.remove(&me);
        }
        let mut sc_ids = copy.active_subs();
        if !sc_ids.contains(&me) {
            sc_ids.push(me);
        }
        sc_ids.sort_unstable();
        sc_ids.dedup();
        let mut sub_clusters = Vec::with_capacity(sc_ids.len());
        for sc in sc_ids {
            let mut by_id: std::collections::BTreeMap<u64, (String, i32)> =
                std::collections::BTreeMap::new();
            for n in copy.nodes.values() {
                if n.sub_cluster != sc {
                    continue;
                }
                if let Some((h, p)) = n.kafka.as_deref().and_then(split_kafka_host_port) {
                    by_id.insert(n.id, (h, p));
                }
            }
            if sc == me {
                if let Some((h, p)) = view.me.kafka.as_deref().and_then(split_kafka_host_port) {
                    by_id.entry(local_node_id).or_insert((h, p));
                }
            }
            let leader_node = leaders
                .get(&sc)
                .copied()
                .filter(|id| by_id.is_empty() || by_id.contains_key(id));
            sub_clusters.push(super::KafkaSubCluster {
                id: sc,
                leader_node,
                nodes: by_id.into_iter().map(|(id, (h, p))| (id, h, p)).collect(),
            });
        }
        Some(super::KafkaTopology {
            local_sub_cluster: me,
            local_node_id,
            leads_local,
            sub_clusters,
        })
    }

    async fn refresh_kafka_leaders(&self, tenant: &str) {
        self.refresh_kafka_leaders_impl(tenant).await;
    }

    fn kafka_coordinator_http_addrs(&self) -> Vec<String> {
        let Some(view) = self.cluster.as_ref() else {
            return Vec::new();
        };
        let copy = view.copy();
        let leader0 = view.sub_cluster_leader(0);
        let fmt_http = |http: &str| {
            if http.starts_with("http://") || http.starts_with("https://") {
                http.to_string()
            } else {
                format!("http://{http}")
            }
        };
        let mut out = Vec::new();
        if let Some(lid) = leader0 {
            if let Some(n) = copy.nodes.get(&crate::rsm::catalog::gid(0, lid)) {
                if !n.http.is_empty() {
                    out.push(fmt_http(&n.http));
                }
            }
        }
        for addr in copy.http_addrs_of(0) {
            if !out.contains(&addr) {
                out.push(addr);
            }
        }
        out
    }

    async fn ensure_kafka_bucket(
        &self,
        tenant: &str,
        bucket: u32,
    ) -> Result<Option<(String, usize)>, RsmError> {
        self.ensure_kafka_bucket_impl(tenant, bucket).await
    }
}

fn split_kafka_host_port(s: &str) -> Option<(String, i32)> {
    let (host, port) = s.trim().rsplit_once(':')?;
    let port: i32 = port.parse().ok().filter(|p| (1..=65535).contains(p))?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if host.is_empty() {
        return None;
    }
    Some((host.to_string(), port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_is_stable_and_overridable() {
        let none = HashMap::new();
        assert_eq!(group_of("anything", 1, &none), 0);
        let a = group_of("acme", 3, &none);
        assert_eq!(a, group_of("acme", 3, &none), "stable");
        assert!(a < 3);
        let mut o = HashMap::new();
        o.insert("acme".to_string(), (a + 1) % 3);
        assert_eq!(group_of("acme", 3, &o), (a + 1) % 3);
        // Spread: 300 tenants over 3 groups, none empty.
        let mut n = [0usize; 3];
        for i in 0..300 {
            n[group_of(&format!("t{i}"), 3, &none)] += 1;
        }
        assert!(n.iter().all(|c| *c > 50), "{n:?}");
    }

    #[test]
    fn group_members_parse_and_refuse_what_is_not_a_cluster() {
        let peers = [1, 2, 3, 4];
        // Unlisted groups run on every node.
        assert_eq!(
            parse_group_members("", 2, &peers).unwrap(),
            vec![vec![1, 2, 3, 4], vec![1, 2, 3, 4]]
        );
        assert_eq!(
            parse_group_members("1=4,2,3", 2, &peers).unwrap(),
            vec![vec![1, 2, 3, 4], vec![2, 3, 4]]
        );
        for bad in ["2=1", "1=5", "1=", "1=2,2", "x=1", "1=2;1=3", "1"] {
            assert!(parse_group_members(bad, 2, &peers).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_group_on_some_nodes_has_their_addresses_and_prefers_one_of_them() {
        use crate::rsm::replicator::raft::ClusterConfig;
        let peers = "1=h1:7000/h1:6632,2=h2:7000/h2:6632,3=h3:7000/h3:6632,4=h4:7000/h4:6632";
        let c = ClusterConfig::parse(2, peers, None, None).unwrap();
        let g = c.for_group_members(1, &[2, 3, 4]).unwrap();
        assert_eq!(g.members.keys().copied().collect::<Vec<_>>(), vec![2, 3, 4]);
        assert_eq!(g.members[&3].raft, "h3:7001");
        assert_eq!(g.members[&3].http, "h3:6632");
        assert_eq!(g.listen, "0.0.0.0:7001");
        assert_eq!(g.preferred_leader, Some(3));
        // A node is not given a group it is no member of.
        assert!(c.for_group_members(1, &[1, 3, 4]).is_err());
    }

    #[test]
    fn overrides_parse_and_refuse_out_of_range() {
        std::env::remove_var("QUEEN_TENANT_GROUPS");
        assert!(overrides_from_env(3).unwrap().is_empty());
    }

    #[test]
    fn a_groups_placement_names_only_the_pins_that_move_a_tenant() {
        let none = HashMap::new();
        assert_eq!(placement(0, 1, &none), Placement::single());
        let p = placement(2, 3, &none);
        assert_eq!((p.group, p.groups, p.pins.as_str()), (2, 3, ""));

        // A tenant pinned where its name puts it anyway is not a pin.
        let home = group_of("acme", 3, &none);
        let mut kept = HashMap::new();
        kept.insert("acme".to_string(), home);
        assert_eq!(placement(0, 3, &kept), placement(0, 3, &none));

        // One pinned elsewhere is, the same from every group of the cluster
        // and whatever else is written beside it.
        let mut moved = HashMap::new();
        moved.insert("acme".to_string(), (home + 1) % 3);
        let pins = placement(0, 3, &moved).pins;
        assert_eq!(pins.len(), 16, "{pins}");
        assert_eq!(placement(1, 3, &moved).pins, pins);
        let mut beside = moved.clone();
        beside.insert("umbrella".to_string(), group_of("umbrella", 3, &none));
        assert_eq!(placement(0, 3, &beside).pins, pins);

        // Another group for it, or another tenant, is another placement.
        let mut other = HashMap::new();
        other.insert("acme".to_string(), (home + 2) % 3);
        assert_ne!(placement(0, 3, &other).pins, pins);
        let mut two = moved.clone();
        two.insert(
            "umbrella".to_string(),
            (group_of("umbrella", 3, &none) + 1) % 3,
        );
        assert_ne!(placement(0, 3, &two).pins, pins);
    }

    #[test]
    fn the_groups_parts_of_a_link_answer_read_as_one() {
        use serde_json::json;
        let ok = |body: serde_json::Value| Ok(ApiOut::json(200, body.to_string()));

        // Every group a standby: the node is one, and each part keeps what
        // its group said, numbered.
        let (s0, p0) = link_part(0, ok(json!({"role": "standby", "leader": true})));
        let (s1, p1) = link_part(1, ok(json!({"role": "standby", "leader": false})));
        assert_eq!((s0, s1), (200, 200));
        assert_eq!(p1, json!({"group": 1, "role": "standby", "leader": false}));
        let all = link_of(vec![p0.clone(), p1]);
        assert_eq!(all["role"], "standby");
        assert_eq!(all["groups"].as_array().map(Vec::len), Some(2));
        assert_eq!(all["groups"][0], p0);

        // One promoted and one not: neither a standby nor promoted.
        let (_, promoted) = link_part(0, ok(json!({"role": "promoted"})));
        let (_, standby) = link_part(1, ok(json!({"role": "standby"})));
        assert_eq!(link_of(vec![promoted.clone(), standby])["role"], "mixed");

        // A group that could not answer says so in its part, and the whole
        // is not what the others are.
        let (status, part) = link_part(1, Err(RsmError::Retry { leader_hint: None }));
        assert_eq!(status, 503);
        assert_eq!((&part["group"], &part["status"]), (&json!(1), &json!(503)));
        assert_eq!(part["code"], "retry");
        assert_eq!(link_of(vec![promoted, part])["role"], "mixed");
        let refused = ApiOut::json(409, json!({"code": "not_standby"}).to_string());
        let (status, part) = link_part(0, Ok(refused));
        assert_eq!((status, &part["status"]), (409, &json!(409)));
        assert_eq!(part["code"], "not_standby");
    }

    #[test]
    fn prometheus_lines_get_a_group_label() {
        let t = "# HELP x a\n# TYPE x counter\nx 1\ny{a=\"b\"} 2\n";
        assert_eq!(
            label_group(t, 2, true),
            "# HELP x a\n# TYPE x counter\nx{group=\"2\"} 1\ny{group=\"2\",a=\"b\"} 2\n"
        );
        assert_eq!(
            label_group(t, 1, false),
            "x{group=\"1\"} 1\ny{group=\"1\",a=\"b\"} 2\n"
        );
    }
}
