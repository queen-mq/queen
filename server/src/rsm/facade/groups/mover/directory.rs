//! The directory of a tenant's home that was restored from a backup, made
//! right before the home serves again (a part of
//! [`super::check_after_restore`]).
//!
//! A call names a queue, and the directory says which namespace that queue is
//! in and where the namespace lives: `ns/<namespace>`, `q/<queue>`,
//! `eph/<queue>` and `alias/<kind>/<name>`, in the home's `queen-catalog`.
//! After a restore it says what was so when the backup was made. The groups
//! where the other namespaces live know what is so now, and the home takes it
//! from them.
//!
//! Until 2026-12-23 it took from them only where the namespaces live. A queue
//! made since the backup in a namespace of another group was not in the
//! directory, and a call for a queue that is not in it is the home's: a push
//! made a second queue of that name in the default namespace, a read answered
//! that there is none. A queue deleted since was in it still, and calls for it
//! went where it no longer was. An alias made since was not in it: the home
//! wrote the KV rows and gave out the locks of that name itself, beside those
//! in the alias's namespace.
//!
//! Nothing gets a new name meanwhile. A queue is given its row in the home
//! before it is made, and a home that is held gives none
//! (`Planner::plan_catalog`). A queue can be deleted between the answer that
//! lists it and the write of its row, and a namespace can move between two
//! answers. So the groups are asked again until there is nothing to add.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::try_join_all;

use super::{
    call, living, owner_in, retryable, says, write, MoveFailed, RestoreChecked, Said, ASK_WAIT,
};
use crate::namespaces::QueueRow;
use crate::rsm::facade::{Deadline, ReqCtx, Rsm};
use crate::rsm::moving::{
    self as mv, Here, MoveOp, MoveOut, MoveReq, MoveSpec, OwnerRow, OwnerState,
};
use crate::rsm::planner::moving::MOVE_NOT_HERE;

/// Rows a group walks for one answer, at most.
const PAGE: usize = 2_000;

/// Namespaces that one question names, at most.
const NAMESPACES: usize = 1_000;

/// Rows of the directory written or removed by one command, and so by one log
/// entry, at most: about 100 bytes each, under 600 with the longest names.
const ROWS: usize = 1_000;

/// Tenants looked at at the same time.
const TENANTS_AT_ONCE: usize = 16;

/// Times the other groups are asked where their namespaces are before the
/// check is given up until the node's next report.
const LOOKS: usize = 10;

/// Where a namespace lives, as its group says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Lives {
    group: usize,
    version: u64,
    /// That group holds it after a restore of its own
    /// ([`MoveOp::RestoredHold`]): what it has is older than what it served,
    /// and a person decides what to do. That it does not have a queue proves
    /// nothing then.
    in_doubt: bool,
}

/// The namespaces of one tenant that live in other groups than its home.
type Namespaces = BTreeMap<String, Lives>;

/// Make the directories of the tenants whose home is group `me` (`home`) say
/// what the `others` have. `here` reaches the group's leader. When a group
/// does not answer: an error, and the home stays held. Nothing is written for a
/// tenant whose home serves already: another member of the group, which leads,
/// has made its own check.
pub(super) async fn correct(
    here: &dyn Rsm,
    me: usize,
    others: &[(usize, Arc<dyn Rsm>)],
    home: &(dyn Fn(&str) -> bool + Send + Sync),
    out: &mut RestoreChecked,
) -> Result<(), MoveFailed> {
    // Of each tenant: its namespaces as they were when its directory was found
    // right.
    let mut right: BTreeMap<String, Namespaces> = BTreeMap::new();
    for look in 0..LOOKS {
        let now = living_elsewhere(here, me, others, home).await?;
        let todo: Vec<(&String, &Namespaces)> = now
            .iter()
            .filter(|(tenant, namespaces)| right.get(*tenant) != Some(*namespaces))
            .collect();
        // Two looks at least: a namespace that one group gives to another
        // while both are asked can be in neither's answer.
        if todo.is_empty() && look > 0 {
            return Ok(());
        }
        for some in todo.chunks(TENANTS_AT_ONCE) {
            let each = some
                .iter()
                .map(|(tenant, namespaces)| correct_one(here, others, tenant, namespaces));
            let each = try_join_all(each).await?;
            for ((tenant, namespaces), found) in some.iter().zip(each) {
                if found.added == 0 && !found.left {
                    right.insert((*tenant).clone(), (*namespaces).clone());
                } else {
                    right.remove(*tenant);
                }
                out.elsewhere.extend(found.elsewhere);
                out.written += found.added;
                out.removed += found.removed;
            }
        }
    }
    Err(MoveFailed::of(
        "unavailable",
        "the namespaces of the other sub-clusters kept changing while their queues were listed: \
         they are asked again at the next report",
    ))
}

/// The namespaces of the tenants whose home is here that live elsewhere, as
/// the `others` say. When two groups claim one, the later version is right: a
/// group that was restored as well does not know that the namespace left it.
async fn living_elsewhere(
    here: &dyn Rsm,
    me: usize,
    others: &[(usize, Arc<dyn Rsm>)],
    home: &(dyn Fn(&str) -> bool + Send + Sync),
) -> Result<BTreeMap<String, Namespaces>, MoveFailed> {
    let said = others.iter().map(|(g, other)| living(*g, &**other));
    let said = try_join_all(said).await?;
    let mut out: BTreeMap<String, Namespaces> = BTreeMap::new();
    for ((g, _), rows) in others.iter().zip(said) {
        for l in rows {
            if l.namespace.is_empty() || !home(&l.tenant) {
                continue;
            }
            let version = match l.row.here(*g) {
                Here::Arriving { from } => {
                    match given_away(here, me, others, from, *g, &l).await? {
                        Some(version) => version,
                        None => continue,
                    }
                }
                _ => l.row.version,
            };
            let lives = Lives {
                group: *g,
                version,
                in_doubt: l.row.state == Some(OwnerState::Frozen) && l.row.deadline_us.is_none(),
            };
            let of_tenant = out.entry(l.tenant).or_default();
            if of_tenant
                .get(&l.namespace)
                .is_none_or(|known| known.version < version)
            {
                of_tenant.insert(l.namespace, lives);
            }
        }
    }
    Ok(out)
}

/// Namespace `l` arrives in group `to` from group `from`: the version it has
/// there once `from` has given it away, or `None` while it is `from`'s still.
/// The copy in `to` is whole by then.
async fn given_away(
    here: &dyn Rsm,
    me: usize,
    others: &[(usize, Arc<dyn Rsm>)],
    from: usize,
    to: usize,
    l: &mv::ListedOwner,
) -> Result<Option<u64>, MoveFailed> {
    // `from` is lost, and `to` takes back the copy that it kept
    // ([`MoveOp::TakeBack`]): `from` has no say in it any more.
    if l.row.comes_back() {
        return Ok(Some(l.row.version));
    }
    let spec = MoveSpec {
        id: l.row.move_id.clone().unwrap_or_default(),
        tenant: l.tenant.clone(),
        namespace: l.namespace.clone(),
        from,
        to,
        version: l.row.version,
    };
    let row = if from == me {
        owner_in(here, &spec).await?
    } else {
        let Some((_, source)) = others.iter().find(|(g, _)| *g == from) else {
            return Ok(None);
        };
        let req = MoveReq::Owner {
            tenant: l.tenant.clone(),
            namespace: l.namespace.clone(),
        };
        let what = "whether it gave away a namespace that moves";
        match ask(from, &**source, &l.tenant, req, what).await? {
            MoveOut::Owner(row) => row,
            out => return Err(unexpected(from, &out)),
        }
    };
    Ok(match row.map(|o| says(&spec, &o)) {
        Some(Said::Gave { version, .. }) => Some(version.max(l.row.version)),
        _ => None,
    })
}

/// What one look at a tenant's directory found.
#[derive(Default)]
struct Found {
    /// Namespaces that it did not name, or named another group for.
    elsewhere: Vec<String>,
    /// How many rows were written: missing until now, or naming another
    /// namespace.
    added: usize,
    /// How many rows of what is gone were removed.
    removed: usize,
    /// A namespace left its group after that group had listed it: those that
    /// were asked for with it are not judged in this look either.
    left: bool,
}

/// Correct the directory of `tenant`, whose `namespaces` live in other groups:
/// first where they live, then what each of them has. A row that an earlier
/// leader of this group wrote a moment ago can be that of a queue that is being
/// made, and that its group does not have yet. After a little more than a minute
/// it is not ([`mv::MAKING_US`]): until then the check fails and is made again.
async fn correct_one(
    here: &dyn Rsm,
    others: &[(usize, Arc<dyn Rsm>)],
    tenant: &str,
    namespaces: &Namespaces,
) -> Result<Found, MoveFailed> {
    let mut found = Found::default();
    // The directory first. Read after the groups had answered, it could name a
    // queue made since they did, and the row of that queue would go.
    let Some(dir) = directory(here, tenant).await? else {
        return Ok(found);
    };
    let mut asked: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for (ns, lives) in namespaces {
        let row = dir.owners.get(ns);
        // This group has a part in a move of it, or knows a later owner, and
        // none of the others says that it is that one: its rows stay.
        let other = row.is_some_and(|o| {
            matches!(o.state, Some(OwnerState::Arriving | OwnerState::Frozen))
                || o.version > lives.version
                || (o.version == lives.version && o.group != lives.group)
        });
        if other {
            continue;
        }
        if row.is_none_or(|o| o.version < lives.version) {
            let op = MoveOp::Record {
                namespace: ns.clone(),
                group: lives.group,
                version: lives.version,
            };
            write(here, tenant, op).await?;
            if row.is_none_or(|o| o.group != lives.group) {
                found.elsewhere.push(ns.clone());
            }
        }
        asked.entry(lives.group).or_default().push(ns.clone());
    }
    let asked: Vec<(usize, &[String])> = asked
        .iter()
        .flat_map(|(g, all)| all.chunks(NAMESPACES).map(move |some| (*g, some)))
        .collect();
    let answers = asked
        .iter()
        .map(|(g, some)| names_at(others, *g, tenant, some));
    let answers = try_join_all(answers).await?;
    // What the groups have, and the namespaces whose rows go when their group
    // does not have what they name.
    let mut there: BTreeMap<String, String> = BTreeMap::new();
    let mut judged: BTreeSet<&str> = BTreeSet::new();
    let mut twice: Vec<String> = Vec::new();
    for ((_, some), names) in asked.iter().zip(answers) {
        let Some(names) = names else {
            found.left = true;
            continue;
        };
        let sure = some.iter().filter(|ns| !namespaces[*ns].in_doubt);
        judged.extend(sure.map(String::as_str));
        for (key, ns) in names {
            // In two namespaces: it is in the one that the directory names,
            // else in the first.
            let taken = there.get(&key).is_some_and(|first| *first != ns);
            if taken {
                twice.push(key.clone());
            }
            if !taken || dir.names.get(&key).is_some_and(|n| n.namespace == ns) {
                there.insert(key, ns);
            }
        }
    }
    if !twice.is_empty() {
        tracing::warn!(
            target: "rsm",
            tenant,
            names = twice.len(),
            first = ?&twice[..twice.len().min(5)],
            "restore: two namespaces of other sub-clusters have a queue, an ephemeral declaration \
             or an alias of the same name; calls by that name go to the one that the directory \
             named already, or else to one of them"
        );
    }
    // Nobody calls a hidden queue by its name, and it has no row of its own.
    // A give-away writes one all the same: that goes when the queue is gone.
    let hidden = |key: &str| {
        key.strip_prefix("q/")
            .is_some_and(crate::rsm::route::is_hidden)
    };
    let set: Vec<(String, String)> = there
        .iter()
        .filter(|(key, ns)| {
            let named = dir.names.get(*key);
            !hidden(key) && named.is_none_or(|n| n.namespace != **ns)
        })
        .map(|(key, ns)| (key.clone(), ns.clone()))
        .collect();
    let mut gone: Vec<(String, u64)> = Vec::new();
    for (key, n) in &dir.names {
        let is_there = there
            .get(key)
            .is_some_and(|ns| *ns == n.namespace || !hidden(key));
        if is_there || !judged.contains(n.namespace.as_str()) {
            continue;
        }
        if n.fresh {
            return Err(MoveFailed::of(
                "unavailable",
                format!(
                    "{key:?} came into the list of queues less than {} s ago, and the sub-cluster \
                     of namespace {:?} does not have it: it is being made there, or it was \
                     deleted again. The next report looks again",
                    mv::MAKING_US / 1_000_000,
                    n.namespace
                ),
            ));
        }
        gone.push((key.clone(), n.version));
    }
    for rows in set.chunks(ROWS) {
        let op = MoveOp::Directory {
            set: rows.to_vec(),
            gone: Vec::new(),
        };
        write(here, tenant, op).await?;
    }
    for rows in gone.chunks(ROWS) {
        let op = MoveOp::Directory {
            set: Vec::new(),
            gone: rows.to_vec(),
        };
        write(here, tenant, op).await?;
    }
    found.removed = gone.len();
    found.added = set.len();
    Ok(found)
}

/// A tenant's directory, as its home has it.
#[derive(Default)]
struct Directory {
    /// By namespace.
    owners: BTreeMap<String, OwnerRow>,
    /// The other rows, by key.
    names: BTreeMap<String, Named>,
}

/// What a row of a queue, an ephemeral declaration or an alias says.
struct Named {
    namespace: String,
    version: u64,
    /// [`mv::DirectoryRow::fresh`].
    fresh: bool,
}

/// The whole directory of `tenant`, page by page; `None` when its home is not
/// here, or serves already.
async fn directory(here: &dyn Rsm, tenant: &str) -> Result<Option<Directory>, MoveFailed> {
    let mut out = Directory::default();
    let mut after = String::new();
    loop {
        let req = MoveReq::Directory {
            tenant: tenant.to_string(),
            after,
            limit: PAGE,
        };
        let (rows, next) = match call(here, tenant, req).await {
            Ok(MoveOut::Directory {
                held: true,
                rows,
                next,
            }) => (rows, next),
            Ok(MoveOut::Directory { .. }) => return Ok(None),
            Ok(out) => {
                return Err(MoveFailed::of(
                    "internal",
                    format!("a read of the directory answered {out:?}"),
                ))
            }
            Err(e) => {
                return Err(MoveFailed {
                    message: format!(
                        "the leader of this sub-cluster does not read its list of namespaces and \
                         queues: {}. When its node runs an older release, upgrade it",
                        e.message
                    ),
                    ..e
                })
            }
        };
        for row in rows {
            let value: Option<serde_json::Value> = serde_json::from_str(&row.value).ok();
            if let Some(ns) = row.key.strip_prefix("ns/") {
                if let Some(owner) = value.as_ref().and_then(OwnerRow::from_json) {
                    out.owners.insert(ns.to_string(), owner);
                }
            } else if mv::is_name(&row.key) {
                let named = value.as_ref().and_then(QueueRow::from_json);
                let named = Named {
                    namespace: named.map(|q| q.namespace).unwrap_or_default(),
                    version: row.version,
                    fresh: row.fresh,
                };
                out.names.insert(row.key, named);
            }
        }
        match next {
            Some(last) => after = last,
            None => return Ok(Some(out)),
        }
    }
}

/// The keys that group `g` has of `namespaces` of `tenant`, page by page, each
/// with its namespace; `None` when one of them does not live there any more.
async fn names_at(
    others: &[(usize, Arc<dyn Rsm>)],
    g: usize,
    tenant: &str,
    namespaces: &[String],
) -> Result<Option<Vec<(String, String)>>, MoveFailed> {
    let Some((_, other)) = others.iter().find(|(id, _)| *id == g) else {
        return Ok(None);
    };
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let req = MoveReq::Names {
            tenant: tenant.to_string(),
            namespaces: namespaces.to_vec(),
            after,
            limit: PAGE,
        };
        let what = "which queues its namespaces have";
        match ask(g, &**other, tenant, req, what).await {
            Ok(MoveOut::Names { names, next }) => {
                out.extend(names);
                match next {
                    Some(last) => after = last,
                    None => return Ok(Some(out)),
                }
            }
            Ok(out) => return Err(unexpected(g, &out)),
            Err(e) if e.refused && e.code == MOVE_NOT_HERE => return Ok(None),
            Err(e) => return Err(e),
        }
    }
}

/// One question to group `g`, sent again for [`ASK_WAIT`] while the group has
/// no leader or is busy. `what` it does not say, when it does not answer.
pub(super) async fn ask(
    g: usize,
    other: &dyn Rsm,
    tenant: &str,
    req: MoveReq,
    what: &str,
) -> Result<MoveOut, MoveFailed> {
    let end = Instant::now() + ASK_WAIT;
    loop {
        let ctx = ReqCtx::new(tenant, Deadline::after(ASK_WAIT));
        match other.moving(ctx, req.clone()).await {
            Ok(out) => return Ok(out),
            Err(e) if retryable(&e) && Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => {
                let e = MoveFailed::from(e);
                return Err(MoveFailed {
                    message: format!(
                        "sub-cluster {g} does not say {what}: {}. When its nodes run an older \
                         release, upgrade them",
                        e.message
                    ),
                    ..e
                });
            }
        }
    }
}

/// Group `g` answered something else than it was asked.
pub(super) fn unexpected(g: usize, out: &MoveOut) -> MoveFailed {
    MoveFailed::of("internal", format!("sub-cluster {g} answered {out:?}"))
}
