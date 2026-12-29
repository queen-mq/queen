//! A namespace is taken back from a sub-cluster that is lost for good
//! (`POST /api/v1/cluster/moves/<id>/take-back`).
//!
//! When a move took, its source keeps a copy for the keep time. An undo moves
//! the namespace back from the target, so it needs the target alive. Until
//! 2026-12-23 nothing brought the namespace back when the target's machines and
//! disks were gone, although the source still had its copy.
//!
//! What was written in the target since the give-away is lost, and a person
//! says that they accept it. The steps, in order. Each can be made again:
//!
//! 1. Nothing starts while a node of the target answers, or reported to the
//!    catalog a moment ago: an undo is right then.
//! 2. The source claims its copy ([`MoveOp::TakeBack`]): it is not deleted any
//!    more, and serves nothing yet.
//! 3. The catalog shuts the target out ([`TakeBackRow`]). From here on the
//!    source's leader goes on alone ([`GroupRouter::take_backs_go_on`]).
//! 4. The target gave the namespace up, or was silent for as long as its nodes
//!    need to learn that they are shut out.
//! 5. Moves that took the namespace on from the target end. When a third
//!    sub-cluster has it already, the source never serves it.
//! 6. For a tenant's home: its directory says where the others live now.
//! 7. The indexes of the copy are built again, a page at a time: the give-away
//!    took them away (timers that come due, KV rows that expire, leases).
//! 8. The source takes the namespace, at a version above every one it had in
//!    the target. Then the tenant's directory, or the catalog for a home, names
//!    the source, and the routers follow.
//!
//! A node of the target that comes back serves nothing of what came to it by
//! such a move before the catalog has answered it
//! ([`Rsm::wait_for_take_backs`]), and that answer tells it to give the
//! namespace up ([`GroupRouter::obey_take_backs`]).
//!
//! A catalog that comes back from a backup older than a take-back does not know
//! it. The source's own row does, and the source's leader writes it to the
//! catalog again ([`GroupRouter::note_kept_copies`]). It finds it by the move,
//! so not when the backup is older than the move too.
//!
//! One case is left, and no command can see it: a node of the target that never
//! stopped, that clients reach, and that reaches neither the catalog nor the
//! source. It serves what it has until it reaches one of them. So the answers
//! say that the machines have to be off.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::{join_all, try_join_all};
use serde_json::{json, Value};

use super::super::mover::{self, MoveFailed};
use super::super::GroupRouter;
use super::{parse_instant_us, put_home, put_move, refusal, wall_us, ClusterView};
use crate::rsm::catalog::{
    self as cat, CatalogCopy, CatalogRow, CatalogWrite, ClusterOut, ClusterReq, MoveRow, StepAt,
    SubState, TakeBackRow,
};
use crate::rsm::facade::{ApiOut, Deadline, ReqCtx, Rsm, RsmError};
use crate::rsm::moving::{
    self as mv, Here, MoveOp, MoveOut, MoveReq, MoveSpec, OwnerRow, OwnerState, RowCursor, WireRow,
};
use crate::rsm::replicator::raft::rpc_client;
use crate::rsm::store::{rows as stored, Keyspace};

/// How long a person's call goes on before it is answered. Clients wait 30 s.
const ANSWER_WITHIN: Duration = Duration::from_secs(25);

/// How long a group has for one answer.
const ASK: Duration = Duration::from_secs(5);

/// How long a node of the lost sub-cluster has to say that it is there: more
/// than the 2 s that a connection may take.
const PROBE: Duration = Duration::from_secs(3);

/// How long a report waits for its sub-cluster to give up what another one took
/// back: the next report is not to come so late that the node looks lost.
const OBEY_WITHIN: Duration = Duration::from_secs(10);

/// How often the log says what a take-back waits for.
const SAID_EVERY: Duration = Duration::from_secs(60);

/// How long after its keep time a copy that is still there is noted in the
/// row of its move: the watcher has looked at it several times by then.
const NOTE_AFTER_US: i64 = 10_000_000;

/// Rows of moves noted in one look, at most.
const NOTES: usize = 50;

/// Rows that one command deletes of a copy that nobody will take, at most.
const DROP_LIMIT: u32 = 2_000;

/// What this node remembers of a take-back while it goes on. Another node that
/// leads later starts again: every step can be made twice.
#[derive(Default)]
pub(super) struct Known {
    /// Since when the nodes of the lost sub-cluster have time to learn that it
    /// is shut out.
    since: Option<Instant>,
    /// When the log last said what it waits for.
    said: Option<Instant>,
    /// Where the indexes of the copy go on.
    at: RowCursor,
    /// Whether they are whole.
    whole: bool,
}

impl ClusterView {
    fn known<T>(&self, id: &str, f: impl FnOnce(&mut Known) -> T) -> T {
        let mut all = self.take_backs.lock().unwrap_or_else(|e| e.into_inner());
        f(all.entry(id.to_string()).or_default())
    }

    fn forget_known(&self, id: &str) {
        let mut all = self.take_backs.lock().unwrap_or_else(|e| e.into_inner());
        all.remove(id);
    }

    /// Whether the log is to say again what take-back `id` waits for.
    fn says_now(&self, id: &str) -> bool {
        self.known(id, |k| {
            let now = k.said.is_none_or(|at| at.elapsed() >= SAID_EVERY);
            if now {
                k.said = Some(Instant::now());
            }
            now
        })
    }
}

/// The catalog as it is now, with the version of each row.
struct Versioned {
    copy: CatalogCopy,
    at: HashMap<String, u64>,
}

impl Versioned {
    fn of(rows: Vec<CatalogRow>) -> Versioned {
        let mut copy = CatalogCopy::default();
        copy.apply(&rows);
        let at = rows.into_iter().map(|r| (r.key, r.version)).collect();
        Versioned { copy, at }
    }

    /// The version of row `key`; 0 when there is none.
    fn version(&self, key: &str) -> u64 {
        self.at.get(key).copied().unwrap_or(0)
    }
}

/// One question to a group, sent again for [`ASK`] while it has no leader or is
/// busy, under one id: a command among them is taken once.
async fn ask(g: &dyn Rsm, tenant: &str, req: MoveReq) -> Result<MoveOut, RsmError> {
    let end = Instant::now() + ASK;
    let ctx = ReqCtx::new(tenant, Deadline::after(ASK));
    loop {
        match g.moving(ctx.clone(), req.clone()).await {
            Err(e) if mover::retryable(&e) && Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            out => return out,
        }
    }
}

/// The owner row that a group has of a namespace.
async fn owner(g: &dyn Rsm, tenant: &str, namespace: &str) -> Result<Option<OwnerRow>, RsmError> {
    let req = MoveReq::Owner {
        tenant: tenant.to_string(),
        namespace: namespace.to_string(),
    };
    match ask(g, tenant, req).await? {
        MoveOut::Owner(row) => Ok(row),
        other => Err(RsmError::Internal(format!("an owner read: {other:?}"))),
    }
}

async fn write(g: &dyn Rsm, tenant: &str, op: MoveOp) -> Result<(), RsmError> {
    match ask(g, tenant, MoveReq::Write(op)).await? {
        MoveOut::Written { .. } => Ok(()),
        other => Err(RsmError::Internal(format!("a write answered {other:?}"))),
    }
}

/// Shut the lost sub-cluster out with row `t`: what the catalog holds then,
/// and its version. That is the row of an earlier call when there is one.
async fn shut_out(view: &ClusterView, t: &TakeBackRow) -> Result<(TakeBackRow, u64), RsmError> {
    let bad = |e: serde_json::Error| RsmError::Internal(format!("take-back {}: {e}", t.move_id));
    let key = cat::take_back_key(&t.move_id);
    let value = serde_json::to_value(t).map_err(bad)?;
    let w = CatalogWrite {
        key: key.clone(),
        value: value.clone(),
        if_version: Some(0),
    };
    let held = match view.write(w).await? {
        Some(version) => CatalogRow {
            key,
            value,
            version,
        },
        None => view.row(&key).await?.ok_or_else(|| {
            RsmError::Internal(format!(
                "the catalog holds no take-back of move {}",
                t.move_id
            ))
        })?,
    };
    let version = held.version;
    let row = serde_json::from_value(held.value.clone()).map_err(bad)?;
    view.note(held);
    Ok((row, version))
}

/// Shut the lost sub-cluster out once more: a take-back of move `m` gave its
/// source the namespace at `version`, and the catalog does not know of it any
/// more. The lost one would serve its old copy when it returns, and the calls
/// for a tenant's home would go to it. The row says that the take-back is not
/// done, so the source's leader goes through the rest of it again
/// ([`GroupRouter::take_backs_go_on`]). Whether the row was written.
async fn shut_out_again(view: &ClusterView, m: &MoveRow, version: u64) -> bool {
    let t = TakeBackRow {
        move_id: m.id.clone(),
        tenant: m.tenant.clone(),
        namespace: m.namespace.clone(),
        from: m.to,
        to: m.from,
        version,
        at_us: wall_us(),
        done_us: None,
    };
    match shut_out(view, &t).await {
        Ok((held, _)) if held == t => {
            tracing::warn!(target: "rsm", move_id = %t.move_id, tenant = %t.tenant, namespace = %t.namespace, sub_cluster = t.from, "take-back: the catalog came back from a backup that is older than this take-back; the lost sub-cluster is shut out again");
            true
        }
        // The catalog has it, and this node had not read it yet.
        Ok(_) => false,
        Err(e) => {
            tracing::debug!(target: "rsm", move_id = %t.move_id, error = %e, "take-back: the catalog lost it, and does not take it again yet; once more at the next look");
            false
        }
    }
}

/// The take-back under way that has namespace `namespace` of `tenant` in hand
/// (empty: the home): its own, or that of its tenant's home, whose directory is
/// not right yet. While one is, no other move of it starts.
pub(super) fn under_way<'a>(
    copy: &'a CatalogCopy,
    tenant: &str,
    namespace: &str,
) -> Option<&'a TakeBackRow> {
    copy.take_backs.values().find(|t| {
        t.done_us.is_none()
            && t.tenant == tenant
            && (namespace.is_empty() || t.namespace.is_empty() || t.namespace == namespace)
    })
}

/// The refusal of a call that has to wait for the end of take-back `t`.
/// `then`: what to do after it.
pub(super) fn wait_for_its_end(t: &TakeBackRow, then: &str) -> ApiOut {
    refusal(
        409,
        "take_back_running",
        format!(
            "move {} is being taken back from sub-cluster {}, which is lost: {then} once GET \
             /api/v1/cluster/moves/{} has takeBack.doneAt",
            t.move_id, t.from, t.move_id
        ),
        json!({"move": t.move_id}),
    )
}

/// The moves that took what `t` takes back on from the lost sub-cluster, or
/// were at it when it was lost: a namespace's own, and those of the parts of a
/// home that went there with it.
fn moves_out<'a>(copy: &'a CatalogCopy, t: &TakeBackRow) -> Vec<&'a MoveRow> {
    let since = copy
        .moves
        .get(&t.move_id)
        .map_or(i64::MIN, |m| m.started_us);
    let went_with_it = |m: &MoveRow| {
        m.namespace == t.namespace
            || (t.namespace.is_empty() && !copy.brought(t.from, &t.tenant, &m.namespace, i64::MIN))
    };
    copy.moves
        .values()
        .filter(|m| {
            m.from == t.from
                && m.tenant == t.tenant
                && m.started_us > since
                && !matches!(m.step.as_str(), "calledOff" | "failed")
                && went_with_it(m)
        })
        .collect()
}

/// The last move that brought what `m` moved to the same sub-cluster once more,
/// while the copy that its source kept may still be there.
fn brought_again<'a>(copy: &'a CatalogCopy, m: &MoveRow) -> Option<&'a MoveRow> {
    let again = copy.moves.values().filter(|l| {
        l.to == m.to
            && l.tenant == m.tenant
            && l.namespace == m.namespace
            && l.started_us > m.started_us
            && !matches!(l.step.as_str(), "done" | "calledOff" | "failed")
    });
    again.max_by_key(|l| l.started_us)
}

/// What move `m` moved, as a person reads it.
fn named(m: &MoveRow) -> String {
    match m.namespace.as_str() {
        "" => format!("the home of tenant {:?}", m.tenant),
        ns => format!("namespace {ns:?} of tenant {:?}", m.tenant),
    }
}

/// What is lost with the sub-cluster that move `m` went to.
fn lost_with(m: &MoveRow) -> String {
    format!(
        "What was written in sub-cluster {} since {} is lost: messages, acks, KV values, locks \
         and timers. What was consumed since then is delivered again, and timers that fired \
         since then fire again",
        m.to,
        cat::overview::iso(m.given_away_us())
    )
}

/// The answer to a call whose take-back is `t`, of move `m`: done, or going on.
fn answer(t: &TakeBackRow, m: &MoveRow) -> ApiOut {
    let (what, lost) = (named(m), lost_with(m));
    let text = match t.done_us {
        Some(at) => format!(
            "sub-cluster {} serves {what} from the copy it kept, since {}. {lost}",
            t.to,
            cat::overview::iso(at)
        ),
        None => format!(
            "sub-cluster {} takes {what} back from the copy it kept, and serves it in about a \
             minute, later when it holds millions of timers or keys: GET \
             /api/v1/cluster/moves/{} says when in takeBack.doneAt, and the log of the leader of \
             sub-cluster {} says what it waits for. {lost}. Keep the machines of sub-cluster {} \
             switched off: a node that still runs, and reaches neither the catalog nor \
             sub-cluster {}, goes on serving the clients that reach it. One that is started \
             again later gives {what} up by itself",
            t.to, m.id, t.to, t.from, t.to
        ),
    };
    let body = json!({
        "move": m.id,
        "tenant": m.tenant,
        "namespace": m.namespace,
        "subCluster": t.to,
        "lostSubCluster": t.from,
        "givenAwayAt": cat::overview::iso(m.given_away_us()),
        "version": t.version,
        "at": cat::overview::iso(t.at_us),
        "done": t.done_us.is_some(),
        "doneAt": t.done_us.map(cat::overview::iso),
        "text": text,
    });
    let status = if t.done_us.is_some() { 200 } else { 202 };
    ApiOut::json(status, body.to_string())
}

/// The answer to a call that does not say that the loss is accepted: what would
/// be lost, and since when. `kept` is the source's row of the copy.
fn loss(copy: &CatalogCopy, m: &MoveRow, kept: &OwnerRow, t: &TakeBackRow) -> ApiOut {
    let mut why = format!(
        "nothing is changed yet. Sub-cluster {} would serve {} again from the copy it kept. {}.",
        m.from,
        named(m),
        lost_with(m)
    );
    // A give-away writes the KV counter there, a mark after a restore none.
    if kept.kv_next.is_none() {
        why += &format!(
            " The copy is older than that: it is as old as the backup that sub-cluster {} was \
             restored from.",
            m.from
        );
    }
    let open: Vec<&str> = moves_out(copy, t)
        .into_iter()
        .filter(|o| !o.ended() && o.to != t.to)
        .map(|o| o.id.as_str())
        .collect();
    if !open.is_empty() {
        why += &format!(
            " The moves out of sub-cluster {} that did not end are called off, and what they \
             copied is deleted: {}.",
            m.to,
            open.join(", ")
        );
    }
    why += &format!(
        " Do it only when the machines of sub-cluster {}, or their disks, are gone for good, and \
         switch off first what still runs of it: a node that runs, and reaches neither the \
         catalog nor sub-cluster {}, goes on serving the clients that reach it. To go on, send \
         the call with {{\"acceptLoss\": true}}",
        m.to, m.from
    );
    refusal(
        400,
        "loss_not_accepted",
        why,
        json!({
            "move": m.id,
            "subCluster": m.from,
            "lostSubCluster": m.to,
            "givenAwayAt": cat::overview::iso(m.given_away_us()),
        }),
    )
}

/// The refusal when the source has no whole copy of what move `m` took away.
fn copy_gone(m: &MoveRow) -> ApiOut {
    refusal(
        409,
        crate::rsm::planner::moving::COPY_GONE,
        format!(
            "sub-cluster {} does not have a whole copy of {} from this move any more: it was \
             deleted, or is being deleted, or the namespace came back since. Without it only a \
             backup of sub-cluster {} brings it back",
            m.from,
            named(m),
            m.to
        ),
        json!({"move": m.id, "subCluster": m.from}),
    )
}

/// The refusal when what move `m` took away went on from its target.
fn moved_on(m: &MoveRow, at: usize) -> ApiOut {
    refusal(
        409,
        "moved_on",
        format!(
            "{} went on from sub-cluster {} to sub-cluster {at} after this move: it is not lost \
             with sub-cluster {}. When sub-cluster {at} is lost too, take its latest move back \
             (GET /api/v1/cluster/moves)",
            named(m),
            m.to,
            m.to
        ),
        json!({"move": m.id, "subCluster": at}),
    )
}

/// The refusal while `nodes` of the target of move `m` answer.
fn target_answers(m: &MoveRow, nodes: &[String]) -> ApiOut {
    let id = &m.id;
    let instead = if !m.ended() {
        format!(
            "Wait for the end of the move (GET /api/v1/cluster/moves/{id}), then undo it with \
             POST /api/v1/cluster/moves/{id}/undo"
        )
    } else if m.keep_until_us.is_some_and(|k| wall_us() < k) {
        format!("Undo the move with POST /api/v1/cluster/moves/{id}/undo")
    } else if m.namespace.is_empty() {
        "The time for an undo is over: move the home back with POST /api/v1/cluster/homes/move"
            .to_string()
    } else {
        "The time for an undo is over: move the namespace back with POST /api/v1/cluster/moves"
            .to_string()
    };
    refusal(
        409,
        "target_answers",
        format!(
            "sub-cluster {} is not lost: {} answers. {instead}: nothing is lost then. When so \
             many of its nodes are gone for good that it has no majority any more, switch off \
             those that still answer, and send this call again",
            m.to,
            nodes.join(", ")
        ),
        json!({"move": id, "subCluster": m.to, "nodes": nodes}),
    )
}

/// The refusal when `nodes` of the target of move `m` answer no more, and
/// reported to the catalog less than `wait_ms` ago.
fn target_reported(m: &MoveRow, nodes: &[String], wait_ms: u64) -> ApiOut {
    let wait_s = wait_ms.div_ceil(1000);
    refusal(
        409,
        "target_reported",
        format!(
            "no node of sub-cluster {} answers, but {} reported to the catalog less than {wait_s} \
             s ago. Make sure that its machines are switched off, and send the call again in \
             {wait_s} s",
            m.to,
            nodes.join(", ")
        ),
        json!({"move": m.id, "subCluster": m.to, "nodes": nodes, "retryAfterS": wait_s}),
    )
}

/// The refusal when the tenant's home was lost with the target of move `m`:
/// its directory says where every namespace lives, so it comes back first.
fn home_lost(copy: &CatalogCopy, m: &MoveRow) -> ApiOut {
    let brought = copy.moves.values().filter(|h| {
        h.home
            && h.tenant == m.tenant
            && h.to == m.to
            && !matches!(h.step.as_str(), "calledOff" | "failed")
    });
    let last = brought.max_by_key(|h| h.started_us);
    let first = match last {
        Some(h) if copy.take_backs.contains_key(&h.id) => format!(
            "It is being taken back: send this call again once GET /api/v1/cluster/moves/{} has \
             takeBack.doneAt",
            h.id
        ),
        Some(h) if h.step != "done" => format!(
            "Take it back first, with POST /api/v1/cluster/moves/{}/take-back",
            h.id
        ),
        _ => format!(
            "No sub-cluster keeps a copy of it: start sub-cluster {} again, from a backup or \
             with empty disks, and send this call again then",
            m.to
        ),
    };
    refusal(
        409,
        "home_lost",
        format!(
            "the home of tenant {:?}, which says where its namespaces live, was in sub-cluster {} \
             too. {first}",
            m.tenant, m.to
        ),
        json!({"move": m.id, "subCluster": m.to, "homeMove": last.map(|h| h.id.clone())}),
    )
}

/// The nodes of sub-cluster `n` that are there: they answer, whatever they say.
async fn answering(view: &ClusterView, copy: &CatalogCopy, n: usize) -> Vec<String> {
    let mut asked = Vec::new();
    for node in copy.nodes.values().filter(|x| x.sub_cluster == n) {
        let (name, raft, token) = (node.name.clone(), node.raft.clone(), view.token.clone());
        asked.push(async move {
            let there = rpc_client::answers(&raft, n, token.as_deref(), PROBE).await;
            there.then_some(name)
        });
    }
    join_all(asked).await.into_iter().flatten().collect()
}

/// Group `t.from` (`there`) gives up what `t` takes back from it to group
/// `t.to` (`back`): its rows say from now on that this went there, and go once
/// that group says that it has it.
///
/// With a tenant's home, so do the namespaces that this home had placed in its
/// own group: no other directory names them there, and the home that serves now
/// takes their names for its own. Not one that came to `t.from` by a move of
/// its own, nor one that the home placed there before it left `t.to`.
async fn give_up(
    there: &dyn Rsm,
    back: &dyn Rsm,
    copy: &CatalogCopy,
    t: &TakeBackRow,
) -> Result<(), MoveFailed> {
    if t.namespace.is_empty() {
        let placed: BTreeSet<String> = mover::placed_in(t.from, t.to, back)
            .await?
            .into_iter()
            .filter(|l| l.tenant == t.tenant)
            .map(|l| l.namespace)
            .collect();
        for l in mover::living(t.from, there).await? {
            let part = l.tenant == t.tenant
                && !l.namespace.is_empty()
                && !matches!(l.row.here(t.from), Here::Arriving { .. })
                && !placed.contains(&l.namespace)
                && !copy.brought(t.from, &t.tenant, &l.namespace, i64::MIN);
            if part {
                let spec = MoveSpec {
                    namespace: l.namespace,
                    ..t.spec()
                };
                write(there, &t.tenant, MoveOp::RestoredAway { spec }).await?;
            }
        }
    }
    let spec = t.spec();
    Ok(write(there, &t.tenant, MoveOp::RestoredAway { spec }).await?)
}

/// The source (`here`) claims the copy that move `m` left for take-back `t`:
/// the version it will serve the namespace at, or the answer that says why not.
async fn claim(here: &dyn Rsm, m: &MoveRow, t: &TakeBackRow) -> Result<u64, ApiOut> {
    let extra = || json!({"move": m.id, "subCluster": t.to});
    let unsure = |e: &RsmError| {
        refusal(
            503,
            e.code(),
            format!(
                "sub-cluster {} did not confirm that it holds its copy for this: {e}. Send the \
                 call again: it goes on where it stopped. When the nodes of sub-cluster {} run an \
                 older release, upgrade them first",
                t.to, t.to
            ),
            extra(),
        )
    };
    let op = MoveOp::TakeBack {
        spec: t.spec(),
        undoes: m.id.clone(),
    };
    match write(here, &m.tenant, op).await {
        Ok(()) => {}
        Err(RsmError::Rejected { code, message }) => {
            return Err(refusal(409, &code, message, extra()));
        }
        Err(e) => return Err(unsure(&e)),
    }
    let id = t.id();
    match owner(here, &m.tenant, &m.namespace).await {
        // Below the version of the take until then: another call can have
        // claimed it first, with another version.
        Ok(Some(r)) if r.move_id.as_deref() == Some(id.as_str()) => {
            Ok(r.version + u64::from(r.comes_back()))
        }
        Ok(_) => Err(copy_gone(m)),
        Err(e) => Err(unsure(&e)),
    }
}

/// Build the indexes of the copy again that `t` takes back, a page of its rows
/// at a time, and answer whether they are whole.
///
/// The give-away took the entries out of the indexes ([`Effect::MoveUnindex`])
/// and left the rows. A row that is imported once more as it is puts its entry
/// back. A served copy without them has timers that never fire and KV rows that
/// never expire. Nothing fires and nothing expires from a half of them: the
/// owner row says that the namespace comes back, and the leader passes over
/// it. It looks at the whole index again after the take
/// ([`mv::OwnerStates::changes`]).
///
/// The pages take the queues that a move takes, so also one that has timers and
/// no row of its own.
///
/// [`Effect::MoveUnindex`]: crate::rsm::effect::Effect::MoveUnindex
async fn index(view: &ClusterView, here: &dyn Rsm, t: &TakeBackRow) -> Result<bool, MoveFailed> {
    let id = t.id();
    let page = match view.take_back_page_bytes.load(Ordering::Relaxed) {
        0 => mv::page_bytes(),
        bytes => bytes,
    };
    let dies_after = view.take_back_dies_after.load(Ordering::Relaxed);
    let mut pages = 0;
    loop {
        let (cursor, whole) = view.known(&id, |k| (k.at.clone(), k.whole));
        if whole {
            return Ok(true);
        }
        let req = MoveReq::Rows {
            tenant: t.tenant.clone(),
            namespace: t.namespace.clone(),
            cursor,
            max_bytes: page,
            at_least: 0,
            cut: Vec::new(),
        };
        let (mut rows, next) = match mover::call(here, &t.tenant, req).await? {
            MoveOut::Rows { rows, next, .. } => (rows, next),
            other => {
                return Err(MoveFailed::of(
                    "internal",
                    format!("a read of rows answered {other:?}"),
                ))
            }
        };
        rows.retain(is_indexed);
        if !rows.is_empty() {
            let op = MoveOp::Import {
                spec: t.spec(),
                rows,
                appends: Vec::new(),
            };
            mover::write(here, &t.tenant, op).await?;
        }
        // Kept when the next page fails: it does not start all over.
        view.known(&id, |k| match next {
            Some(next) => k.at = next,
            None => k.whole = true,
        });
        pages += 1;
        if pages == dies_after {
            // Tests: the driver died here, and what it knew went with it.
            view.forget_known(&id);
            return Ok(false);
        }
    }
}

/// Whether the give-away took an entry of `row` out of an index: a timer's, an
/// expiring KV row's, a leased cursor's, or the mark of a partition with work.
fn is_indexed(row: &WireRow) -> bool {
    let Some(value) = &row.value else {
        return false;
    };
    match Keyspace::ALL.get(row.ks as usize) {
        Some(Keyspace::Timers | Keyspace::Pending) => true,
        Some(Keyspace::Kv) => stored::kv_decode(value).is_ok_and(|r| r.expires_at_us.is_some()),
        Some(Keyspace::Cursors) => stored::cursor_decode(value).is_ok_and(|r| r.worker.is_some()),
        _ => false,
    }
}

/// Whether this node leads its sub-cluster (`local`), and the sub-cluster
/// serves: what a take-back needs of the one that acts.
fn acts(local: &dyn Rsm) -> bool {
    local.leads("") && !local.is_standby() && !local.restore_held()
}

/// Whether the copy that move `m` left in sub-cluster `me` is past its keep
/// time, for long enough that the watcher has looked at it since.
fn past_its_time(m: &MoveRow, me: usize, now_us: i64) -> bool {
    m.from == me
        && m.step == "keeping"
        && m.keep_until_us
            .is_some_and(|k| now_us.saturating_sub(k) > NOTE_AFTER_US)
}

/// Move `row` comes to step `step`.
fn step_to(row: &mut MoveRow, step: &str, now_us: i64) {
    row.step = step.to_string();
    row.steps.push(StepAt {
        step: step.to_string(),
        at_us: now_us,
    });
}

impl GroupRouter {
    /// The catalog as it is now, by a member's read.
    async fn versioned(&self) -> Result<Versioned, RsmError> {
        match self.ask_catalog(ClusterReq::Rows { since: 0 }).await? {
            ClusterOut::Rows(out) => Ok(Versioned::of(out.rows)),
            other => Err(RsmError::Internal(format!("rows: {other:?}"))),
        }
    }

    /// `POST /api/v1/cluster/moves/<id>/take-back`: the source of move `id`
    /// serves the namespace again from the copy it kept, because the target is
    /// lost for good. Sent again, it goes on where it stopped, or says that it
    /// is done.
    pub(super) async fn take_back_move(
        &self,
        id: &str,
        accept_loss: bool,
    ) -> Result<ApiOut, RsmError> {
        match tokio::time::timeout(ANSWER_WITHIN, self.take_back(id, accept_loss)).await {
            Ok(out) => out,
            Err(_) => Ok(refusal(
                504,
                "timeout",
                format!(
                    "the catalog or a sub-cluster is slow to answer, and it is not known yet \
                     whether move {id} is taken back. Send the call again: it goes on where it \
                     stopped"
                ),
                json!({"move": id}),
            )),
        }
    }

    async fn take_back(&self, id: &str, accept_loss: bool) -> Result<ApiOut, RsmError> {
        let view = self.cluster.clone().expect("checked");
        let now = self.versioned().await?;
        let copy = &now.copy;
        let Some(m) = copy.moves.get(id) else {
            return Ok(refusal(
                404,
                "unknown_move",
                format!("no move {id}"),
                Value::Null,
            ));
        };
        if let Some(t) = copy.take_backs.get(id) {
            return Ok(answer(t, m));
        }
        if let Some(later) = brought_again(copy, m) {
            return Ok(refusal(
                409,
                "later_move",
                format!(
                    "{} left sub-cluster {} after this move, and move {} brought it there again: \
                     sub-cluster {} kept a later copy than sub-cluster {}. Take that move back, \
                     with POST /api/v1/cluster/moves/{}/take-back",
                    named(m),
                    m.to,
                    later.id,
                    later.from,
                    m.from,
                    later.id
                ),
                json!({"move": id, "laterMove": later.id}),
            ));
        }
        let source = copy.subs.get(&m.from);
        if !source.is_some_and(|s| s.state == SubState::Active) {
            return Ok(refusal(
                409,
                "sub_cluster_not_active",
                format!(
                    "sub-cluster {} is not active: the copy that move {id} left there cannot \
                     serve again",
                    m.from
                ),
                json!({"move": id, "subCluster": m.from}),
            ));
        }
        let here = self.move_groups(&view, copy, "", m.from, m.from).source;
        let row = match owner(&*here, &m.tenant, &m.namespace).await {
            Ok(row) => row,
            Err(e) => {
                return Ok(refusal(
                    503,
                    e.code(),
                    format!(
                        "sub-cluster {} does not say whether it still has its copy of {}: {e}. \
                         Nothing was changed: send the call again once it answers",
                        m.from,
                        named(m)
                    ),
                    json!({"move": id, "subCluster": m.from}),
                ))
            }
        };
        let mut t = TakeBackRow {
            move_id: m.id.clone(),
            tenant: m.tenant.clone(),
            namespace: m.namespace.clone(),
            from: m.to,
            to: m.from,
            version: 0,
            at_us: wall_us(),
            done_us: None,
        };
        match row {
            // An earlier call was cut off before the catalog had its row. The
            // person accepted the loss then.
            Some(r) if r.comes_back() && r.undoes.as_deref() == Some(id) => {
                t.version = r.version + 1;
            }
            Some(r)
                if r.state == Some(OwnerState::Moved)
                    && r.move_id.as_deref() == Some(id)
                    && !r.cleaning =>
            {
                if r.group != m.to {
                    return Ok(moved_on(m, r.group));
                }
                t.version = r.version + mv::TAKE_BACK_AHEAD;
                // Before the question of the loss: while the target answers,
                // an undo loses nothing.
                if let Some(out) = self.not_lost(&view, &now, m, &r, &t).await? {
                    return Ok(out);
                }
                if !accept_loss {
                    return Ok(loss(copy, m, &r, &t));
                }
                t.version = match claim(&*here, m, &t).await {
                    Ok(version) => version,
                    Err(out) => return Ok(out),
                };
            }
            Some(r) if matches!(r.here(m.from), Here::Active | Here::Frozen { .. }) => {
                return Ok(refusal(
                    409,
                    "not_given_away",
                    format!(
                        "{} is in sub-cluster {}: there is nothing to take back",
                        named(m),
                        m.from
                    ),
                    json!({"move": id, "subCluster": m.from}),
                ));
            }
            _ => return Ok(copy_gone(m)),
        }
        match shut_out(&view, &t).await {
            Ok((held, _)) => {
                tracing::warn!(target: "rsm", move_id = id, tenant = %t.tenant, namespace = %t.namespace, from = t.from, to = t.to, "take-back: a person takes a namespace back from a lost sub-cluster; the lost one is shut out");
                Ok(answer(&held, m))
            }
            Err(e) => Ok(refusal(
                503,
                e.code(),
                format!(
                    "sub-cluster {} holds its copy for this, and the catalog did not confirm yet \
                     that sub-cluster {} is shut out: {e}. Sub-cluster {} goes on by itself; send \
                     the call again to see how far it is",
                    m.from, m.to, m.from
                ),
                json!({"move": id, "subCluster": m.from}),
            )),
        }
    }

    /// Why what move `m` took away is not lost with its target, as the answer
    /// that says so. `kept` is the source's row of its copy, and `t` the
    /// take-back that it would be. Nothing is changed.
    ///
    /// A target that answers and does not have the namespace does not stand in
    /// the way: it came back with empty disks, or from a backup of before the
    /// move, and an undo finds nothing there.
    async fn not_lost(
        &self,
        view: &ClusterView,
        now: &Versioned,
        m: &MoveRow,
        kept: &OwnerRow,
        t: &TakeBackRow,
    ) -> Result<Option<ApiOut>, RsmError> {
        let copy = &now.copy;
        let there = answering(view, copy, m.to).await;
        if there.is_empty() {
            let wait_ms = view.shut_out_wait_ms.load(Ordering::Relaxed);
            let lately = self.reported_lately(m.to, wait_ms).await?;
            if !lately.is_empty() {
                return Ok(Some(target_reported(m, &lately, wait_ms)));
            }
        } else {
            let target = self.move_groups(view, copy, "", m.to, m.to).source;
            match owner(&*target, &m.tenant, &m.namespace).await {
                Ok(None) => {}
                Ok(Some(r)) => match r.here(m.to) {
                    // Held after a restore from before the take.
                    Here::Frozen { .. } if r.deadline_us.is_none() => {}
                    Here::Moved { to } | Here::Elsewhere { group: to } if to != m.from => {
                        return Ok(Some(moved_on(m, to)));
                    }
                    _ => return Ok(Some(target_answers(m, &there))),
                },
                Err(_) => return Ok(Some(target_answers(m, &there))),
            }
        }
        // A third sub-cluster can have it: the catalog knows it of a home, and
        // the tenant's home of a namespace.
        let third = |at: usize, version: u64| at != m.from && at != m.to && version > kept.version;
        if m.namespace.is_empty() {
            let home = copy.homes.get(&m.tenant);
            if let Some(h) = home.filter(|h| third(h.sub_cluster, h.version)) {
                return Ok(Some(moved_on(m, h.sub_cluster)));
            }
        } else {
            // The catalog's row, when it is later than all this node knows.
            let known = view.home_of(&m.tenant).map_or(0, |(_, version)| version);
            let home = match copy.homes.get(&m.tenant) {
                Some(h) if h.version > known => h.sub_cluster,
                _ => self.default_group(&m.tenant),
            };
            if home == m.to && there.is_empty() {
                return Ok(Some(home_lost(copy, m)));
            }
            if home != m.from && home != m.to {
                let at_home = self.move_groups(view, copy, "", home, home).source;
                match owner(&*at_home, &m.tenant, &m.namespace).await {
                    Ok(Some(h)) if third(h.group, h.version) => {
                        return Ok(Some(moved_on(m, h.group)));
                    }
                    Ok(_) => {}
                    Err(e) => {
                        return Ok(Some(refusal(
                            503,
                            e.code(),
                            format!(
                                "sub-cluster {home}, the home of tenant {:?}, does not say where \
                                 namespace {:?} lives: {e}. Nothing was changed: send the call \
                                 again once it answers",
                                m.tenant, m.namespace
                            ),
                            json!({"move": m.id, "subCluster": home}),
                        )))
                    }
                }
            }
        }
        match self.stop_moves_out(view, now, t, true).await {
            Ok(at) => Ok(at.map(|at| moved_on(m, at))),
            Err(e) => Ok(Some(refusal(
                503,
                &e.code,
                format!(
                    "whether {} went on from sub-cluster {} is not known: {}. Nothing was \
                     changed: send the call again",
                    named(m),
                    m.to,
                    e.message
                ),
                json!({"move": m.id}),
            ))),
        }
    }

    /// The nodes of sub-cluster `n` that reported to the catalog less than
    /// `wait_ms` ago: one of them may have the catalog's answer from before a
    /// row that is written now.
    async fn reported_lately(&self, n: usize, wait_ms: u64) -> Result<Vec<String>, RsmError> {
        let o = self.overview_json().await?;
        let at = |v: &Value| v.as_str().and_then(parse_instant_us);
        let now = at(&o["at"]).unwrap_or_else(wall_us);
        let wait_us = i64::try_from(wait_ms)
            .unwrap_or(i64::MAX)
            .saturating_mul(1000);
        let nodes = o["nodes"].as_array().cloned().unwrap_or_default();
        Ok(nodes
            .iter()
            .filter(|x| x["subCluster"].as_u64() == Some(n as u64))
            .filter(|x| at(&x["reportedAt"]).is_some_and(|r| now.saturating_sub(r) < wait_us))
            .filter_map(|x| x["name"].as_str().map(str::to_string))
            .collect())
    }

    /// The sub-cluster that has what `t` takes back, by a move that took it on
    /// from the lost one, if there is one: it was not lost then. The moves that
    /// did not come that far never will. `look`: nothing is changed. Else what
    /// they copied goes, and the catalog says that they are called off.
    async fn stop_moves_out(
        &self,
        view: &ClusterView,
        now: &Versioned,
        t: &TakeBackRow,
        look: bool,
    ) -> Result<Option<usize>, MoveFailed> {
        let kept = t.version.saturating_sub(mv::TAKE_BACK_AHEAD);
        for m in moves_out(&now.copy, t) {
            // One back to the source brings nothing any more: the source's row
            // is that of its own copy.
            if m.to != t.to {
                let arrives = |r: &OwnerRow| {
                    r.state == Some(OwnerState::Arriving)
                        && r.move_id.as_deref() == Some(m.id.as_str())
                };
                let there = self.move_groups(view, &now.copy, "", m.to, m.to).source;
                let mut row = owner(&*there, &m.tenant, &m.namespace).await?;
                let half = row.as_ref().filter(|r| arrives(r) && !r.cleaning);
                let half = half.map(|r| r.version).filter(|_| !look);
                if let Some(version) = half {
                    let spec = MoveSpec {
                        id: m.id.clone(),
                        tenant: m.tenant.clone(),
                        namespace: m.namespace.clone(),
                        from: m.from,
                        to: m.to,
                        version,
                    };
                    let limit = DROP_LIMIT;
                    match write(&*there, &m.tenant, MoveOp::DropArrived { spec, limit }).await {
                        // Refused: its row says why.
                        Ok(()) | Err(RsmError::Rejected { .. }) => {}
                        Err(e) => return Err(e.into()),
                    }
                    row = owner(&*there, &m.tenant, &m.namespace).await?;
                    if row.as_ref().is_some_and(|r| arrives(r) && !r.cleaning) {
                        return Err(MoveFailed::of(
                            "unavailable",
                            format!(
                                "sub-cluster {} does not give up the copy that move {} was \
                                 bringing there",
                                m.to, m.id
                            ),
                        ));
                    }
                }
                // Not when it came back to the lost one since.
                let went_on = row.filter(|r| {
                    !arrives(r)
                        && r.version > kept
                        && r.group != t.from
                        && m.namespace == t.namespace
                });
                if let Some(r) = went_on {
                    return Ok(Some(r.group));
                }
            }
            if look || m.ended() {
                continue;
            }
            let mut row = m.clone();
            let at = wall_us();
            step_to(&mut row, "calledOff", at);
            row.updated_us = at;
            row.error = Some(format!(
                "source_lost: sub-cluster {} is lost for good, and what it had goes back to \
                 sub-cluster {} by the take-back of move {}",
                t.from, t.to, t.move_id
            ));
            let over = now.version(&cat::move_key(&m.id));
            let (held, _) = put_move(view, &row, over).await?;
            if !held.ended() {
                return Err(MoveFailed::of(
                    "unavailable",
                    format!("the catalog does not say yet that move {} is over", m.id),
                ));
            }
        }
        Ok(None)
    }

    /// What the catalog says that other sub-clusters took back from this node's
    /// own, as its last answer has it: the sub-cluster gives it up. Whether
    /// nothing of that is left. Every member asks its leader for it, and none
    /// serves the namespaces meanwhile ([`Rsm::take_backs_left`]).
    pub(super) async fn obey_take_backs(&self, view: &ClusterView) -> bool {
        let me = self.local_sub_cluster();
        let local = self.group(me);
        let any = {
            let copy = view.copy.read().unwrap_or_else(|e| e.into_inner());
            copy.take_backs.values().any(|t| t.from == me)
        };
        if !any && !local.waits_for_take_backs() {
            return true;
        }
        let copy = view.copy();
        let left = local.take_backs_left(&copy);
        if left.is_empty() {
            return true;
        }
        // The parts of a home that went by themselves before the home.
        let (homes, parts): (Vec<&TakeBackRow>, Vec<&TakeBackRow>) =
            left.iter().partition(|t| t.namespace.is_empty());
        let obeyed = async {
            for some in [parts, homes] {
                join_all(some.into_iter().map(|t| self.obey(view, &copy, t))).await;
            }
        };
        // Cut off, it goes on after the next report: every step can be made
        // twice.
        let _ = tokio::time::timeout(OBEY_WITHIN, obeyed).await;
        local.take_backs_left(&copy).is_empty()
    }

    /// This node's sub-cluster gives up what `t` took back from it.
    async fn obey(&self, view: &ClusterView, copy: &CatalogCopy, t: &TakeBackRow) {
        let g = self.move_groups(view, copy, "", t.from, t.to);
        match give_up(&*g.source, &*g.target, copy, t).await {
            Ok(()) => {
                view.forget_known(&t.id());
                tracing::warn!(target: "rsm", move_id = %t.move_id, tenant = %t.tenant, namespace = %t.namespace, sub_cluster = t.to, "take-back: another sub-cluster took this namespace back while this one was taken for lost; it is given up here");
            }
            Err(e) if view.says_now(&t.id()) => {
                tracing::warn!(target: "rsm", move_id = %t.move_id, tenant = %t.tenant, namespace = %t.namespace, sub_cluster = t.to, code = %e.code, error = %e.message, "take-back: another sub-cluster took this namespace back, and it is not given up here yet; this node does not serve it, and tries again at its next report");
            }
            Err(_) => {}
        }
    }

    /// The take-backs to this node's sub-cluster, where this node leads it: each
    /// one goes on as far as it can now. How many are not done.
    pub async fn take_backs_go_on(&self) -> usize {
        let Some(view) = self.cluster.clone() else {
            return 0;
        };
        let me = self.local_sub_cluster();
        let local = self.group(me);
        if !acts(&*local) {
            return 0;
        }
        let mine = |t: &&TakeBackRow| t.to == me && t.done_us.is_none();
        let known = {
            let copy = view.copy.read().unwrap_or_else(|e| e.into_inner());
            copy.take_backs.values().any(|t| mine(&t))
        };
        let arrives = local.owner_counts()[0].1 > 0;
        if !known && !arrives {
            return 0;
        }
        let here = self.move_groups(&view, &view.copy(), "", me, me).source;
        let Ok(MoveOut::Listed { rows, .. }) = ask(&*here, "", MoveReq::Listed).await else {
            return 1;
        };
        let claimed: Vec<mv::ListedOwner> =
            rows.into_iter().filter(|l| l.row.comes_back()).collect();
        if !known && claimed.is_empty() {
            return 0;
        }
        let Ok(mut now) = self.versioned().await else {
            return 1;
        };
        let mut left = 0;
        // The call that claimed the copy was cut off before the catalog had its
        // row.
        for l in claimed {
            let Some(move_id) = l.row.undoes.clone() else {
                continue;
            };
            if now.copy.take_backs.contains_key(&move_id) {
                continue;
            }
            let t = TakeBackRow {
                move_id,
                tenant: l.tenant,
                namespace: l.namespace,
                from: l.row.group,
                to: me,
                version: l.row.version + 1,
                at_us: wall_us(),
                done_us: None,
            };
            match shut_out(&view, &t).await {
                Ok((held, version)) => {
                    now.at.insert(cat::take_back_key(&t.move_id), version);
                    now.copy.take_backs.insert(t.move_id, held);
                }
                Err(e) => {
                    left += 1;
                    if view.says_now(&t.id()) {
                        tracing::warn!(target: "rsm", move_id = %t.move_id, tenant = %t.tenant, namespace = %t.namespace, error = %e, "take-back: the catalog does not confirm that the lost sub-cluster is shut out; asked again every second");
                    }
                }
            }
        }
        // A tenant's home first: it says where its namespaces are served.
        let mut todo: Vec<TakeBackRow> =
            now.copy.take_backs.values().filter(mine).cloned().collect();
        todo.sort_by_key(|t| (!t.namespace.is_empty(), t.at_us));
        let mut silent = BTreeSet::new();
        for t in &todo {
            match self.go_on(&view, &now, &*here, t, &mut silent).await {
                Ok(true) => view.forget_known(&t.id()),
                Ok(false) => left += 1,
                Err(e) => {
                    left += 1;
                    if view.says_now(&t.id()) {
                        tracing::warn!(target: "rsm", move_id = %t.move_id, tenant = %t.tenant, namespace = %t.namespace, code = %e.code, error = %e.message, "take-back: a namespace is not served again yet; it goes on every second");
                    }
                }
            }
        }
        left
    }

    /// Take-back `t` to this node's sub-cluster (`here`) goes on as far as it
    /// can now: whether it is done. `silent`: the sub-clusters that gave no
    /// answer in this look, which are not asked twice in it.
    async fn go_on(
        &self,
        view: &ClusterView,
        now: &Versioned,
        here: &dyn Rsm,
        t: &TakeBackRow,
        silent: &mut BTreeSet<usize>,
    ) -> Result<bool, MoveFailed> {
        let id = t.id();
        let row = owner(here, &t.tenant, &t.namespace).await?;
        // At that version it is taken, whatever became of it since.
        if !row.as_ref().is_some_and(|r| r.version >= t.version) {
            let ours = |r: &OwnerRow| r.comes_back() && r.move_id.as_deref() == Some(id.as_str());
            let Some(row) = row.filter(ours) else {
                return Err(MoveFailed::of(
                    "not_claimed",
                    format!(
                        "sub-cluster {} does not hold the copy it claimed. When it was restored \
                         from a backup since, a person releases what it has now with POST \
                         /api/v1/cluster/moves/{id}/release",
                        t.to
                    ),
                ));
            };
            if !self.is_shut_out(view, now, t, silent).await? {
                return Ok(false);
            }
            if let Some(at) = self.stop_moves_out(view, now, t, false).await? {
                return Err(MoveFailed::of(
                    "moved_on",
                    format!(
                        "a move took it on from sub-cluster {} to sub-cluster {at} before \
                         sub-cluster {} was shut out: sub-cluster {at} serves it, and what is \
                         here is an old copy that stays and serves nothing",
                        t.from, t.from
                    ),
                ));
            }
            if t.namespace.is_empty() {
                self.home_as_it_is(view, now, here, t, silent).await?;
            }
            if !index(view, here, t).await? {
                return Ok(false);
            }
            let take = MoveOp::Take {
                spec: t.spec(),
                kv_next: row.kv_next.unwrap_or(0),
                feed: None,
            };
            mover::write(here, &t.tenant, take).await?;
            self.catalogs.forget(&t.tenant);
            tracing::warn!(target: "rsm", move_id = %t.move_id, tenant = %t.tenant, namespace = %t.namespace, version = t.version, "take-back: this sub-cluster serves the namespace again, from the copy it kept");
        }
        if t.namespace.is_empty() {
            put_home(view, here, &t.tenant, t.to).await?;
        } else {
            let home = self.default_group(&t.tenant);
            if home != t.to {
                let at_home = self.move_groups(view, &now.copy, "", home, home).source;
                let op = MoveOp::Record {
                    namespace: t.namespace.clone(),
                    group: t.to,
                    version: t.version,
                };
                write(&*at_home, &t.tenant, op).await?;
            }
        }
        self.record_end(view, now, t).await?;
        Ok(true)
    }

    /// Whether the lost sub-cluster serves nothing of `t` any more. It says so
    /// itself, when it is there again. Or it was silent since the catalog shut
    /// it out for as long as a node that runs needs to learn that from its
    /// reports ([`ClusterView::shut_out_wait_ms`]).
    async fn is_shut_out(
        &self,
        view: &ClusterView,
        now: &Versioned,
        t: &TakeBackRow,
        silent: &mut BTreeSet<usize>,
    ) -> Result<bool, MoveFailed> {
        let since = view.known(&t.id(), |k| *k.since.get_or_insert_with(Instant::now));
        if !silent.contains(&t.from) {
            let g = self.move_groups(view, &now.copy, "", t.from, t.to);
            match owner(&*g.source, &t.tenant, &t.namespace).await {
                Ok(row) if t.obeyed(row.as_ref()) => return Ok(true),
                Ok(_) => {
                    give_up(&*g.source, &*g.target, &now.copy, t).await?;
                    let row = owner(&*g.source, &t.tenant, &t.namespace).await?;
                    return Ok(t.obeyed(row.as_ref()));
                }
                Err(e) if mover::retryable(&e) => {
                    silent.insert(t.from);
                }
                Err(e) => return Err(e.into()),
            }
        }
        let wait = Duration::from_millis(view.shut_out_wait_ms.load(Ordering::Relaxed));
        Ok(since.elapsed() >= wait)
    }

    /// The tenant's home comes back to this node's sub-cluster (`here`), and its
    /// directory is as old as the copy: it says from now on where the other
    /// namespaces live, as the sub-clusters that have them say it. All of them
    /// have to answer, but the lost one: what went there after the home did, by
    /// a move of its own, stays named there, and is taken back by itself.
    ///
    /// A namespace that was a part of the home when it left has no row here.
    /// When it lives elsewhere now, what the copy has of it is stale: it gets
    /// the row of one that was given away, and goes.
    async fn home_as_it_is(
        &self,
        view: &ClusterView,
        now: &Versioned,
        here: &dyn Rsm,
        t: &TakeBackRow,
        silent: &BTreeSet<usize>,
    ) -> Result<(), MoveFailed> {
        let copy = &now.copy;
        let lost = silent.contains(&t.from);
        let mut others = self.others_than(view, copy, t.to);
        if lost {
            others.retain(|(n, _)| *n != t.from);
        }
        let said = others.iter().map(|(g, other)| mover::living(*g, &**other));
        let said = try_join_all(said).await?;
        // By namespace: the group that has it, by which move, at what version.
        let mut lives: BTreeMap<String, (usize, String, u64)> = BTreeMap::new();
        for ((g, _), rows) in others.iter().zip(said) {
            for l in rows {
                let elsewhere = l.tenant == t.tenant
                    && !l.namespace.is_empty()
                    && !matches!(l.row.here(*g), Here::Arriving { .. });
                let later = lives
                    .get(&l.namespace)
                    .is_none_or(|(_, _, version)| *version < l.row.version);
                if elsewhere && later {
                    let by = l.row.move_id.unwrap_or_else(|| t.id());
                    lives.insert(l.namespace, (*g, by, l.row.version));
                }
            }
        }
        if lost {
            let left_at = copy
                .moves
                .get(&t.move_id)
                .map_or(i64::MIN, |m| m.started_us);
            let mut came: BTreeMap<&str, &MoveRow> = BTreeMap::new();
            for m in copy.moves.values() {
                let after = m.to == t.from
                    && m.tenant == t.tenant
                    && !m.namespace.is_empty()
                    && m.started_us > left_at
                    && !matches!(m.step.as_str(), "calledOff" | "failed");
                let ns = m.namespace.as_str();
                if after && came.get(ns).is_none_or(|l| l.started_us < m.started_us) {
                    came.insert(ns, m);
                }
            }
            for (ns, m) in came {
                if lives.contains_key(ns) {
                    continue;
                }
                let source = self.move_groups(view, copy, "", m.from, m.from).source;
                let left = owner(&*source, &t.tenant, ns).await?;
                let version = left.map_or(2, |r| r.version);
                lives.insert(ns.to_string(), (t.from, m.id.clone(), version));
            }
        }
        for (namespace, (to, id, version)) in lives {
            if owner(here, &t.tenant, &namespace).await?.is_some() {
                continue;
            }
            let spec = MoveSpec {
                id,
                tenant: t.tenant.clone(),
                namespace,
                from: t.to,
                to,
                version,
            };
            mover::write(here, &t.tenant, MoveOp::RestoredAway { spec }).await?;
        }
        mover::correct_directory(here, t.to, &others, &t.tenant).await
    }

    /// The active sub-clusters that have a node, but `me`, each through its
    /// members.
    fn others_than(
        &self,
        view: &ClusterView,
        copy: &CatalogCopy,
        me: usize,
    ) -> Vec<(usize, Arc<dyn Rsm>)> {
        let asked = copy.subs_to_ask().into_iter().filter(|n| {
            let sub = copy.subs.get(n);
            *n != me && sub.is_some_and(|s| s.state == SubState::Active)
        });
        asked
            .map(|n| (n, self.move_groups(view, copy, "", n, n).source))
            .collect()
    }

    /// Move `m` brought a tenant's home to its target (`here`), which holds it
    /// after a restore, and a person releases it. Its directory is as old as the
    /// backup: it says first what the other active sub-clusters have, and all of
    /// them have to answer. `Some`: the answer when some do not, with each of
    /// them. The home stays held then, and the next call goes on.
    ///
    /// Until 2026-12-23 the home was released with the directory of the backup:
    /// it took what was placed or moved elsewhere since for a part of its own,
    /// and served it beside its owner.
    pub(super) async fn correct_held_home(
        &self,
        view: &ClusterView,
        here: &dyn Rsm,
        m: &MoveRow,
    ) -> Result<Option<ApiOut>, RsmError> {
        let now = self.versioned().await?;
        let others = self.others_than(view, &now.copy, m.to);
        let said = others.iter().map(|(g, other)| mover::living(*g, &**other));
        let said = join_all(said).await;
        let mut why: Vec<String> = said
            .into_iter()
            .filter_map(|s| s.err().map(|e| e.message))
            .collect();
        if why.is_empty() {
            let corrected = mover::correct_directory(here, m.to, &others, &m.tenant).await;
            why.extend(corrected.err().map(|e| e.message));
        }
        if why.is_empty() {
            return Ok(None);
        }
        Ok(Some(refusal(
            503,
            "unavailable",
            format!(
                "{}. The home of tenant {:?} stays held in sub-cluster {}: before it serves, all \
                 other sub-clusters say which namespaces and queues they have. Send the call \
                 again once they answer",
                why.join(". "),
                m.tenant,
                m.to
            ),
            Value::Null,
        )))
    }

    /// The catalog says that take-back `t` is done, and that its move is over
    /// and keeps nothing.
    async fn record_end(
        &self,
        view: &ClusterView,
        now: &Versioned,
        t: &TakeBackRow,
    ) -> Result<(), MoveFailed> {
        let at = wall_us();
        let of = now.copy.moves.get(&t.move_id);
        if let Some(m) = of.filter(|m| m.step != "done" || m.unconfirmed_us.is_some()) {
            let mut row = m.clone();
            if !m.ended() {
                row.error = Some(format!(
                    "target_lost: sub-cluster {} was lost for good before the move ended, and \
                     sub-cluster {} serves the namespace again from the copy it kept",
                    t.from, t.to
                ));
                row.updated_us = at;
            }
            step_to(&mut row, "done", at);
            row.unconfirmed_us = None;
            let over = now.version(&cat::move_key(&m.id));
            let (held, _) = put_move(view, &row, over).await?;
            if held != row {
                return Err(MoveFailed::of(
                    "unavailable",
                    format!("the row of move {} changed meanwhile", m.id),
                ));
            }
        }
        let key = cat::take_back_key(&t.move_id);
        let done = TakeBackRow {
            done_us: Some(at),
            ..t.clone()
        };
        let value = serde_json::to_value(&done)
            .map_err(|e| MoveFailed::of("internal", format!("take-back {}: {e}", t.move_id)))?;
        let w = CatalogWrite {
            key: key.clone(),
            value: value.clone(),
            if_version: Some(now.version(&key)),
        };
        let Some(version) = view.write(w).await? else {
            return Err(MoveFailed::of(
                "unavailable",
                format!("the take-back of move {} changed meanwhile", t.move_id),
            ));
        };
        view.note(CatalogRow {
            key,
            value,
            version,
        });
        self.catalogs.forget(&t.tenant);
        tracing::warn!(target: "rsm", move_id = %t.move_id, tenant = %t.tenant, namespace = %t.namespace, sub_cluster = t.to, "take-back: done, and the calls for the namespace go to the sub-cluster that kept its copy");
        Ok(())
    }

    /// What became of the copies that the moves out of this node's sub-cluster
    /// left there, where this node leads it, for the catalog. How many rows were
    /// written.
    ///
    /// Once the keep time is over, a move's row says that the copy is gone
    /// (`done`), or that it stays, for nobody says that the namespace is served
    /// elsewhere ([`MoveRow::unconfirmed_us`]). Until 2026-12-23 such a row
    /// stayed at `keeping` for good, and nothing but a line of the log said that
    /// a copy outlived its time.
    ///
    /// A copy that was taken back serves, and its row here says by which
    /// take-back. A catalog that came back from an older backup does not say it:
    /// then it is written again ([`shut_out_again`]).
    pub async fn note_kept_copies(&self) -> usize {
        let Some(view) = self.cluster.clone() else {
            return 0;
        };
        let me = self.local_sub_cluster();
        let local = self.group(me);
        if !acts(&*local) {
            return 0;
        }
        let copy = view.copy();
        let at = wall_us();
        let open: Vec<&MoveRow> = copy
            .moves
            .values()
            .filter(|m| {
                m.from == me
                    && !matches!(m.step.as_str(), "done" | "calledOff" | "failed")
                    && !copy.take_backs.contains_key(&m.id)
            })
            .collect();
        if open.is_empty() {
            return 0;
        }
        let here = self.move_groups(&view, &copy, "", me, me).source;
        let Ok(MoveOut::Listed { rows, .. }) = ask(&*here, "", MoveReq::Listed).await else {
            return 0;
        };
        // The rows of what does not serve here, by the moves that they name.
        let mut idle: HashMap<&str, &OwnerRow> = HashMap::new();
        for l in &rows {
            for id in [&l.row.move_id, &l.row.undoes].into_iter().flatten() {
                idle.insert(id.as_str(), &l.row);
            }
        }
        let mut written = 0;
        // Each move whose row has something new to say, and whether its copy
        // stays.
        let mut todo: Vec<(&str, bool)> = Vec::new();
        for m in open {
            if todo.len() == NOTES {
                break;
            }
            let due = past_its_time(m, me, at);
            if let Some(row) = idle.get(m.id.as_str()) {
                let stays = row.state == Some(OwnerState::Moved) && !row.cleaning;
                if due && stays && m.unconfirmed_us.is_none() {
                    todo.push((m.id.as_str(), true));
                }
                continue;
            }
            // Its copy is gone, or it serves.
            let Ok(row) = owner(&*here, &m.tenant, &m.namespace).await else {
                break;
            };
            let by = Some(TakeBackRow::id_of(&m.id));
            let taken = |r: &OwnerRow| r.here(me) == Here::Active && r.move_id == by;
            if let Some(r) = row.filter(taken) {
                written += usize::from(shut_out_again(&view, m, r.version).await);
            } else if due {
                todo.push((m.id.as_str(), false));
            }
        }
        if todo.is_empty() {
            return written;
        }
        let Ok(now) = self.versioned().await else {
            return written;
        };
        for (id, stays) in todo {
            let m = now.copy.moves.get(id).filter(|m| {
                past_its_time(m, me, at)
                    && !(stays && m.unconfirmed_us.is_some())
                    && !now.copy.take_backs.contains_key(id)
            });
            let Some(m) = m else { continue };
            let mut row = m.clone();
            if stays {
                row.unconfirmed_us = Some(at);
            } else {
                step_to(&mut row, "done", at);
                row.unconfirmed_us = None;
            }
            match put_move(&view, &row, now.version(&cat::move_key(id))).await {
                Ok((held, _)) if held == row => {
                    written += 1;
                    if stays {
                        tracing::warn!(target: "rsm", move_id = id, tenant = %m.tenant, namespace = %m.namespace, sub_cluster = m.to, "moves: a copy is kept past its keep time, because the sub-cluster it moved to does not say that it serves the namespace: bring that one back, or, when it is lost for good, take the namespace back with POST /api/v1/cluster/moves/<id>/take-back");
                    }
                }
                // Another node wrote it first: the next look reads it again.
                Ok(_) => {}
                Err(e) => {
                    tracing::debug!(target: "rsm", move_id = id, error = %e, "moves: what became of a kept copy could not be recorded; again at the next look");
                    break;
                }
            }
        }
        written
    }
}
