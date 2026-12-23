//! Acks: which group has the partition of a lease, or of a partition id.
//!
//! An ack names a partition and the lease it was taken with, and no queue, so
//! no catalog says where it goes. Its ids do: a lease names the group that gave
//! it out, and a partition id the group that made the partition
//! ([`crate::namespaces`]). That group is asked first. Nearly always it has the
//! partition, and nothing more is asked.
//!
//! A partition and its leases move with their namespace, and keep their ids.
//! For a while the group they left has a copy, and names the group they went
//! to. Then it deletes the copy, and knows nothing of them: it says so
//! ([`UNKNOWN_PARTITION`]) and has done nothing with the item. So every group
//! is asked, at once, which of them has the partition
//! ([`GroupRouter::locate`]), and the item goes there. Only a partition that no
//! group has is refused. A group that does not answer may have it: then the
//! caller has to send the call again.
//!
//! Until 2026-12-23 the word of the first group was the answer, and a lease
//! without a tag was taken for one of the tenant's home of today. A home moved
//! to another sub-cluster while one of its namespaces stayed: every ack of that
//! namespace went to the home, and was refused for good as soon as the home had
//! deleted the copy it once had of the namespace (Jepsen mv-home-dlq-move:
//! 1,345 acks refused, 3,459 messages never ended).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use futures_util::future::{join_all, BoxFuture};
use futures_util::stream::{FuturesUnordered, StreamExt};

use super::*;
use crate::namespaces::UNKNOWN_PARTITION;
use crate::rsm::facade::real::no_partition;
use crate::rsm::facade::{AckOut, AckReq, Deadline, PartitionAt};

// ---------------------------------------------------------------------------
// What an ack names, and what its refusal says
// ---------------------------------------------------------------------------

/// The partition `v` names, read as its group reads it.
fn pid_of(v: &Value) -> Option<u64> {
    text(v.get("partitionId"))?.parse().ok()
}

fn lease_of(v: &Value) -> Option<&str> {
    v.get("leaseId")
        .and_then(Value::as_str)
        .filter(|l| !l.is_empty())
}

/// The acks of a transaction's body.
fn acks_in(body: &Value) -> impl Iterator<Item = &Value> {
    let ops = body.get("operations").and_then(Value::as_array);
    ops.into_iter()
        .flatten()
        .filter(|op| op.get("type").and_then(Value::as_str) == Some("ack"))
}

/// The leases that a transaction's body names beside its acks.
fn required_leases(body: &Value) -> impl Iterator<Item = &str> {
    let leases = body.get("requiredLeases").and_then(Value::as_array);
    let leases = leases.into_iter().flatten().filter_map(Value::as_str);
    leases.filter(|l| !l.is_empty())
}

/// The lease of a transaction's acks that name none: the one lease its body
/// names, in `requiredLeases` or in another ack. `None` when it names several.
/// The group that runs the transaction reads it the same way (`real/txn.rs`).
pub(super) fn lent_lease(body: &Value) -> Option<&str> {
    let mut leases = required_leases(body).chain(acks_in(body).filter_map(lease_of));
    let first = leases.next()?;
    leases.all(|l| l == first).then_some(first)
}

/// What an ack or a renew is placed by: its lease, and its partition.
type Ids<'v> = (Option<&'v str>, Option<u64>);

fn ids_of(v: &Value) -> Ids<'_> {
    (lease_of(v), pid_of(v))
}

/// How a group of a release before 2026-12-23 says that it does not have a
/// partition: in words only.
const NO_PARTITION: &str = "no partition ";
const NOT_OWNED: &str = " not owned by this tenant";

/// Whether a refusal says that the group does not have the partition
/// ([`UNKNOWN_PARTITION`]): it did nothing, and another group may have it.
fn says_unknown(code: Option<&str>, error: &str) -> bool {
    if let Some(code) = code {
        return code == UNKNOWN_PARTITION;
    }
    // The words of a transaction's refusal begin so.
    let error = error.strip_prefix("QTXN ").unwrap_or(error);
    error.starts_with(NO_PARTITION)
        || (error.starts_with("partition ") && error.contains(NOT_OWNED))
}

/// The `error` and the `code` of a refused item.
fn why_of(v: &Value) -> (String, Option<String>) {
    let of = |k: &str| v.get(k).and_then(Value::as_str).map(str::to_string);
    (of("error").unwrap_or_default(), of("code"))
}

// ---------------------------------------------------------------------------
// Which group an answer names
// ---------------------------------------------------------------------------

impl GroupRouter {
    /// Name group `g` in the headers of the answer to a call that it was given
    /// for `ids` ([`GroupRouter::note`]), unless a client reads another group in
    /// them. A client reads its routing map again when an answer names another
    /// group than it chose. Here the ids chose, and they choose the same the
    /// next time: it would read the map again and again, and learn nothing. So
    /// the group it chose is noted too, and an answer from two names none.
    pub(super) fn note_ids<'v>(
        &self,
        tenant: &str,
        ids: impl IntoIterator<Item = Ids<'v>>,
        g: usize,
    ) {
        let chosen = |(lease, pid): Ids<'v>| {
            let named = match lease {
                Some(l) => namespaces::group_of_lease(l),
                None => pid.and_then(namespaces::group_of_pid),
            };
            // A client takes a lease without a tag for one of the tenant's home.
            named.unwrap_or_else(|| self.default_group(tenant))
        };
        if let Some(other) = ids.into_iter().map(chosen).find(|h| *h != g) {
            self.note(other);
        }
        self.note(g);
    }

    /// [`GroupRouter::note_ids`] for a transaction with body `body`.
    pub(super) fn note_txn(&self, tenant: &str, body: &Value, g: usize) {
        let required = required_leases(body).map(|l| (Some(l), None));
        self.note_ids(tenant, acks_in(body).map(ids_of).chain(required), g);
    }
}

// ---------------------------------------------------------------------------
// Looking for partitions
// ---------------------------------------------------------------------------

/// Where partitions are, by the word of every group.
#[derive(Debug, Default)]
struct Located {
    at: HashMap<u64, usize>,
    /// A partition that is not in `at` may be in a group that did not answer,
    /// or in one that this node does not know yet. Otherwise no group has it.
    unsure: bool,
}

/// One group's word on some partitions: an answer for each.
type Word = (usize, Vec<u64>, Result<Vec<PartitionAt>, RsmError>);

impl GroupRouter {
    /// The group that the ids of `v`, an ack or a position, name: the one that
    /// gave out its lease, else the one that made its partition. `lent`: the
    /// lease of an ack that names none ([`lent_lease`]). `None`: `v` names
    /// neither.
    pub(super) fn group_of_ids(
        &self,
        tenant: &str,
        v: &Value,
        lent: Option<&str>,
    ) -> Option<usize> {
        match lease_of(v).or(lent) {
            Some(l) => Some(self.group_of_lease_id(tenant, l)),
            None => text(v.get("partitionId")).map(|p| self.group_of_pid_text(tenant, &p)),
        }
    }

    /// Ask every group at once which of `pids` it has, until all are found.
    /// `but`: not this group, which has just said that it has none of them.
    async fn locate(&self, ctx: &ReqCtx, pids: &[u64], but: Option<usize>) -> Located {
        let mut found = Located::default();
        let mut left: HashSet<u64> = pids.iter().copied().collect();
        // The other half is for the call itself, to the groups that have them.
        let until = Deadline::after(ctx.deadline.remaining() / 2);
        let mut asks: Vec<(usize, Vec<u64>)> = self
            .group_order(&ctx.tenant)
            .into_iter()
            .filter(|g| Some(*g) != but)
            .map(|g| (g, pids.to_vec()))
            .collect();
        // A partition can arrive in a group right after that group was asked.
        // The group it left names it then, and it is asked once more.
        for _ in 0..2 {
            let mut went: BTreeMap<usize, BTreeSet<u64>> = BTreeMap::new();
            let mut words: FuturesUnordered<_> = std::mem::take(&mut asks)
                .into_iter()
                .map(|(g, pids)| self.word_of(ctx, until, g, pids))
                .collect();
            while !left.is_empty() {
                let Some((g, pids, said)) = words.next().await else {
                    break;
                };
                let said = match said {
                    Ok(said) => said,
                    Err(e) => {
                        tracing::debug!(target: "rsm", group = g, error = %e, "acks: a group did not say which partitions it has");
                        found.unsure = true;
                        continue;
                    }
                };
                for (pid, at) in pids.into_iter().zip(said) {
                    match at {
                        PartitionAt::Here => {
                            left.remove(&pid);
                            found.at.insert(pid, g);
                        }
                        PartitionAt::Elsewhere(h) => {
                            went.entry(h as usize).or_default().insert(pid);
                        }
                        PartitionAt::Unknown => {}
                    }
                }
            }
            for (g, pids) in went {
                let pids: Vec<u64> = pids.into_iter().filter(|p| left.contains(p)).collect();
                // A retired sub-cluster has nothing, and does not answer.
                let retired = self.cluster.as_ref().and_then(|view| view.retired(g));
                if !pids.is_empty() && retired != Some(true) {
                    asks.push((g, pids));
                }
            }
        }
        // Not found: it went on from the group that was asked once more, or this
        // node has just started and may not know every sub-cluster.
        let knows_all = self.cluster.as_ref().is_none_or(|view| view.heard());
        found.unsure = !left.is_empty() && (found.unsure || !asks.is_empty() || !knows_all);
        found
    }

    /// Which of `pids` group `g` has, asked until `until`.
    async fn word_of(&self, ctx: &ReqCtx, until: Deadline, g: usize, pids: Vec<u64>) -> Word {
        let Some(group) = self.group_opt(g) else {
            return (g, pids, Err(lost_its_way()));
        };
        let ctx = ReqCtx {
            deadline: until,
            ..next_ctx(ctx)
        };
        let end = tokio::time::Instant::from_std(until.instant());
        let said = tokio::time::timeout_at(end, group.partitions_at(ctx, pids.clone())).await;
        let said = said.unwrap_or(Err(RsmError::Timeout)).and_then(|said| {
            match said.len() == pids.len() {
                true => Ok(said),
                false => Err(RsmError::Internal(format!(
                    "{} answers for {} partitions",
                    said.len(),
                    pids.len()
                ))),
            }
        });
        (g, pids, said)
    }
}

// ---------------------------------------------------------------------------
// Acks
// ---------------------------------------------------------------------------

/// An ack request, as its items: each is settled on its own.
struct AckCall {
    queue: Option<String>,
    group: String,
    /// What the body of a batch says beside its items.
    head: Map<String, Value>,
    /// A body with no `acknowledgments` is itself the one item.
    batch: bool,
    items: Vec<Value>,
    /// `"answer":"counts"`: how many were settled and how many refused, and
    /// not one row for each.
    counts: bool,
}

impl AckCall {
    /// `None` for a body that is no object.
    fn read(req: &AckReq) -> Option<AckCall> {
        let mut head: Map<String, Value> = serde_json::from_slice(&req.raw).ok()?;
        let counts = head.get("answer").and_then(Value::as_str) == Some("counts");
        let (items, batch) = match head.remove("acknowledgments") {
            Some(Value::Array(items)) if !items.is_empty() => (items, true),
            _ => (vec![Value::Object(std::mem::take(&mut head))], false),
        };
        Some(AckCall {
            queue: req.queue.clone(),
            group: req.group.clone(),
            head,
            batch,
            items,
            counts,
        })
    }

    /// The items `of` as a request of their own, answered by counts or by rows.
    fn part(&self, of: &[usize], counts: bool) -> AckReq {
        let mut body = match &self.items[0] {
            Value::Object(item) if !self.batch => item.clone(),
            _ => self.head.clone(),
        };
        if self.batch {
            let items = of.iter().map(|&i| self.items[i].clone()).collect();
            body.insert("acknowledgments".into(), Value::Array(items));
        }
        if counts {
            body.insert("answer".into(), json!("counts"));
        } else {
            body.remove("answer");
        }
        AckReq {
            queue: self.queue.clone(),
            group: self.group.clone(),
            raw: Value::Object(body).to_string().into_bytes(),
        }
    }

    /// Whether what the one group of the whole call answered is the answer. Its
    /// text is searched, because it nearly always is. It is not when the group
    /// does not have a partition; and in counts the refused items are named for
    /// this router only ([`ReqCtx::push_refusals`]).
    fn stands(&self, body: &str) -> bool {
        if self.counts {
            return body.contains("\"failed\":0,");
        }
        let unknown = [UNKNOWN_PARTITION, NO_PARTITION, NOT_OWNED];
        !body.contains("\"success\":false") || !unknown.iter().any(|s| body.contains(*s))
    }

    /// The answer to the whole call.
    fn answer(&self, came: Came) -> Result<AckOut, RsmError> {
        if let Some(e) = came.again {
            return Err(e);
        }
        if let Some(e) = came.refused.filter(|_| !came.answered) {
            return Err(e);
        }
        let mut fates = came.fates;
        if fates.len() != self.items.len() {
            return Err(RsmError::Internal(format!(
                "an ack of {} items has an answer for {}",
                self.items.len(),
                fates.len()
            )));
        }
        fates.sort_unstable_by_key(|(i, _)| *i);
        let body: Value = if self.counts {
            let refused = || fates.iter().filter_map(|(_, f)| f.refused.as_ref());
            let failed = refused().count();
            json!({
                "count": fates.len(),
                "success": fates.len() - failed,
                "failed": failed,
                "error": refused().next().map(|(why, _)| why),
            })
        } else {
            let rows = fates.into_iter();
            rows.map(|(i, f)| f.into_row(i, &self.items[i])).collect()
        };
        Ok(AckOut {
            body: body.to_string(),
        })
    }
}

/// What became of one item of an ack.
#[derive(Default)]
struct Fate {
    /// Its row in the answer of its group, when that has rows.
    row: Option<Map<String, Value>>,
    /// Why it was refused, and the code of that.
    refused: Option<(String, Option<String>)>,
}

impl Fate {
    fn of_row(row: Value) -> Fate {
        let settled = row.get("success").and_then(Value::as_bool) == Some(true);
        let refused = (!settled).then(|| why_of(&row));
        let row = match row {
            Value::Object(row) => Some(row),
            _ => None,
        };
        Fate { row, refused }
    }

    fn refused(why: String, code: Option<&str>) -> Fate {
        Fate {
            row: None,
            refused: Some((why, code.map(str::to_string))),
        }
    }

    /// No group has the partition of the item. `None`: it names none.
    fn nowhere(pid: Option<u64>) -> Fate {
        match pid {
            Some(pid) => Fate::refused(no_partition(pid), Some(UNKNOWN_PARTITION)),
            None => Fate::refused("partitionId is not a partition id".into(), None),
        }
    }

    /// Whether the group did nothing with the item, because it does not have
    /// its partition.
    fn is_unknown(&self) -> bool {
        let refused = self.refused.as_ref();
        refused.is_some_and(|(why, code)| says_unknown(code.as_deref(), why))
    }

    /// The row of `item`, the call's item `i`, in the answer.
    fn into_row(self, i: usize, item: &Value) -> Value {
        let Fate { row, refused } = self;
        let mut row = row.unwrap_or_else(|| {
            let (why, code) = refused.unwrap_or_default();
            let txn = item.get("transactionId").and_then(Value::as_str);
            let mut row = Map::new();
            row.insert("transactionId".into(), json!(txn.unwrap_or("")));
            row.insert("success".into(), json!(false));
            row.insert("error".into(), json!(why));
            if let Some(code) = code {
                row.insert("code".into(), json!(code));
            }
            for k in ["leaseReleased", "dlq", "noop"] {
                row.insert(k.into(), json!(false));
            }
            row
        });
        row.insert("index".into(), json!(i));
        Value::Object(row)
    }
}

/// What a group answered for the items of a part.
enum Said {
    /// What became of each, in their order.
    Each(Vec<Fate>),
    /// It does not have the partition of some, and does not say of which: a
    /// group of a release before 2026-12-23, asked for counts.
    Counted,
    /// Not the answer to an ack of that many items.
    Unreadable,
}

impl Said {
    fn read(body: &str, n: usize) -> Said {
        match serde_json::from_str::<Value>(body) {
            Ok(Value::Array(rows)) if rows.len() == n => {
                Said::Each(rows.into_iter().map(Fate::of_row).collect())
            }
            Ok(counts @ Value::Object(_)) => Said::read_counts(&counts, n),
            _ => Said::Unreadable,
        }
    }

    fn read_counts(counts: &Value, n: usize) -> Said {
        let number = |k: &str| counts.get(k).and_then(Value::as_u64);
        let (Some(count), Some(failed)) = (number("count"), number("failed")) else {
            return Said::Unreadable;
        };
        let refused = counts.get("refused").and_then(Value::as_array);
        let named = refused.map_or(failed, |r| r.len() as u64);
        if count != n as u64 || failed > count || named != failed {
            return Said::Unreadable;
        }
        let mut fates: Vec<Fate> = std::iter::repeat_with(Fate::default).take(n).collect();
        let Some(refused) = refused else {
            // It says why it refused the first one, and not which items they
            // are: for an answer by counts, any will do.
            let (why, _) = why_of(counts);
            if failed > 0 && says_unknown(None, &why) {
                return Said::Counted;
            }
            for fate in fates.iter_mut().take(failed as usize) {
                *fate = Fate::refused(why.clone(), None);
            }
            return Said::Each(fates);
        };
        for item in refused {
            match item.get("index").and_then(Value::as_u64) {
                Some(i) if i < count => fates[i as usize].refused = Some(why_of(item)),
                _ => return Said::Unreadable,
            }
        }
        Said::Each(fates)
    }
}

/// What became of some items of an ack, wherever they had to go.
#[derive(Default)]
struct Came {
    fates: Vec<(usize, Fate)>,
    /// An error of some items after which a client sends the call again. It is
    /// the answer to the whole call: in the place of an item it would read as
    /// final. What was settled is settled, and answered so the next time.
    again: Option<RsmError>,
    /// A group refused all of its items for good.
    refused: Option<RsmError>,
    /// A group answered item by item.
    answered: bool,
}

impl Came {
    fn add(&mut self, other: Came) {
        self.fates.extend(other.fates);
        self.again = self.again.take().or(other.again);
        self.refused = self.refused.take().or(other.refused);
        self.answered |= other.answered;
    }
}

/// Items by the group they go to, in the order they came.
type Parts = Vec<(usize, Vec<usize>)>;

fn put(parts: &mut Parts, g: usize, item: usize) {
    match parts.iter_mut().find(|(h, _)| *h == g) {
        Some((_, of)) => of.push(item),
        None => parts.push((g, vec![item])),
    }
}

impl GroupRouter {
    /// An ack: each item to the group its ids name, and on from there when its
    /// partition is not there.
    pub(in crate::rsm::facade::groups) async fn ns_ack(
        &self,
        ctx: ReqCtx,
        req: AckReq,
    ) -> Result<AckOut, RsmError> {
        let Some(call) = AckCall::read(&req) else {
            // The tenant's group says what is wrong with it.
            return self.serve(&ctx.tenant).ack(ctx, req).await;
        };
        let ctx = ReqCtx {
            push_refusals: call.counts,
            ..ctx
        };
        let mut parts = Parts::new();
        for (i, item) in call.items.iter().enumerate() {
            let named = self.group_of_ids(&ctx.tenant, item, None);
            let g = named.unwrap_or_else(|| self.default_group(&ctx.tenant));
            put(&mut parts, g, i);
        }
        let mut came = Came::default();
        if parts.len() == 1 {
            // Nearly always: the body goes as it came.
            let (g, of) = parts.remove(0);
            let out = self.group(g).ack(ctx.clone(), req).await;
            let done = match &out {
                Ok(o) => call.stands(&o.body),
                Err(e) => wrong_of_rsm(e).is_none(),
            };
            if done {
                self.note_ids(&ctx.tenant, [ids_of(&call.items[0])], g);
                return out;
            }
            came.add(self.judged(&call, ctx, g, of, 0, out).await);
        } else {
            // Each group gets the caller's request id once, with its first
            // items: a group answers an id it knows from its record.
            let sends = parts
                .into_iter()
                .map(|(g, of)| self.settle(&call, ctx.clone(), g, of, 0));
            for part in join_all(sends).await {
                came.add(part);
            }
        }
        call.answer(came)
    }

    /// Send the items `of` of `call` to group `g`, and on from there to the
    /// groups that have their partitions. `sent`: to how many groups they were
    /// sent before, one after the other.
    fn settle<'a>(
        &'a self,
        call: &'a AckCall,
        ctx: ReqCtx,
        g: usize,
        of: Vec<usize>,
        sent: usize,
    ) -> BoxFuture<'a, Came> {
        Box::pin(async move {
            let out = match self.group_opt(g) {
                Some(group) => {
                    let part = call.part(&of, ctx.push_refusals);
                    group.ack(ctx.clone(), part).await
                }
                // A sub-cluster this node has not learned of yet.
                None => Err(lost_its_way()),
            };
            self.judged(call, ctx, g, of, sent, out).await
        })
    }

    /// What became of the items `of`, which went to group `g` and were answered
    /// `out`: the ones that `g` settled, and the others once they were sent on
    /// ([`GroupRouter::settle`]). A group that is slow holds up its own items
    /// only.
    async fn judged(
        &self,
        call: &AckCall,
        ctx: ReqCtx,
        g: usize,
        of: Vec<usize>,
        sent: usize,
        out: Result<AckOut, RsmError>,
    ) -> Came {
        let mut came = Came::default();
        let mut next = Parts::new();
        // The items to look for, and the group that does not have them.
        let (strays, but): (Vec<usize>, Option<usize>) = match out {
            Ok(out) => match Said::read(&out.body, of.len()) {
                Said::Each(fates) => {
                    came.answered = true;
                    let mut strays = Vec::new();
                    for (i, fate) in of.into_iter().zip(fates) {
                        if fate.is_unknown() {
                            strays.push(i);
                        } else {
                            came.fates.push((i, fate));
                        }
                    }
                    (strays, Some(g))
                }
                Said::Counted if ctx.push_refusals => {
                    // The same items again, answered by rows. The ones it
                    // settled are answered as settled.
                    let ctx = ReqCtx {
                        push_refusals: false,
                        ..next_ctx(&ctx)
                    };
                    return self.settle(call, ctx, g, of, sent).await;
                }
                Said::Counted | Said::Unreadable => {
                    let n = of.len();
                    came.again = Some(RsmError::Internal(format!(
                        "raft group {g} did not answer an ack of {n} items as an ack"
                    )));
                    return came;
                }
            },
            Err(e) => match wrong_of_rsm(&e) {
                // The group refused all of it, for one partition that moved,
                // and says where to. Nearly always all of them moved.
                Some(w) if w.placed && sent == 0 => {
                    next.push((w.group, of));
                    (Vec::new(), None)
                }
                Some(_) => (of, None),
                None => {
                    let ids = of.first().map(|i| ids_of(&call.items[*i]));
                    self.note_ids(&ctx.tenant, ids, g);
                    if e.retried_by_clients() {
                        came.again = Some(e);
                        return came;
                    }
                    let why = e.to_string();
                    let refused = |i| (i, Fate::refused(why.clone(), None));
                    came.fates = of.into_iter().map(refused).collect();
                    came.refused = Some(e);
                    return came;
                }
            },
        };
        if !strays.is_empty() {
            let pid = |i: usize| pid_of(&call.items[i]);
            let pids: BTreeSet<u64> = strays.iter().filter_map(|&i| pid(i)).collect();
            let pids: Vec<u64> = pids.into_iter().collect();
            let found = self.locate(&ctx, &pids, but).await;
            for i in strays {
                let p = pid(i);
                match p.and_then(|p| found.at.get(&p)) {
                    Some(h) => put(&mut next, *h, i),
                    None if p.is_some() && found.unsure => came.again = Some(lost_its_way()),
                    None => came.fates.push((i, Fate::nowhere(p))),
                }
            }
        }
        if let Some((i, _)) = came.fates.first() {
            self.note_ids(&ctx.tenant, [ids_of(&call.items[*i])], g);
        }
        if next.is_empty() {
            return came;
        }
        if sent + 1 == REROUTES {
            came.again = Some(lost_its_way());
            return came;
        }
        if sent > 0 {
            tokio::time::sleep(REROUTE_PAUSE * sent as u32).await;
        }
        // A request id of its own for each: the group may have had other items
        // of this call under the caller's, and would answer with what became of
        // those.
        let sends = next
            .into_iter()
            .map(|(g, of)| self.settle(call, next_ctx(&ctx), g, of, sent + 1));
        for part in join_all(sends).await {
            came.add(part);
        }
        came
    }
}

// ---------------------------------------------------------------------------
// The acks of a transaction, whole or in the parts of a step
// ---------------------------------------------------------------------------

/// Where the partitions that a transaction acknowledges are, by the word of the
/// groups that refused it: this goes before what their ids say.
#[derive(Debug, Default)]
pub(super) struct Places {
    at: HashMap<u64, usize>,
    /// The groups that refusals named were taken at their word once.
    followed: bool,
}

impl Places {
    /// The group of the partition that `v` names, when it was looked for.
    pub(super) fn of(&self, v: &Value) -> Option<usize> {
        if self.at.is_empty() {
            return None;
        }
        self.at.get(&pid_of(v)?).copied()
    }
}

/// Why a group did not take a transaction, or its part of a step: it does not
/// have what that names.
pub(super) enum Stray {
    /// It names the group that has it, or the one with the catalog.
    Wrong(WrongGroup),
    /// It does not have a partition that is acknowledged, and cannot tell
    /// where that is.
    Unknown,
}

impl Stray {
    /// What a refusal says, by its code and its words.
    pub(super) fn of(code: Option<&str>, error: &str) -> Option<Stray> {
        match WrongGroup::parse(error) {
            Some(w) => Some(Stray::Wrong(w)),
            None => says_unknown(code, error).then_some(Stray::Unknown),
        }
    }

    /// What the answer to a whole transaction says. One that was refused is
    /// answered with its refusal in the body: a rollback (200, `success:
    /// false`) or a refused body (4xx). Either way nothing of it was written
    /// there. Until 2026-12-20 only a 4xx was sent on, and a transaction that
    /// reached a group its namespace had left was rolled back with
    /// `wrong_group` instead.
    pub(super) fn of_answer(out: &Result<TxnOut, RsmError>) -> Option<Stray> {
        match out {
            Err(e) => wrong_of_rsm(e).map(Stray::Wrong),
            Ok(o) if o.committed => None,
            Ok(o) => {
                let body: Value = serde_json::from_str(&o.body).unwrap_or_default();
                let (error, code) = why_of(&body);
                let stray = Stray::of(code.as_deref(), &error);
                // A refused rider says it in another place of the body.
                stray.or_else(|| WrongGroup::parse(&o.body).map(Stray::Wrong))
            }
        }
    }
}

impl GroupRouter {
    /// Groups refused a transaction with body `body`, or their parts of it, for
    /// what they do not have: learn where it is. The answer is the catalog to
    /// go by the next time, and `places` says where the acknowledged partitions
    /// are. `None`: no group has one of them, so the refusal stands.
    pub(super) async fn place_again(
        &self,
        ctx: &ReqCtx,
        body: &Value,
        places: &mut Places,
        strays: &[(usize, Stray)],
    ) -> Result<Option<Arc<Catalog>>, RsmError> {
        let mut cat = self.catalog(ctx).await;
        let mut named: HashMap<usize, usize> = HashMap::new();
        for (g, stray) in strays {
            let Stray::Wrong(w) = stray else {
                continue;
            };
            cat = self.learn(ctx, w).await;
            if w.placed {
                if self.group_opt(w.group).is_none() {
                    // A sub-cluster this node has not learned of yet.
                    return Err(lost_its_way());
                }
                named.insert(*g, w.group);
            }
        }
        let lent = lent_lease(body);
        let went = |op: &Value| {
            let g = places.of(op);
            g.or_else(|| self.group_of_ids(&ctx.tenant, op, lent))
        };
        let acked: Vec<(u64, Option<usize>)> = acks_in(body)
            .filter_map(|op| Some((pid_of(op)?, went(op))))
            .collect();
        if named.len() == strays.len() && !places.followed {
            // Every group that refused names another one. Nearly always that is
            // where the partitions it was sent went.
            places.followed = true;
            for (pid, g) in acked {
                if let Some(to) = g.and_then(|g| named.get(&g)) {
                    places.at.insert(pid, *to);
                }
            }
            return Ok(Some(cat));
        }
        let pids: BTreeSet<u64> = acked.into_iter().map(|(pid, _)| pid).collect();
        let pids: Vec<u64> = pids.into_iter().collect();
        let found = self.locate(ctx, &pids, None).await;
        if found.unsure {
            return Err(lost_its_way());
        }
        // One that no group has: a refusal for that is the answer, and one for
        // something else, which has just been learned, is not.
        let all = !pids.is_empty() && found.at.len() == pids.len();
        let learned = strays.iter().any(|(_, s)| matches!(s, Stray::Wrong(_)));
        places.at = found.at;
        Ok((all || learned).then_some(cat))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::rsm::facade::{
        DepthOut, DepthReq, DlqHeadOut, DlqHeadReq, NotReady, PendingReq, PopDiscoverReq, PopOut,
        PopPinnedReq, PopReq, RaftHealth,
    };

    const TENANT: &str = "acme";
    const LEASE: &str = "0193b1c2-7f3a-7c11-9a2b-3c4d5e6f7a8b";

    /// A group as the router sees it.
    #[derive(Default)]
    struct Group {
        /// The partitions it has.
        has: HashSet<u64>,
        /// The partitions that left it, each with the group it went to: it has
        /// a copy of them, and refuses a whole call that names one.
        left: HashMap<u64, usize>,
        /// It has no leader now.
        silent: AtomicBool,
        /// It is of a release before 2026-12-23: it says in words only that it
        /// does not have a partition, and cannot be asked whether it has one.
        old: bool,
        /// Its answer to each request id: the same id gets the same answer
        /// again, and nothing is done.
        answers: Mutex<HashMap<[u8; 16], String>>,
        /// The acks it took, by their transaction ids.
        took: Mutex<Vec<String>>,
        /// How often it was asked whether it has partitions.
        looks: AtomicU64,
    }

    impl Group {
        fn with(has: &[u64]) -> Group {
            Group {
                has: has.iter().copied().collect(),
                ..Group::default()
            }
        }

        fn took(&self) -> Vec<String> {
            self.took.lock().unwrap().clone()
        }

        fn looks(&self) -> u64 {
            self.looks.load(Ordering::Relaxed)
        }

        fn available(&self) -> Result<(), RsmError> {
            match self.silent.load(Ordering::Relaxed) {
                true => Err(RsmError::NoLeader),
                false => Ok(()),
            }
        }

        /// The row of `item`, the item `i` of an ack.
        fn row(&self, i: usize, item: &Value) -> Value {
            let pid = pid_of(item).expect("a partition id");
            let txn = item["transactionId"].as_str().expect("a transaction id");
            let mut row = json!({
                "index": i,
                "transactionId": txn,
                "success": true,
                "error": null,
                "leaseReleased": true,
                "dlq": false,
                "noop": false,
            });
            if self.has.contains(&pid) {
                self.took.lock().unwrap().push(txn.to_string());
            } else {
                row["success"] = json!(false);
                row["error"] = json!(no_partition(pid));
                if !self.old {
                    row["code"] = json!(UNKNOWN_PARTITION);
                }
            }
            row
        }
    }

    #[async_trait::async_trait]
    impl Rsm for Group {
        async fn ack(&self, ctx: ReqCtx, req: AckReq) -> Result<AckOut, RsmError> {
            self.available()?;
            let known = self.answers.lock().unwrap().get(&ctx.request_id).cloned();
            if let Some(body) = known {
                return Ok(AckOut { body });
            }
            let body: Value = serde_json::from_slice(&req.raw).expect("a body");
            let items = match body["acknowledgments"].as_array() {
                Some(items) => items.clone(),
                None => vec![body.clone()],
            };
            let to = |item: &Value| self.left.get(&pid_of(item).expect("a partition id"));
            if let Some(group) = items.iter().find_map(to) {
                let w = WrongGroup {
                    group: *group,
                    namespace: None,
                    queue: Some("orders".into()),
                    placed: true,
                    version: Some(1),
                };
                return Err(RsmError::Rejected {
                    code: namespaces::WRONG_GROUP.into(),
                    message: w.message(),
                });
            }
            let rows: Vec<Value> = items
                .iter()
                .enumerate()
                .map(|(i, item)| self.row(i, item))
                .collect();
            let answer = if body["answer"] == "counts" {
                let refused: Vec<&Value> = rows.iter().filter(|r| r["success"] == false).collect();
                let mut counts = json!({
                    "count": rows.len(),
                    "success": rows.len() - refused.len(),
                    "failed": refused.len(),
                    "error": refused.first().map(|r| &r["error"]),
                });
                if ctx.push_refusals && !self.old && !refused.is_empty() {
                    counts["refused"] = json!(refused);
                }
                counts
            } else {
                Value::Array(rows)
            };
            let body = answer.to_string();
            let mut answers = self.answers.lock().unwrap();
            answers.insert(ctx.request_id, body.clone());
            Ok(AckOut { body })
        }
        async fn transaction(&self, _: ReqCtx, req: TxnReq) -> Result<TxnOut, RsmError> {
            self.available()?;
            let body: Value = serde_json::from_slice(&req.raw).expect("a body");
            let missing = acks_in(&body)
                .filter_map(pid_of)
                .find(|p| !self.has.contains(p));
            let answer = match missing {
                Some(pid) => {
                    let why = no_partition(pid);
                    let mut refusal = json!({
                        "success": false,
                        "reason": "rejected_ack",
                        "error": format!("QTXN {why}; the transaction rolled back"),
                    });
                    if !self.old {
                        refusal["code"] = json!(UNKNOWN_PARTITION);
                    }
                    refusal
                }
                None => {
                    for (i, op) in acks_in(&body).enumerate() {
                        self.row(i, op);
                    }
                    json!({"success": true})
                }
            };
            Ok(TxnOut {
                status: 200,
                committed: missing.is_none(),
                body: answer.to_string(),
            })
        }
        async fn partitions_at(
            &self,
            _: ReqCtx,
            pids: Vec<u64>,
        ) -> Result<Vec<PartitionAt>, RsmError> {
            self.looks.fetch_add(1, Ordering::Relaxed);
            self.available()?;
            if self.old {
                return Err(RsmError::Retry { leader_hint: None });
            }
            let at = |pid: &u64| match self.left.get(pid) {
                Some(g) => PartitionAt::Elsewhere(*g as u32),
                None if self.has.contains(pid) => PartitionAt::Here,
                None => PartitionAt::Unknown,
            };
            Ok(pids.iter().map(at).collect())
        }
        fn health(&self) -> RaftHealth {
            NotReady::new().health()
        }
        async fn push(&self, _: ReqCtx, _: PushReq) -> Result<PushOut, RsmError> {
            Err(RsmError::Unsupported)
        }
        async fn pop_wildcard(&self, _: ReqCtx, _: PopReq) -> Result<PopOut, RsmError> {
            Err(RsmError::Unsupported)
        }
        async fn pop_pinned(&self, _: ReqCtx, _: PopPinnedReq) -> Result<PopOut, RsmError> {
            Err(RsmError::Unsupported)
        }
        async fn pop_discover(&self, _: ReqCtx, _: PopDiscoverReq) -> Result<PopOut, RsmError> {
            Err(RsmError::Unsupported)
        }
        async fn renew(&self, _: ReqCtx, _: RenewReq) -> Result<RenewOut, RsmError> {
            Err(RsmError::Unsupported)
        }
        async fn dlq_head(&self, _: ReqCtx, _: DlqHeadReq) -> Result<DlqHeadOut, RsmError> {
            Err(RsmError::Unsupported)
        }
        async fn has_pending(&self, _: ReqCtx, _: PendingReq) -> Result<bool, RsmError> {
            Err(RsmError::Unsupported)
        }
        async fn depth(&self, _: ReqCtx, _: DepthReq) -> Result<DepthOut, RsmError> {
            Err(RsmError::Unsupported)
        }
    }

    /// A router over `groups`: the first is the tenants' own, the others are
    /// sub-clusters.
    fn router(groups: &[Arc<Group>]) -> GroupRouter {
        let groups = groups.iter().map(|g| g.clone() as Arc<dyn Rsm>).collect();
        GroupRouter::with_namespaces(groups, 1, HashMap::new())
    }

    /// The tenant's home lives in group `g` now.
    fn home_moved(r: &GroupRouter, g: usize) {
        let home = WrongGroup {
            group: g,
            namespace: Some(String::new()),
            queue: None,
            placed: true,
            version: Some(5),
        };
        r.catalogs.learn(TENANT, &home);
        assert_eq!(r.default_group(TENANT), g);
    }

    fn ctx() -> ReqCtx {
        ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(5)))
    }

    /// The partition `n` of the ones that group `g` made.
    fn made_in(g: usize, n: u64) -> u64 {
        namespaces::pid_floor(g) + n
    }

    /// An ack of message `txn` in partition `pid`, taken from group `g`.
    fn ack(txn: &str, pid: u64, g: usize) -> Value {
        json!({
            "type": "ack",
            "transactionId": txn,
            "partitionId": pid.to_string(),
            "leaseId": namespaces::tag_lease(g, LEASE),
            "status": "completed",
        })
    }

    /// How an ack is written, and how it is answered.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Form {
        /// The body is the one ack.
        Alone,
        Batch,
        Counts,
    }

    /// Send `items` in one ack, and say of each whether it was settled, with
    /// the reason of the first that was not.
    async fn send(
        r: &GroupRouter,
        form: Form,
        items: &[Value],
    ) -> Result<(usize, usize, Option<String>), RsmError> {
        let body = match form {
            Form::Alone => items[0].clone(),
            Form::Batch => json!({"acknowledgments": items}),
            Form::Counts => json!({"acknowledgments": items, "answer": "counts"}),
        };
        let req = AckReq {
            queue: None,
            group: "workers".into(),
            raw: body.to_string().into_bytes(),
        };
        let out = r.ns_ack(ctx(), req).await?;
        let answer: Value = serde_json::from_str(&out.body).expect("json");
        if form == Form::Counts {
            // What only a router asks for stays between the router and a group.
            assert!(answer.get("refused").is_none(), "{answer}");
            let n = |k: &str| answer[k].as_u64().expect("a number") as usize;
            assert_eq!(n("count"), items.len(), "{answer}");
            let error = answer["error"].as_str().map(str::to_string);
            return Ok((n("success"), n("failed"), error));
        }
        let rows = answer.as_array().expect("rows");
        assert_eq!(rows.len(), items.len(), "{answer}");
        for (i, (row, item)) in rows.iter().zip(items).enumerate() {
            assert_eq!(row["index"], i, "{answer}");
            assert_eq!(row["transactionId"], item["transactionId"], "{answer}");
        }
        let settled = rows.iter().filter(|r| r["success"] == true).count();
        let refused = rows.iter().find(|r| r["success"] == false);
        if let Some(r) = refused {
            assert_eq!(r["code"], UNKNOWN_PARTITION, "{answer}");
        }
        let error = refused.map(|r| r["error"].as_str().expect("a reason").to_string());
        Ok((settled, rows.len() - settled, error))
    }

    const FORMS: [Form; 3] = [Form::Alone, Form::Batch, Form::Counts];

    /// A lease without a tag is of the group that the tenant's name places it
    /// in, wherever its home lives now. Until 2026-12-23 it was taken for one
    /// of the home of today.
    #[test]
    fn a_lease_without_a_tag_is_of_the_tenants_own_group_wherever_its_home_is() {
        let group = || Arc::new(Group::default());
        let r = router(&[group(), group(), group()]);
        home_moved(&r, 2);
        assert_eq!(r.group_of_lease_id(TENANT, LEASE), 0);
        let tagged = |g| namespaces::tag_lease(g, LEASE);
        assert_eq!(r.group_of_lease_id(TENANT, &tagged(1)), 1);
        // A group that is not there gave out nothing: the home says so.
        assert_eq!(r.group_of_lease_id(TENANT, &tagged(7)), 2);
        // An id below every range: the home took its partitions along.
        assert_eq!(r.group_of_pid_text(TENANT, "3"), 2);

        // Three groups of tenants, and this tenant pinned to one of them.
        let groups = (0..5).map(|_| group() as Arc<dyn Rsm>).collect();
        let pins = HashMap::from([(TENANT.to_string(), 1)]);
        let r = GroupRouter::with_namespaces(groups, 3, pins);
        home_moved(&r, 4);
        assert_eq!(r.group_of_lease_id(TENANT, LEASE), 1);
    }

    /// The lease of a transaction's acks that name none.
    #[test]
    fn a_transaction_lends_the_one_lease_it_names() {
        let one = |leases: Value, own: &str| {
            let ack = json!({"type": "ack", "leaseId": own});
            let push = json!({"type": "push", "leaseId": "of-another-message"});
            let body = json!({"operations": [push, ack], "requiredLeases": leases});
            lent_lease(&body).map(str::to_string)
        };
        assert_eq!(one(json!(["a"]), "").as_deref(), Some("a"));
        assert_eq!(one(json!(["a", "", "a"]), "a").as_deref(), Some("a"));
        assert_eq!(one(json!([]), "a").as_deref(), Some("a"));
        assert_eq!(one(json!(["a"]), "b"), None);
        assert_eq!(one(json!(["a", "b"]), ""), None);
        assert_eq!(one(Value::Null, ""), None);
    }

    /// A partition whose ids name a group that knows nothing of it any more:
    /// its namespace left, and the copy is deleted. The ack goes to the group
    /// that has the partition, in every form. Until 2026-12-23 it was refused
    /// for good.
    #[tokio::test]
    async fn an_ack_goes_on_to_the_group_that_has_its_partition() {
        for form in FORMS {
            let p = made_in(1, 7);
            let groups = [Group::with(&[p]), Group::default(), Group::default()].map(Arc::new);
            let r = router(&groups);
            let out = send(&r, form, &[ack("a", p, 1)]).await.expect("an answer");
            assert_eq!(out, (1, 0, None), "{form:?}");
            assert_eq!(groups[0].took(), ["a"], "{form:?}");
        }
    }

    /// The first group has the partition: no other is asked for anything.
    #[tokio::test]
    async fn a_group_that_has_the_partition_is_the_only_one_asked() {
        for form in FORMS {
            let p = made_in(1, 7);
            let groups = [Group::default(), Group::with(&[p]), Group::default()].map(Arc::new);
            let r = router(&groups);
            let out = send(&r, form, &[ack("a", p, 1)]).await.expect("an answer");
            assert_eq!(out, (1, 0, None), "{form:?}");
            let looks: u64 = groups.iter().map(|g| g.looks()).sum();
            assert_eq!(looks, 0, "{form:?}");
        }
    }

    /// Group 0 gets its own items first, and then the ones that group 1 did not
    /// know: another request, with an id of its own. Under one id the second
    /// would be answered as the first was, and its acks would read as done.
    #[tokio::test]
    async fn the_items_sent_on_are_a_request_of_their_own() {
        for form in [Form::Batch, Form::Counts] {
            let (p, q) = (made_in(0, 3), made_in(1, 7));
            let groups = [Group::with(&[p, q]), Group::default()].map(Arc::new);
            let r = router(&groups);
            let items = [ack("a", p, 0), ack("b", q, 1)];
            let out = send(&r, form, &items).await.expect("an answer");
            assert_eq!(out, (2, 0, None), "{form:?}");
            assert_eq!(groups[0].took(), ["a", "b"], "{form:?}");
        }
    }

    /// Two namespaces in one batch, and one of them moved. The group they were
    /// in refuses the batch whole for the one that moved, and names its new
    /// group. Each item is settled where its partition is, once. Until
    /// 2026-12-23 the whole batch followed the one that moved, and the acks of
    /// the other were refused there.
    #[tokio::test]
    async fn a_namespace_that_moved_does_not_take_the_acks_of_another_along() {
        for form in [Form::Batch, Form::Counts] {
            let (p, q) = (made_in(1, 7), made_in(1, 8));
            let mut from = Group::with(&[q]);
            from.left.insert(p, 0);
            let groups = [Group::with(&[p]), from, Group::default()].map(Arc::new);
            let r = router(&groups);
            let items = [ack("a", p, 1), ack("b", q, 1), ack("c", p, 1)];
            let out = send(&r, form, &items).await.expect("an answer");
            assert_eq!(out, (3, 0, None), "{form:?}");
            assert_eq!(groups[0].took(), ["a", "c"], "{form:?}");
            assert_eq!(groups[1].took(), ["b"], "{form:?}");
        }
    }

    /// A partition that no group has is refused, once every group said so; the
    /// other items of the batch are settled.
    #[tokio::test]
    async fn a_partition_that_no_group_has_is_refused() {
        for form in FORMS {
            let (p, gone) = (made_in(1, 7), made_in(1, 9));
            let groups = [Group::default(), Group::with(&[p]), Group::default()].map(Arc::new);
            let r = router(&groups);
            let mut items = vec![ack("a", gone, 1)];
            if form != Form::Alone {
                items.push(ack("b", p, 1));
            }
            let out = send(&r, form, &items).await.expect("an answer");
            let want = (items.len() - 1, 1, Some(no_partition(gone)));
            assert_eq!(out, want, "{form:?}");
            // Group 1 has said it already.
            let looks: Vec<u64> = groups.iter().map(|g| g.looks()).collect();
            assert_eq!(looks, [1, 0, 1], "{form:?}");
        }
    }

    /// A group with no leader may have the partition: the caller sends the ack
    /// again, and it is taken once the group has a leader. Items that were
    /// settled the first time do no harm.
    #[tokio::test]
    async fn a_group_that_does_not_answer_may_have_the_partition() {
        for form in FORMS {
            let (p, q) = (made_in(1, 7), made_in(1, 8));
            let groups = [Group::default(), Group::with(&[q]), Group::with(&[p])].map(Arc::new);
            groups[2].silent.store(true, Ordering::Relaxed);
            let r = router(&groups);
            let mut items = vec![ack("a", p, 1)];
            if form != Form::Alone {
                items.push(ack("b", q, 1));
            }
            let out = send(&r, form, &items).await;
            assert!(
                matches!(out, Err(RsmError::Retry { .. })),
                "{form:?} {out:?}"
            );
            // One that another group has does not wait for it.
            let found = send(&r, form, &[ack("c", q, 0)]).await;
            assert_eq!(found.expect("an answer"), (1, 0, None), "{form:?}");

            groups[2].silent.store(false, Ordering::Relaxed);
            let out = send(&r, form, &items).await.expect("an answer");
            assert_eq!(out, (items.len(), 0, None), "{form:?}");
            assert_eq!(groups[2].took(), ["a"], "{form:?}");
        }
    }

    /// During an upgrade a group of an older release says in words that it does
    /// not have a partition, and in counts not of which items.
    #[tokio::test]
    async fn an_older_group_says_it_in_words() {
        for form in FORMS {
            let (p, q) = (made_in(1, 7), made_in(1, 8));
            let mut old = Group::with(&[q]);
            old.old = true;
            let groups = [Group::with(&[p]), old].map(Arc::new);
            let r = router(&groups);
            let mut items = vec![ack("a", p, 1)];
            if form != Form::Alone {
                items.push(ack("b", q, 1));
            }
            let out = send(&r, form, &items).await.expect("an answer");
            assert_eq!(out, (items.len(), 0, None), "{form:?}");
            assert_eq!(groups[0].took(), ["a"], "{form:?}");
        }
        // Refused for another reason, it is not asked twice.
        let counts = r#"{"count":3,"success":2,"failed":1,"error":"invalid or expired lease"}"#;
        let Said::Each(fates) = Said::read(counts, 3) else {
            panic!("the refusal is the answer");
        };
        assert_eq!(fates.iter().filter(|f| f.refused.is_some()).count(), 1);
        // And an answer that is none is no success.
        for broken in [
            "",
            "[]",
            r#"{"count":2,"success":2,"failed":0,"error":null}"#,
        ] {
            assert!(
                matches!(Said::read(broken, 3), Said::Unreadable),
                "{broken}"
            );
        }
    }

    /// A client sends an ack to the group that it reads in the ids, and reads
    /// its routing map again when the answer names another one. An answer that
    /// would make it do so after each such ack names none.
    #[tokio::test]
    async fn an_answer_names_no_group_that_the_ids_do_not_name_to_a_client() {
        let (p, q) = (made_in(1, 7), made_in(1, 8));
        let groups = [Group::with(&[p]), Group::with(&[q]), Group::default()].map(Arc::new);
        let r = router(&groups);
        let named = |items: Vec<Value>| {
            let r = &r;
            async move {
                let sent = send(r, Form::Batch, &items);
                let (out, named) = crate::rsm::facade::groups::served::scope(sent).await;
                assert_eq!(out.expect("an answer"), (items.len(), 0, None));
                named.map(|(g, _)| g)
            }
        };
        assert_eq!(named(vec![ack("a", q, 1)]).await, Some(1));
        // Sent on from there.
        assert_eq!(named(vec![ack("b", p, 1)]).await, None);
        // Two groups settled it.
        assert_eq!(named(vec![ack("c", q, 1), ack("d", p, 0)]).await, None);
        // To a client, a lease without a tag is one of the home of today.
        assert_eq!(named(vec![ack("e", p, 0)]).await, Some(0));
        home_moved(&r, 2);
        assert_eq!(named(vec![ack("f", p, 0)]).await, None);
        assert_eq!(named(vec![ack("g", p, 0), ack("h", q, 1)]).await, None);
        assert_eq!(groups[0].took(), ["b", "d", "e", "f", "g"]);
    }

    /// The acks of a transaction are looked for as an ack's are. A lease in
    /// `requiredLeases` says where the acks that name none were taken. Until
    /// 2026-12-23 the transaction was rolled back for good.
    #[tokio::test]
    async fn a_transaction_goes_on_to_the_group_that_has_its_partitions() {
        let transact = |r: GroupRouter, body: Value| async move {
            let raw = body.to_string().into_bytes();
            let out = r.ns_transaction(ctx(), TxnReq { raw }).await;
            let out = out.expect("an answer");
            let body: Value = serde_json::from_str(&out.body).expect("json");
            (out.committed, body)
        };
        let p = made_in(1, 7);
        for old in [false, true] {
            let left = Group {
                old,
                ..Group::default()
            };
            let groups = [Group::with(&[p]), left].map(Arc::new);
            let body = json!({"operations": [ack("a", p, 1)]});
            let (committed, body) = transact(router(&groups), body).await;
            assert!(committed, "{body}");
            assert_eq!(groups[0].took(), ["a"]);
        }

        // Taken from group 0, by the lease that the body names beside the ack.
        let groups = [Group::with(&[p]), Group::default()].map(Arc::new);
        let mut op = ack("a", p, 0);
        op["leaseId"] = Value::Null;
        let body = json!({"operations": [op], "requiredLeases": [LEASE]});
        let (committed, body) = transact(router(&groups), body).await;
        assert!(committed, "{body}");
        assert_eq!(groups.iter().map(|g| g.looks()).sum::<u64>(), 0);

        // In no group: the refusal is the answer.
        let groups = [Group::default(), Group::default()].map(Arc::new);
        let body = json!({"operations": [ack("a", p, 1)]});
        let (committed, body) = transact(router(&groups), body).await;
        assert!(!committed, "{body}");
        assert_eq!(body["code"], UNKNOWN_PARTITION, "{body}");
    }
}
