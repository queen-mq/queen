//! Steps across namespaces in the planner (PLAN_NAMESPACES.md phase 3).
//!
//! A transaction whose objects live in several raft groups is one STEP: the
//! group router cuts it into one part per group (that group's pushes, KV ops
//! and timers) and runs it in three moves.
//!
//! 1. **Prepare**, in every group of the step ([`Planner::plan_cross_prepare`]):
//!    one planned record that judges the part as finishing it now would — a
//!    dry run of the whole part, then taken back — and, when it would
//!    commit, writes the part (`p/<step>`) and a HOLD on every KV key the
//!    part writes or checks (`h/<kv ns>/<key>`), plus a line in the index of
//!    prepared steps the router's resolver reads. From that record on, a
//!    command of any other step or of no step that writes or checks a held
//!    key waits (refused `unavailable`, which the facade retries), so what
//!    the dry run saw stays true. A key held by another step is a NO: steps
//!    never wait on each other, so they cannot deadlock.
//! 2. **Decide**, once, in the step's DECISION GROUP: one of the groups it
//!    prepares in, picked by the router from the step id's hash
//!    (`nsroute::step_decider`; the lowest until 12-20, and before 12-17 the
//!    tenant's default group) and recorded by every part (`p/<step>`), so
//!    the router and every resolver name the same one
//!    ([`Planner::plan_cross_decide`]): `d/<step>` → commit when every group voted yes, abort
//!    otherwise. The first decision written is the decision: the router's
//!    commit and a resolver's abort after the step's deadline cannot both
//!    win. This is the one place a step is decided, so no group decides
//!    alone and none waits forever on another.
//! 3. **Finish**, in every group that prepared ([`Planner::plan_cross_finish`]):
//!    on commit, the part planned for real, its KV conditions judged as of its
//!    prepare (its held keys did not change: the same verdicts) and duplicates
//!    accepted (the other groups committed: this one must too); on abort,
//!    nothing of it. Either way its holds, its part and its index line go, and
//!    `f/<step>` says it finished, so a prepare or a finish sent again changes
//!    nothing.
//!
//! A part's acks and positions (its CONSUMPTION half) are the consumption
//! engine's, which serves them from the leader's memory: the leader's intake
//! validates and reserves them under the step's id before the prepare is
//! planned (`crate::rsm::facade::intake`), as it does a transaction's, and
//! the rows they write ride in the prepared part ([`Consumption`]). The
//! prepare also PINS every cursor it reserved (`a/<pid>/<group>` in the
//! steps' index tenant), so a leader that begins to lead before the finish
//! holds them for the step too (`crate::rsm::consume::steps`). The finish
//! writes the rows the prepare computed, never computes them again: the
//! engine of a new leader would find the leases they release already gone.
//!
//! A step's part does not forget a position (a cursor deleted) nor set one
//! on a partition that does not exist yet (the planner creates those, in the
//! entry that writes the position): both are refused.

use base64::Engine as _;

use std::collections::BTreeSet;

use crate::namespaces::{self, CATALOG_KV_NS, CROSS_INDEX_TENANT, CROSS_KV_NS};
use crate::rsm::effect::Effect;
use crate::rsm::entry::{AckOutcome, KvPrecondition, Outcome};
use crate::rsm::owner::{self, NsKey};
use crate::rsm::store::{Reads, TypedReads};

use super::kv::{KvExpiry, KvOp};
use super::txn::TxnCommand;
use super::{NoCause, Overlay, Plan, Planned, Planner, Refusal};

/// The refusal that is a prepare's permanent NO: the part would not commit on
/// a retry either (a lost KV precondition, a part above the size cap, or a
/// rejected op). The code is the vote's, between nodes. What a client reads is
/// its cause ([`NoCause`]).
pub const VOTE_NO: &str = "cross_vote_no";

/// The refusal that is a prepare's transient NO: another step or transaction
/// held a key, partition or cursor this part needs, the step's deadline passed
/// before this part was prepared, or a namespace moved (`wrong_group`). The
/// step is rolled back and the caller may send the same commit again.
pub const VOTE_BUSY: &str = "cross_vote_busy";

/// The refusal of a finish that commits a step whose part here was let go.
pub const SPLIT: &str = "cross_step_split";

/// The refusal of a part a step across groups cannot carry yet.
pub const UNSUPPORTED: &str = "cross_step_unsupported";

/// The cause of the NO of a part above `QUEEN_CROSS_STEP_PART_MAX_BYTES`.
pub const TOO_LARGE: &str = "cross_step_too_large";

/// The NO of a part that met refusal `r`.
fn vote_no(r: Refusal) -> Refusal {
    let mut no = Refusal::client(VOTE_NO, format!("{}: {}", r.code, r.message));
    no.cause = Some(Box::new(NoCause::Refused {
        code: r.code,
        message: r.message,
    }));
    no
}

/// The NO of a part whose `required` condition `f` does not hold.
fn vote_lost(f: KvPrecondition) -> Refusal {
    let mut no = Refusal::client(
        VOTE_NO,
        "kv_precondition: a required KV precondition does not hold",
    );
    no.cause = Some(Box::new(NoCause::Lost(f)));
    no
}

/// A part refused for good as it is: busy when its namespace moved (the router
/// makes the step again where it lives now), and a NO for anything else.
fn refused_part(r: Refusal) -> Planned {
    if r.code == namespaces::WRONG_GROUP {
        return Err(Refusal::client(
            VOTE_BUSY,
            format!("{}: {}", r.code, r.message),
        ));
    }
    Ok(Plan::Refused(vote_no(r)))
}

/// How long a decision and a finished mark are kept: far past any step's
/// deadline, so a prepare or a finish sent again still finds them.
const KEEP_SECONDS: i64 = 7 * 24 * 3600;

/// A prepared part's consumption half, as the leader's engine computed it at
/// the prepare: the rows its acks and positions write (cursor rows, dead
/// letters, a first position's group registration) and its acks' results.
/// Kept in the part (`p/<step>`, base64 of postcard) and written by its
/// finish as it is.
#[derive(serde::Serialize, serde::Deserialize, Default, Debug, PartialEq, Eq)]
pub(crate) struct Consumption {
    pub effects: Vec<Effect>,
    pub acks: AckOutcome,
}

impl Consumption {
    fn of(cmd: &TxnCommand) -> Consumption {
        Consumption {
            effects: cmd.extra_effects.clone(),
            acks: cmd.engine_acks.clone(),
        }
    }

    fn is_empty(&self) -> bool {
        self.effects.is_empty() && self.acks == AckOutcome::default()
    }

    fn encode(&self) -> Result<String, Refusal> {
        let bytes = postcard::to_allocvec(self)
            .map_err(|e| Refusal::client("internal", format!("a step's rows: {e}")))?;
        Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    /// The consumption half a prepared part's value keeps (none: an empty one).
    fn of_part(part: &serde_json::Value) -> Result<Consumption, Refusal> {
        let Some(text) = part.get("consumption").and_then(|v| v.as_str()) else {
            return Ok(Consumption::default());
        };
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(text)
            .map_err(|e| Refusal::client("internal", format!("a step's rows: {e}")))?;
        postcard::from_bytes(&bytes)
            .map_err(|e| Refusal::client("internal", format!("a step's rows: {e}")))
    }

    /// The cursors its rows write: `(pid, group)`, each once, in order.
    fn pins(&self) -> Vec<(u64, String)> {
        let mut out: Vec<(u64, String)> = Vec::new();
        for e in &self.effects {
            if let Effect::CursorSet { pid, group, .. } = e {
                let pin = (*pid, group.clone());
                if !out.contains(&pin) {
                    out.push(pin);
                }
            }
        }
        out
    }
}

/// The KV keys a part writes or checks: what its finish changes.
fn written_keys(ops: &[KvOp]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for op in ops {
        let written = matches!(
            op,
            KvOp::Put { .. } | KvOp::Delete { .. } | KvOp::Incr { .. } | KvOp::Check { .. }
        );
        if let (true, Some(k)) = (written, op.key()) {
            let pair = (op.ns().to_string(), k.to_string());
            if !out.contains(&pair) {
                out.push(pair);
            }
        }
    }
    out
}

/// The KV keys a part reads (`get`, `getMany`).
fn read_keys(ops: &[KvOp]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut add = |ns: &str, k: &str| {
        let pair = (ns.to_string(), k.to_string());
        if !out.contains(&pair) {
            out.push(pair);
        }
    };
    for op in ops {
        match op {
            KvOp::Get { ns, key } => add(ns, key),
            KvOp::GetMany { ns, keys } => keys.iter().for_each(|k| add(ns, k)),
            _ => {}
        }
    }
    out
}

/// The KV keys a part holds from its prepare to its finish: those it writes
/// or checks, and those it reads. A read is answered at the finish (the part
/// planned as a transaction, apply renders its reads there), and no write of
/// another command reaches a held key meanwhile: so it reads what it would
/// have read at the prepare, in every group of the step at once.
/// The partitions a part pushes to, `(queue, partition)`, each once.
fn pushed_partitions(cmd: &TxnCommand) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = cmd
        .pushes
        .iter()
        .map(|p| (p.queue.clone(), p.partition.clone()))
        .collect();
    out.sort();
    out.dedup();
    out
}

fn held_keys(ops: &[KvOp]) -> Vec<(String, String)> {
    let mut out = written_keys(ops);
    for pair in read_keys(ops) {
        if !out.contains(&pair) {
            out.push(pair);
        }
    }
    out
}

/// What a step across groups cannot carry yet, or `None`. `cmd`: the part as
/// the leader's intake left it, its consumption half prepared by the engine.
fn unsupported(cmd: &TxnCommand) -> Option<&'static str> {
    // Left by the intake: acks it did not prepare (the part reached a
    // planner past its engine).
    if !cmd.acks.is_empty() || !cmd.positional_acks.is_empty() {
        return Some("acks its leader's engine did not prepare");
    }
    // A position on a partition that does not exist yet: the planner would
    // create the partition at the finish, and another command may have made
    // it in between.
    if !cmd.positions.is_empty() {
        return Some("a position on a partition that does not exist yet");
    }
    // A cursor its finish deletes: a new leader could not build the part
    // from the finish's row (`crate::rsm::consume::steps`).
    if cmd
        .extra_effects
        .iter()
        .any(|e| matches!(e, Effect::CursorDelete { .. }))
    {
        return Some("a position that forgets a group's place");
    }
    // A prefix names no keys to hold: a key added under it meanwhile would
    // be missed.
    if cmd.kv.iter().any(|op| matches!(op, KvOp::GetPrefix { .. })) {
        return Some("a KV read by prefix");
    }
    // Its read is answered at the finish, after its own write of the key: the
    // value read would not be the one the step saw when it was prepared.
    let written = written_keys(&cmd.kv);
    if read_keys(&cmd.kv).iter().any(|k| written.contains(k)) {
        return Some("a KV read of a key it also writes in the same group");
    }
    None
}

/// The `required` KV condition that does not hold, for which a part's plan
/// writes nothing.
fn lost_condition(outcome: &Outcome) -> Option<KvPrecondition> {
    crate::rsm::batcher::TxnOutcome::from_outcome(outcome)?
        .kv
        .failed
}

/// The step a planner finishes, while it plans that step's part.
pub(crate) struct Finishing {
    step: String,
    /// When its part was prepared here.
    prepared_us: i64,
}

/// The step a hold row's value names.
fn holder(value: &[u8]) -> Option<String> {
    serde_json::from_slice::<serde_json::Value>(value)
        .ok()?
        .get("step")?
        .as_str()
        .map(str::to_string)
}

/// Whether KV namespace `kv_ns` is the broker's own (the catalog, the steps'
/// rows): never held, never waited for.
fn unheld_ns(kv_ns: &str) -> bool {
    kv_ns == CROSS_KV_NS || kv_ns == namespaces::CATALOG_KV_NS
}

/// Whether `tenant` has any key held by a step in this group: one probe, the
/// whole cost of a read when nothing is held.
pub(crate) fn any_hold<R: Reads + ?Sized>(r: &R, tenant: &str) -> crate::rsm::store::Result<bool> {
    let mut found = false;
    r.scan_kv(tenant, CROSS_KV_NS, "h/", None, 1, &mut |_, _| {
        found = true;
        false
    })?;
    Ok(found)
}

/// The step that holds KV key `key` of `kv_ns` in the state `r` reads.
pub(crate) fn hold_of<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    kv_ns: &str,
    key: &str,
) -> crate::rsm::store::Result<Option<String>> {
    if unheld_ns(kv_ns) {
        return Ok(None);
    }
    Ok(
        r.kv(tenant, CROSS_KV_NS, &namespaces::cross_hold_key(kv_ns, key))?
            .and_then(|row| holder(&row.value)),
    )
}

/// The held keys of `kv_ns` under `prefix`, past `after` (exclusive), in
/// key order, each with its step: what a read by prefix may reach.
/// Whether `tenant` has any partition held by a step across namespaces in
/// committed state `r` ([`namespaces::cross_part_hold_key`]): one look, so a
/// tenant without steps pays nothing more.
pub(crate) fn any_part_hold<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
) -> crate::rsm::store::Result<bool> {
    let mut any = false;
    r.scan_kv(tenant, CROSS_KV_NS, "q/", None, 1, &mut |_, _| {
        any = true;
        false
    })?;
    Ok(any)
}

/// The step that holds partition `partition` of queue `queue` of `tenant` in
/// committed state `r`, if any.
pub(crate) fn part_hold_in<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    queue: &str,
    partition: &str,
) -> crate::rsm::store::Result<Option<String>> {
    Ok(r.kv(
        tenant,
        CROSS_KV_NS,
        &namespaces::cross_part_hold_key(queue, partition),
    )?
    .and_then(|row| holder(&row.value)))
}

pub(crate) fn holds_under<R: Reads + ?Sized>(
    r: &R,
    tenant: &str,
    kv_ns: &str,
    prefix: &str,
    after: Option<&str>,
) -> crate::rsm::store::Result<Vec<(String, String)>> {
    if unheld_ns(kv_ns) {
        return Ok(Vec::new());
    }
    let base = namespaces::cross_hold_key(kv_ns, "");
    let mut out = Vec::new();
    r.scan_kv(
        tenant,
        CROSS_KV_NS,
        &format!("{base}{prefix}"),
        None,
        usize::MAX,
        &mut |k, row| {
            if let Some(key) = k.strip_prefix(base.as_str()) {
                if after.is_none_or(|a| key > a) {
                    if let Some(step) = holder(&row.value) {
                        out.push((key.to_string(), step));
                    }
                }
            }
            true
        },
    )?;
    Ok(out)
}

/// The namespaces a prepared part is open on ([`Planner::part_namespaces`]).
fn part_spaces(part: &serde_json::Value) -> Vec<String> {
    part.get("namespaces")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|n| n.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn json_value(v: serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(&v).unwrap_or_else(|_| b"null".to_vec())
}

fn put(ns: &str, key: String, value: serde_json::Value, expiry: KvExpiry) -> KvOp {
    KvOp::Put {
        ns: ns.to_string(),
        key,
        value: json_value(value),
        expiry,
        expect: None,
        required: false,
        if_absent: false,
    }
}

fn delete(ns: &str, key: String) -> KvOp {
    KvOp::Delete {
        ns: ns.to_string(),
        key,
        expect: None,
        required: false,
    }
}

impl<'a, R: Reads + ?Sized> Planner<'a, R> {
    /// Whether this planner is finishing step `step`.
    pub(crate) fn is_finishing(&self, step: &str) -> bool {
        self.finishing
            .borrow()
            .as_ref()
            .is_some_and(|f| f.step == step)
    }

    /// The time a KV condition is judged at: now, and for a part that its step
    /// finishes the time of its prepare. No command wrote its keys since (they
    /// are held, and the sweep leaves them), so each condition gets the verdict
    /// the prepare voted on, also when a key's time came in between. Judged
    /// now, a `required` one could fail with the step committed in its other
    /// groups.
    pub(super) fn kv_judged_us(&self) -> i64 {
        let finishing = self.finishing.borrow();
        finishing.as_ref().map_or(self.now_us, |f| f.prepared_us)
    }

    /// The step that holds KV key `key` of `kv_ns`, when it is not the one
    /// this planner is finishing: a write or a check of it waits.
    /// The step that holds partition `partition` of queue `queue`, if any
    /// ([`namespaces::cross_part_hold_key`]).
    pub(crate) fn cross_part_hold(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
        partition: &str,
    ) -> Result<Option<String>, Refusal> {
        Ok(self
            .cross_row(
                ov,
                tenant,
                &namespaces::cross_part_hold_key(queue, partition),
            )?
            .and_then(|v| v.get("step").and_then(|s| s.as_str()).map(str::to_string)))
    }

    pub(crate) fn cross_hold(
        &self,
        ov: &Overlay,
        tenant: &str,
        kv_ns: &str,
        key: &str,
    ) -> Result<Option<String>, Refusal> {
        if kv_ns == CROSS_KV_NS || kv_ns == namespaces::CATALOG_KV_NS {
            return Ok(None);
        }
        let Some(row) = self.kv_row(
            ov,
            tenant,
            CROSS_KV_NS,
            &namespaces::cross_hold_key(kv_ns, key),
        )?
        else {
            return Ok(None);
        };
        let holder = serde_json::from_slice::<serde_json::Value>(&row.value)
            .ok()
            .and_then(|v| v.get("step").and_then(|s| s.as_str()).map(str::to_string))
            .unwrap_or_default();
        if self.is_finishing(&holder) {
            return Ok(None);
        }
        Ok(Some(holder))
    }

    /// The step that holds a key read op `op` reads, when it is not the step
    /// this planner finishes: `get` and `getMany` by their keys; `getPrefix`
    /// by any held key under its prefix past its cursor (its page is not
    /// known here; the facade's read-only path cuts it to the page).
    ///
    /// A read of a held key waits as a write of it does: a step's groups
    /// finish one after the other, and a read here of a key whose group has
    /// not finished yet, after another group's key of the same step changed,
    /// would see the step half done. The holds read are the committed ones:
    /// a step finishes nowhere before its prepare committed in every group.
    pub(crate) fn read_hold(
        &self,
        ov: &Overlay,
        tenant: &str,
        op: &KvOp,
    ) -> Result<Option<String>, Refusal> {
        match op {
            KvOp::Get { ns, key } => self.cross_hold(ov, tenant, ns, key),
            KvOp::GetMany { ns, keys } => {
                for key in keys {
                    if let Some(step) = self.cross_hold(ov, tenant, ns, key)? {
                        return Ok(Some(step));
                    }
                }
                Ok(None)
            }
            KvOp::GetPrefix {
                ns, prefix, after, ..
            } => Ok(
                holds_under(self.reads(), tenant, ns, prefix, after.as_deref())
                    .map_err(super::store_err)?
                    .into_iter()
                    .map(|(_, step)| step)
                    .find(|step| !self.is_finishing(step)),
            ),
            _ => Ok(None),
        }
    }

    /// Plan `ops` of `tenant` (rows of the cross-step tables), folded.
    fn cross_rows(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        ops: &[KvOp],
    ) -> Result<Vec<crate::rsm::effect::Effect>, Refusal> {
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let plan = self.plan_kv_writes(ov, tenant, ops)?;
        if plan.failed.is_some() {
            return Err(Refusal::retry(
                "unavailable",
                "a step's row changed under it; retry",
            ));
        }
        self.check_effect_keys(ov, &plan.effects)?;
        ov.apply_effects(&plan.effects);
        Ok(plan.effects)
    }

    /// The namespaces of its tenant a part writes (`""`: the default), the
    /// guard's way: what its finish writes into. A part carries no acks of
    /// its own nor positions ([`unsupported`]); its consumption rows ride in
    /// its `extra_effects`.
    fn part_namespaces(&self, ov: &Overlay, cmd: &TxnCommand) -> Result<BTreeSet<String>, Refusal> {
        let mut out = BTreeSet::new();
        for c in &cmd.pushes {
            out.insert(self.queue_namespace(ov, &c.tenant, &c.queue, Some(&c.create_cfg))?);
        }
        for op in &cmd.kv {
            if op.ns() != CATALOG_KV_NS && op.ns() != CROSS_KV_NS {
                out.insert(self.kv_namespace_pub(ov, &cmd.tenant, op.ns(), op.first_key())?);
            }
        }
        for op in &cmd.timers {
            out.insert(self.queue_namespace(ov, &cmd.tenant, op.queue(), None)?);
        }
        let reads = self.owner_reads(ov);
        let mut owners = Vec::new();
        for e in &cmd.extra_effects {
            owners.clear();
            owner::effect_owners(e, &reads, &mut owners);
            for o in &owners {
                match o {
                    owner::Owner::Namespace(k) if k.tenant == cmd.tenant => {
                        out.insert(k.namespace.clone());
                    }
                    owner::Owner::Tenant(_) => {
                        return Err(Refusal::client(
                            UNSUPPORTED,
                            "a step across raft groups cannot carry a write to every namespace \
                             of its tenant yet",
                        ))
                    }
                    _ => {}
                }
            }
        }
        Ok(out)
    }

    fn cross_row(
        &self,
        ov: &Overlay,
        tenant: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, Refusal> {
        Ok(self
            .kv_row(ov, tenant, CROSS_KV_NS, key)?
            .filter(|r| r.live(self.now_us))
            .and_then(|r| serde_json::from_slice(&r.value).ok()))
    }

    /// PREPARE: this group's part of step `step` of `tenant`. `Empty` when it
    /// was prepared (or finished) already; logged when prepared now; the
    /// [`VOTE_NO`] refusal with its cause when it would not commit; the
    /// [`VOTE_BUSY`] one when a key, a partition or a cursor it needs is held.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn plan_cross_prepare(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        step: &str,
        body: &str,
        cmd: &[u8],
        deadline_us: i64,
        groups: &[u32],
        decider: Option<u32>,
    ) -> Planned {
        let mut cmd: TxnCommand = postcard::from_bytes(cmd)
            .map_err(|e| Refusal::client("bad_request", format!("a step's part: {e}")))?;
        if cmd.tenant != tenant {
            return Err(Refusal::client(
                "bad_request",
                "a step's part is of another tenant",
            ));
        }
        // Prepared already, or finished: a copy of the prepare sent again
        // (its intake reserved nothing for it, `crate::rsm::facade::intake`).
        if self
            .cross_row(ov, tenant, &namespaces::cross_prep_key(step))?
            .is_some()
            || self
                .cross_row(ov, tenant, &namespaces::cross_done_key(step))?
                .is_some()
        {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        // A prepare that comes after its deadline (a late copy of it): the
        // router has given the step up, and a part prepared now would only
        // hold its keys until the resolver lets it go.
        if deadline_us <= self.now_us {
            return Err(Refusal::client(
                VOTE_BUSY,
                "the step's deadline passed before this part was prepared",
            ));
        }
        if let Some(what) = unsupported(&cmd) {
            return Err(Refusal::client(
                UNSUPPORTED,
                format!("a step across raft groups cannot carry {what} yet"),
            ));
        }
        // The guard, as a plain transaction's: every namespace the part
        // writes is active here. Frozen, the prepare waits (`unavailable`,
        // sent again until the move is done or called off); moved or
        // arriving, the vote is NO with the group it lives in, and the
        // router makes the step again there.
        if let Err(r) = self.guard_txn(ov, &cmd) {
            return if r.retryable { Err(r) } else { refused_part(r) };
        }
        // Open on its namespaces from its prepare to its finish: a freeze of
        // one waits for it, and holds new parts back meanwhile
        // (`planner/moving.rs`).
        let spaces = self.part_namespaces(ov, &cmd)?;
        for ns in &spaces {
            if self.cfg.owners.sealed(&NsKey::new(tenant, ns), self.now_us) {
                return Err(Refusal::retry(
                    "unavailable",
                    format!(
                        "namespace {ns:?} is about to pause while it moves to another \
                         sub-cluster: this step runs once the move is done or called off"
                    ),
                ));
            }
        }
        // Its dead letters as its finish files them: until then the part lies
        // in the KV state of every node.
        self.encrypt_dead_letters(ov, &mut cmd.extra_effects)?;
        let consumption = Consumption::of(&cmd);
        let rows = if consumption.is_empty() {
            None
        } else {
            Some(consumption.encode()?)
        };
        let size = body.len() + rows.as_ref().map_or(0, String::len);
        if size > self.cfg.step_part_max_bytes {
            return refused_part(Refusal::client(
                TOO_LARGE,
                format!(
                    "this part carries {size} bytes, more than {} \
                     (QUEEN_CROSS_STEP_PART_MAX_BYTES): a prepared part is kept whole in RAM \
                     until its finish; split the transaction, or keep it in one namespace",
                    self.cfg.step_part_max_bytes
                ),
            ));
        }
        // A cursor pinned by another step: its engine would have refused to
        // reserve it, but a pin is the record a new leader holds it by.
        let pins = consumption.pins();
        for (pid, group) in &pins {
            let holder = self
                .kv_row(
                    ov,
                    CROSS_INDEX_TENANT,
                    CROSS_KV_NS,
                    &namespaces::cross_pin_key(*pid, group),
                )?
                .and_then(|r| serde_json::from_slice::<serde_json::Value>(&r.value).ok())
                .and_then(|v| v.get("step").and_then(|s| s.as_str()).map(str::to_string));
            if let Some(other) = holder.filter(|other| other != step) {
                return Err(Refusal::client(
                    VOTE_BUSY,
                    format!("the cursor of {group} on partition {pid} is held by step {other}"),
                ));
            }
        }
        let keys = held_keys(&cmd.kv);
        for (ns, key) in &keys {
            if let Some(other) = self.cross_hold(ov, tenant, ns, key)? {
                return Err(Refusal::client(
                    VOTE_BUSY,
                    format!("key {ns}/{key} is held by step {other} across namespaces"),
                ));
            }
        }
        // The partitions it pushes to, held like its keys (strict two-phase
        // locking): a step's appends land in each group at its finish there,
        // so two steps that pushed to the same partitions of two groups could
        // land in opposite orders in each, a write cycle (G0). Jepsen
        // mv-logtxn-step, 2026-12-20: 27 such cycles over two partitions of
        // two namespaces in two sub-clusters.
        let parts_held = pushed_partitions(&cmd);
        for (queue, partition) in &parts_held {
            if let Some(other) = self.cross_part_hold(ov, tenant, queue, partition)? {
                if other != step {
                    return Err(Refusal::client(
                        VOTE_BUSY,
                        format!(
                            "partition {partition} of queue {queue} is held by step {other} \
                             across namespaces"
                        ),
                    ));
                }
            }
        }
        // The dry run: the whole part as its finish would plan it now, then
        // taken back. A refusal that may pass later is the prepare's too.
        let saved = ov.save();
        let planned = self.plan_transaction(ov, &cmd);
        ov.restore(saved);
        match planned {
            Ok(Plan::Logged { .. }) => {}
            Ok(Plan::Empty(outcome)) => {
                if let Some(f) = lost_condition(&outcome) {
                    return Ok(Plan::Refused(vote_lost(f)));
                }
            }
            Ok(Plan::Refused(r)) | Err(r) if r.retryable => return Err(r),
            Ok(Plan::Refused(r)) | Err(r) => return refused_part(r),
        }
        // Prepared: the part (its consumption rows with it), its holds, its
        // index line, its pins.
        let mut part = serde_json::json!({
            "body": body,
            "deadlineUs": deadline_us,
            "groups": groups,
            "preparedUs": self.now_us,
        });
        if let Some(d) = decider {
            part["decider"] = serde_json::json!(d);
        }
        if !parts_held.is_empty() {
            part["heldParts"] = serde_json::json!(parts_held);
        }
        if let Some(rows) = rows {
            part["consumption"] = serde_json::Value::String(rows);
        }
        part["namespaces"] = serde_json::json!(spaces);
        let mut ops = vec![put(
            CROSS_KV_NS,
            namespaces::cross_prep_key(step),
            part,
            KvExpiry::Forever,
        )];
        for ns in &spaces {
            let open = self.open_parts(ov, tenant, ns)?;
            ops.push(put(
                CROSS_KV_NS,
                namespaces::cross_open_key(ns),
                serde_json::json!(open + 1),
                KvExpiry::Forever,
            ));
        }
        for (ns, key) in &keys {
            ops.push(put(
                CROSS_KV_NS,
                namespaces::cross_hold_key(ns, key),
                serde_json::json!({"step": step}),
                KvExpiry::Forever,
            ));
        }
        for (queue, partition) in &parts_held {
            ops.push(put(
                CROSS_KV_NS,
                namespaces::cross_part_hold_key(queue, partition),
                serde_json::json!({"step": step}),
                KvExpiry::Forever,
            ));
        }
        let mut effects = self.cross_rows(ov, tenant, &ops)?;
        let mut index = vec![put(
            CROSS_KV_NS,
            namespaces::cross_prep_key(step),
            serde_json::json!({
                "tenant": tenant,
                "deadlineUs": deadline_us,
                "preparedUs": self.now_us,
            }),
            KvExpiry::Forever,
        )];
        for (pid, group) in &pins {
            index.push(put(
                CROSS_KV_NS,
                namespaces::cross_pin_key(*pid, group),
                serde_json::json!({"step": step, "tenant": tenant}),
                KvExpiry::Forever,
            ));
        }
        effects.extend(self.cross_rows(ov, CROSS_INDEX_TENANT, &index)?);
        Ok(Plan::logged(effects, Outcome::Empty))
    }

    /// DECIDE: step `step`'s decision in this, its decision group (the one
    /// the router named in the step's prepare), unless one is written
    /// already: the first one stands.
    pub(crate) fn plan_cross_decide(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        step: &str,
        commit: bool,
    ) -> Planned {
        if self
            .cross_row(ov, tenant, &namespaces::cross_decision_key(step))?
            .is_some()
        {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let effects = self.cross_rows(
            ov,
            tenant,
            &[put(
                CROSS_KV_NS,
                namespaces::cross_decision_key(step),
                serde_json::json!({ "commit": commit }),
                KvExpiry::TtlSeconds(KEEP_SECONDS),
            )],
        )?;
        Ok(Plan::logged(effects, Outcome::Empty))
    }

    /// FORGET: step `step` finished in every group, so its decision (in this,
    /// its decision group) goes. A decision is kept while a part may still be
    /// prepared somewhere, and an abort for as long as the step's router may
    /// still come to decide (only the router forgets one); the 7-day expiry
    /// is a backstop for a step whose group or router never came back.
    pub(crate) fn plan_cross_forget(&self, ov: &mut Overlay, tenant: &str, step: &str) -> Planned {
        let key = namespaces::cross_decision_key(step);
        if self.cross_row(ov, tenant, &key)?.is_none() {
            return Ok(Plan::Empty(Outcome::Empty));
        }
        let effects = self.cross_rows(ov, tenant, &[delete(CROSS_KV_NS, key)])?;
        Ok(Plan::logged(effects, Outcome::Empty))
    }

    /// FINISH: step `step` in this group, as decided. `cmd`: the part again,
    /// as the facade built it (for a commit). `Empty` when there is nothing
    /// prepared here (finished already, or never prepared).
    pub(crate) fn plan_cross_finish(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        step: &str,
        commit: bool,
        cmd: Option<&[u8]>,
    ) -> Planned {
        let Some(prep) = self.cross_row(ov, tenant, &namespaces::cross_prep_key(step))? else {
            // A commit whose part here was let go: said, never taken for
            // "finished already". One decision ends a step in every group, so
            // this is a fault of the protocol, and the part's writes are gone.
            let let_go = commit
                && self
                    .cross_row(ov, tenant, &namespaces::cross_done_key(step))?
                    .is_some_and(|v| v.get("commit").and_then(|c| c.as_bool()) == Some(false));
            if let_go {
                tracing::error!(
                    target: "rsm",
                    tenant,
                    step,
                    "a step across namespaces is committed, and its part here was let go: \
                     what it wrote here is lost",
                );
                return Err(Refusal::client(
                    SPLIT,
                    format!("step {step} is committed, and its part in this group was let go"),
                ));
            }
            // Nothing prepared here (finished already, never prepared, or its
            // tenant purged): only an index line left behind goes, or the
            // resolver would find it for ever.
            let line = self
                .kv_row(
                    ov,
                    CROSS_INDEX_TENANT,
                    CROSS_KV_NS,
                    &namespaces::cross_prep_key(step),
                )?
                .and_then(|r| serde_json::from_slice::<serde_json::Value>(&r.value).ok())
                .is_some_and(|v| v.get("tenant").and_then(|t| t.as_str()) == Some(tenant));
            if !line {
                return Ok(Plan::Empty(Outcome::Empty));
            }
            let effects = self.cross_rows(
                ov,
                CROSS_INDEX_TENANT,
                &[delete(CROSS_KV_NS, namespaces::cross_prep_key(step))],
            )?;
            return Ok(Plan::logged(effects, Outcome::Empty));
        };
        let mut effects = Vec::new();
        let mut outcome = Outcome::Empty;
        let mut held: Vec<(String, String)> = Vec::new();
        // The rows its acks and positions write, as its prepare computed them.
        let consumption = Consumption::of_part(&prep)?;
        let pins = consumption.pins();
        if commit && cmd.is_none() && !consumption.is_empty() {
            // Its rows are written with its part: a finish sent without it
            // is sent again with it (the facade always sends it).
            return Err(Refusal::retry(
                "unavailable",
                "a step's finish came without its part",
            ));
        }
        if let Some(bytes) = cmd {
            let mut cmd: TxnCommand = postcard::from_bytes(bytes)
                .map_err(|e| Refusal::client("bad_request", format!("a step's part: {e}")))?;
            held = held_keys(&cmd.kv);
            if commit {
                // Duplicates are taken: every other group committed.
                cmd.allow_duplicate = true;
                // Its consumption half as the prepare computed it (the cursors
                // held for the step since): a row of a partition deleted
                // meanwhile is dropped, as the partition's cursors were.
                cmd.acks.clear();
                cmd.positional_acks.clear();
                cmd.positions.clear();
                cmd.engine_acks = consumption.acks.clone();
                cmd.extra_effects = Vec::with_capacity(consumption.effects.len());
                for e in &consumption.effects {
                    let gone = match e {
                        Effect::CursorSet { pid, .. } | Effect::DlqInsert { pid, .. } => {
                            !self.partition_exists(ov, *pid)?
                        }
                        _ => false,
                    };
                    if !gone {
                        cmd.extra_effects.push(e.clone());
                    }
                }
                let prepared_us = prep.get("preparedUs").and_then(|v| v.as_i64());
                *self.finishing.borrow_mut() = Some(Finishing {
                    step: step.to_string(),
                    prepared_us: prepared_us.unwrap_or(self.now_us),
                });
                let planned = self.plan_transaction(ov, &cmd);
                *self.finishing.borrow_mut() = None;
                match planned {
                    // Its prepare found it true, and nothing may change a held
                    // key: said, never taken for a part with nothing to write.
                    Ok(Plan::Empty(o)) if lost_condition(&o).is_some() => {
                        tracing::error!(
                            target: "rsm",
                            tenant,
                            step,
                            "a step across namespaces committed elsewhere cannot finish here: \
                             a KV condition that held at its prepare is lost. It stays \
                             prepared, its keys held",
                        );
                        return Err(Refusal::retry(
                            "unavailable",
                            "a KV condition that held at a step's prepare is lost",
                        ));
                    }
                    Ok(Plan::Logged {
                        effects: e,
                        outcome: o,
                    }) => {
                        effects.extend(e);
                        outcome = o;
                    }
                    Ok(Plan::Empty(o)) => outcome = o,
                    Ok(Plan::Refused(r)) | Err(r) => {
                        if !r.retryable {
                            tracing::error!(
                                target: "rsm",
                                tenant,
                                step,
                                code = %r.code,
                                message = %r.message,
                                "a step across namespaces committed elsewhere cannot finish \
                                 here: it stays prepared, its keys held",
                            );
                        }
                        return Err(Refusal::retry("unavailable", r.message));
                    }
                }
            }
        }
        // Its rows go; its finished mark says how it ended.
        let mut ops = vec![
            delete(CROSS_KV_NS, namespaces::cross_prep_key(step)),
            // Kept for the request-id window only: long enough for a late
            // copy of the prepare to find the step finished, short enough
            // that steps never pile up in RAM (2026-12-17: 7 days).
            put(
                CROSS_KV_NS,
                namespaces::cross_done_key(step),
                serde_json::json!({ "commit": commit }),
                KvExpiry::TtlSeconds(self.cfg.step_done_keep_s.max(1) as i64),
            ),
        ];
        // No longer open on its namespaces.
        for ns in part_spaces(&prep) {
            let key = namespaces::cross_open_key(&ns);
            match self.open_parts(ov, tenant, &ns)? {
                0 | 1 => ops.push(delete(CROSS_KV_NS, key)),
                n => ops.push(put(
                    CROSS_KV_NS,
                    key,
                    serde_json::json!(n - 1),
                    KvExpiry::Forever,
                )),
            }
        }
        let held_parts = prep
            .get("heldParts")
            .and_then(|v| serde_json::from_value::<Vec<(String, String)>>(v.clone()).ok())
            .unwrap_or_default();
        let hold_rows = held
            .iter()
            .map(|(ns, key)| namespaces::cross_hold_key(ns, key))
            .chain(
                held_parts
                    .iter()
                    .map(|(q, p)| namespaces::cross_part_hold_key(q, p)),
            );
        for k in hold_rows {
            // Only its own: a hold row of another step is left alone.
            let mine = self
                .cross_row(ov, tenant, &k)?
                .and_then(|v| v.get("step").and_then(|s| s.as_str()).map(str::to_string))
                .is_some_and(|s| s == step);
            if mine {
                ops.push(delete(CROSS_KV_NS, k));
            }
        }
        effects.extend(self.cross_rows(ov, tenant, &ops)?);
        // Its index line, and its pins (after its rows and its finished mark:
        // the engine takes the rows as the part's state at that mark).
        let mut index = vec![delete(CROSS_KV_NS, namespaces::cross_prep_key(step))];
        for (pid, group) in &pins {
            let key = namespaces::cross_pin_key(*pid, group);
            let mine = self
                .kv_row(ov, CROSS_INDEX_TENANT, CROSS_KV_NS, &key)?
                .and_then(|r| serde_json::from_slice::<serde_json::Value>(&r.value).ok())
                .and_then(|v| v.get("step").and_then(|s| s.as_str()).map(str::to_string))
                .is_some_and(|s| s == step);
            if mine {
                index.push(delete(CROSS_KV_NS, key));
            }
        }
        effects.extend(self.cross_rows(ov, CROSS_INDEX_TENANT, &index)?);
        Ok(Plan::logged(effects, outcome))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kv(v: serde_json::Value) -> Vec<KvOp> {
        crate::rsm::planner::kv::parse_ops(
            v.as_array().unwrap(),
            "t",
            true,
            511,
            crate::rsm::planner::kv::max_value_bytes(),
        )
        .expect("ops")
    }

    #[test]
    fn a_part_holds_what_it_writes_and_checks() {
        let ops = kv(serde_json::json!([
            {"op":"put","ns":"a","key":"x","value":1,"ttlSeconds":60,"expect":3},
            {"op":"check","ns":"a","key":"y","expect":0,"required":true},
            {"op":"delete","ns":"b","key":"x"},
            {"op":"incr","ns":"b","key":"n","delta":1,"ttlSeconds":60},
        ]));
        assert_eq!(
            held_keys(&ops),
            vec![
                ("a".to_string(), "x".to_string()),
                ("a".to_string(), "y".to_string()),
                ("b".to_string(), "x".to_string()),
                ("b".to_string(), "n".to_string())
            ]
        );
    }
}
