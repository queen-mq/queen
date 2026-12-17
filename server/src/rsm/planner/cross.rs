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
//! 2. **Decide**, once, in the tenant's default group
//!    ([`Planner::plan_cross_decide`]): `d/<step>` → commit when every group
//!    voted yes, abort otherwise. The first decision written is the
//!    decision: the router's commit and a resolver's abort after the step's
//!    deadline cannot both win. This is the one place a step is decided, so
//!    no group decides alone and none waits forever on another.
//! 3. **Finish**, in every group that prepared ([`Planner::plan_cross_finish`]):
//!    on commit, the part planned for real with its preconditions taken off
//!    (its held keys did not change) and duplicates accepted (the other groups
//!    committed: this one must too); on abort, nothing of it. Either way its
//!    holds, its part and its index line go, and `f/<step>` says it finished,
//!    so a prepare or a finish sent again changes nothing.
//!
//! Acks, positions, required leases and KV reads are not part of a step across
//! groups yet: the consumption engine serves acks from the leader's memory,
//! which a prepared step would have to keep across a change of leader.

use crate::namespaces::{self, CROSS_INDEX_TENANT, CROSS_KV_NS};
use crate::rsm::entry::Outcome;
use crate::rsm::store::Reads;

use super::kv::{KvExpiry, KvOp};
use super::txn::TxnCommand;
use super::{Overlay, Plan, Planned, Planner, Refusal};

/// The refusal that is a prepare's NO: the part would not commit, or a key
/// it needs is held by another step. Its message says why.
pub const VOTE_NO: &str = "cross_vote_no";

/// The refusal of a part a step across groups cannot carry yet.
pub const UNSUPPORTED: &str = "cross_step_unsupported";

/// How long a decision and a finished mark are kept: far past any step's
/// deadline, so a prepare or a finish sent again still finds them.
const KEEP_SECONDS: i64 = 7 * 24 * 3600;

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
fn held_keys(ops: &[KvOp]) -> Vec<(String, String)> {
    let mut out = written_keys(ops);
    for pair in read_keys(ops) {
        if !out.contains(&pair) {
            out.push(pair);
        }
    }
    out
}

/// What a step across groups cannot carry yet, or `None`.
fn unsupported(cmd: &TxnCommand) -> Option<&'static str> {
    if !cmd.acks.is_empty()
        || !cmd.positional_acks.is_empty()
        || cmd.engine_acks != Default::default()
    {
        return Some("acks");
    }
    if !cmd.positions.is_empty() {
        return Some("positions");
    }
    if !cmd.extra_effects.is_empty() {
        return Some("required leases");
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

/// `op` without its precondition: what a part's KV op does at its finish,
/// where the step's holds kept the key as the prepare judged it.
fn unconditional(op: &KvOp) -> Option<KvOp> {
    match op {
        KvOp::Check { .. } => None,
        KvOp::Put {
            ns,
            key,
            value,
            expiry,
            ..
        } => Some(KvOp::Put {
            ns: ns.clone(),
            key: key.clone(),
            value: value.clone(),
            expiry: *expiry,
            expect: None,
            required: false,
            if_absent: false,
        }),
        KvOp::Delete { ns, key, .. } => Some(KvOp::Delete {
            ns: ns.clone(),
            key: key.clone(),
            expect: None,
            required: false,
        }),
        other => Some(other.clone()),
    }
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
    /// The step that holds KV key `key` of `kv_ns`, when it is not the one
    /// this planner is finishing: a write or a check of it waits.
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
        if self.cross_owner.borrow().as_deref() == Some(holder.as_str()) {
            return Ok(None);
        }
        Ok(Some(holder))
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
    /// [`VOTE_NO`] refusal when it would not commit or a key it needs is held.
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
    ) -> Planned {
        let cmd: TxnCommand = postcard::from_bytes(cmd)
            .map_err(|e| Refusal::client("bad_request", format!("a step's part: {e}")))?;
        if cmd.tenant != tenant {
            return Err(Refusal::client(
                "bad_request",
                "a step's part is of another tenant",
            ));
        }
        if body.len() > self.cfg.step_part_max_bytes {
            return Err(Refusal::client(
                VOTE_NO,
                format!(
                    "cross_step_too_large: this part carries {} bytes, more than {} \
                     (QUEEN_CROSS_STEP_PART_MAX_BYTES): a prepared part is kept whole in RAM \
                     until its finish; split the transaction, or keep it in one namespace",
                    body.len(),
                    self.cfg.step_part_max_bytes
                ),
            ));
        }
        if let Some(what) = unsupported(&cmd) {
            return Err(Refusal::client(
                UNSUPPORTED,
                format!("a step across raft groups cannot carry {what} yet"),
            ));
        }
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
                VOTE_NO,
                "the step's deadline passed before this part was prepared",
            ));
        }
        let keys = held_keys(&cmd.kv);
        for (ns, key) in &keys {
            if let Some(other) = self.cross_hold(ov, tenant, ns, key)? {
                return Err(Refusal::client(
                    VOTE_NO,
                    format!("key {ns}/{key} is held by step {other} across namespaces"),
                ));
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
                let failed = crate::rsm::batcher::TxnOutcome::from_outcome(&outcome)
                    .is_some_and(|o| o.kv.failed.is_some());
                if failed {
                    return Err(Refusal::client(
                        VOTE_NO,
                        "kv_precondition: a required KV precondition does not hold",
                    ));
                }
            }
            Ok(Plan::Refused(r)) | Err(r) if r.retryable => return Err(r),
            Ok(Plan::Refused(r)) | Err(r) => {
                return Err(Refusal::client(
                    VOTE_NO,
                    format!("{}: {}", r.code, r.message),
                ))
            }
        }
        // Prepared: the part, its holds, its index line.
        let mut ops = vec![put(
            CROSS_KV_NS,
            namespaces::cross_prep_key(step),
            serde_json::json!({
                "body": body,
                "deadlineUs": deadline_us,
                "groups": groups,
                "preparedUs": self.now_us,
            }),
            KvExpiry::Forever,
        )];
        for (ns, key) in &keys {
            ops.push(put(
                CROSS_KV_NS,
                namespaces::cross_hold_key(ns, key),
                serde_json::json!({"step": step}),
                KvExpiry::Forever,
            ));
        }
        let mut effects = self.cross_rows(ov, tenant, &ops)?;
        effects.extend(self.cross_rows(
            ov,
            CROSS_INDEX_TENANT,
            &[put(
                CROSS_KV_NS,
                namespaces::cross_prep_key(step),
                serde_json::json!({
                    "tenant": tenant,
                    "deadlineUs": deadline_us,
                    "preparedUs": self.now_us,
                }),
                KvExpiry::Forever,
            )],
        )?);
        Ok(Plan::logged(effects, Outcome::Empty))
    }

    /// DECIDE: step `step`'s decision in this, the tenant's default group,
    /// unless one is written already: the first one stands.
    pub(crate) fn plan_cross_decide(
        &self,
        ov: &mut Overlay,
        tenant: &str,
        step: &str,
        commit: bool,
    ) -> Planned {
        if self.place().default_group(tenant) != self.place().group {
            return Err(Refusal::client(
                "bad_request",
                "a step is decided in its tenant's default group",
            ));
        }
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
    /// the tenant's default group) goes. A decision is kept only while a part
    /// may still be prepared somewhere; the 7-day expiry is a backstop for a
    /// step whose group never came back.
    pub(crate) fn plan_cross_forget(&self, ov: &mut Overlay, tenant: &str, step: &str) -> Planned {
        if self.place().default_group(tenant) != self.place().group {
            return Err(Refusal::client(
                "bad_request",
                "a step's decision is in its tenant's default group",
            ));
        }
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
        let Some(_prep) = self.cross_row(ov, tenant, &namespaces::cross_prep_key(step))? else {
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
        if let Some(bytes) = cmd {
            let mut cmd: TxnCommand = postcard::from_bytes(bytes)
                .map_err(|e| Refusal::client("bad_request", format!("a step's part: {e}")))?;
            held = held_keys(&cmd.kv);
            if commit {
                // As prepared: its keys held since, its preconditions judged
                // then. Duplicates are taken: every other group committed.
                cmd.kv = cmd.kv.iter().filter_map(unconditional).collect();
                cmd.allow_duplicate = true;
                *self.cross_owner.borrow_mut() = Some(step.to_string());
                let planned = self.plan_transaction(ov, &cmd);
                *self.cross_owner.borrow_mut() = None;
                match planned {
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
        for (ns, key) in &held {
            let k = namespaces::cross_hold_key(ns, key);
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
        effects.extend(self.cross_rows(
            ov,
            CROSS_INDEX_TENANT,
            &[delete(CROSS_KV_NS, namespaces::cross_prep_key(step))],
        )?);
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
        // At its finish: no precondition, no check.
        let finished: Vec<KvOp> = ops.iter().filter_map(unconditional).collect();
        assert_eq!(finished.len(), 3);
        assert!(finished.iter().all(|op| match op {
            KvOp::Put {
                expect,
                required,
                if_absent,
                ..
            } => expect.is_none() && !required && !if_absent,
            KvOp::Delete {
                expect, required, ..
            } => expect.is_none() && !required,
            _ => true,
        }));
    }
}
