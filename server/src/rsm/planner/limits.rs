//! The later change of a grant or a switch wins, in the log of every group
//! (`rsm/limits.rs`).
//!
//! A change comes to a group from several sides: a call its tenant's home
//! takes, the router that tells the other groups of one, the report that
//! brings the group in line with the catalog. Each compares it with what is in
//! place before it sends it, and another change can land in between. So the
//! leader compares once more when it plans, where the answer is exact: with the
//! committed row, and with what the entries in flight write over it.

use crate::rsm::effect::Effect;
use crate::rsm::limits::{held, is_untimed, Limit, LimitKey};
use crate::rsm::store::Reads;

use super::{Layered, Overlay, Planner, Refusal};

impl Overlay {
    /// What the entries in flight leave of `key`. A purge takes the tenant's
    /// grants with it.
    fn limit_lookup(&self, key: &LimitKey) -> Layered<&Limit> {
        if let Some(t) = self.limits.get(key) {
            return Layered::Found(&t.v);
        }
        if matches!(key, LimitKey::Grant(_, tenant) if self.tenant_purged_here(tenant)) {
            return Layered::Masked;
        }
        match self.base() {
            Some(b) => b.limit_lookup(key),
            None => Layered::Absent,
        }
    }
}

impl<R: Reads + ?Sized> Planner<'_, R> {
    /// Take out of `effects` each grant and switch that is not later than what
    /// is in place. A value in place with no time gives way to any other
    /// ([`Limit::at_us`]).
    ///
    /// A switch that comes with no time is set now: a node of an older release
    /// sends it, on a call it has just taken.
    pub(super) fn drop_older_limits(
        &self,
        ov: &Overlay,
        effects: &mut Vec<Effect>,
    ) -> Result<(), Refusal> {
        if !effects
            .iter()
            .any(|e| matches!(e, Effect::FlagSet { .. } | Effect::QuotaSet { .. }))
        {
            return Ok(());
        }
        let mut left = Vec::with_capacity(effects.len());
        for effect in effects.drain(..) {
            let Some(new) = Limit::of_effect(&effect) else {
                left.push(effect);
                continue;
            };
            let key = new.key();
            let old = match ov.limit_lookup(&key) {
                Layered::Found(limit) => Some(limit.clone()),
                Layered::Masked => None,
                Layered::Absent => held(self.reads(), &key).map_err(super::store_err)?,
            };
            let in_place = old.as_ref().map_or(0, Limit::at_us);
            if is_untimed(&effect) {
                let now = self.now_us.max(in_place.saturating_add(1));
                left.push(new.at(now).effect());
            } else if in_place == 0 || old.is_none_or(|old| new.supersedes(&old)) {
                left.push(effect);
            }
        }
        *effects = left;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::rsm::dedup::DedupFront;
    use crate::rsm::effect::{QuotaGrant, QuotaKind};
    use crate::rsm::entry::Entry;
    use crate::rsm::planner::kept::KeptOverlay;
    use crate::rsm::planner::{EffectsCommand, Plan, PlanConfig};
    use crate::rsm::state::Committed;
    use crate::rsm::store::{Store, TypedReads};
    use crate::rsm::tests::planner_harness as h;
    use crate::switches::Switches;

    fn grant(queries: i64, at: i64) -> Effect {
        Limit::Grant {
            kind: QuotaKind::Streams,
            tenant: h::TENANT.to_string(),
            grant: QuotaGrant {
                enabled: true,
                max_queries: Some(queries),
                updated_at_us: at,
                ..QuotaGrant::default()
            },
        }
        .effect()
    }

    fn switch(enabled: bool, at_us: i64) -> Effect {
        Limit::Switch {
            switch: Switches::KEY_KV,
            enabled,
            at_us,
        }
        .effect()
    }

    /// What the leader writes of `effects`, over the committed state and the
    /// entries `in_flight`.
    fn written(cell: &h::Cell, in_flight: &[Entry], effects: &[Effect]) -> Vec<Effect> {
        let front = DedupFront::disabled();
        let cmd = EffectsCommand {
            request_id: h::rid(99),
            tenant: h::TENANT.to_string(),
            effects: effects.to_vec(),
        };
        let store = cell.node.store();
        store
            .read(|r| {
                let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
                for e in in_flight {
                    ov.ingest_entry(e);
                }
                ov.mark_cycle_start();
                let now = cell.now();
                let cfg = PlanConfig::default();
                let p = Planner::new(Committed::new(r), now, cfg, &front, None);
                Ok(match p.plan_effects(&mut ov, &cmd) {
                    Ok(Plan::Logged { effects, .. }) => effects,
                    Ok(Plan::Empty(_)) => Vec::new(),
                    other => panic!("planned, not {other:?}"),
                })
            })
            .expect("a read")
    }

    fn entry(cell: &h::Cell, id: u64, effects: Vec<Effect>) -> Entry {
        let cmd = h::effects(id, effects);
        cell.plan_entry(&[cmd], None).expect("an entry")
    }

    /// Two changes of one grant reach a group at the same time, the later one
    /// first. Its sender's check cannot see it: it is in the log and not
    /// applied yet. Until 2026-12-23 whichever came last stayed.
    #[test]
    fn a_later_change_in_flight_is_not_undone() {
        let mut cell = h::Cell::new("limits-in-flight");
        cell.run(&[h::effects(1, vec![grant(1, 10), switch(false, 10)])]);
        // Over the committed rows.
        assert_eq!(written(&cell, &[], &[grant(2, 9)]), vec![]);
        assert_eq!(written(&cell, &[], &[grant(1, 10)]), vec![]);
        assert_eq!(written(&cell, &[], &[grant(2, 20)]), vec![grant(2, 20)]);
        // Over an entry in flight.
        let later = [entry(&cell, 2, vec![grant(3, 30)])];
        assert_eq!(written(&cell, &later, &[grant(2, 20)]), vec![]);
        assert_eq!(written(&cell, &later, &[grant(2, 40)]), vec![grant(2, 40)]);
        // One of a command is left out, the others are written.
        assert_eq!(
            written(&cell, &later, &[grant(2, 20), switch(true, 20)]),
            vec![switch(true, 20)]
        );
        // A removed tenant has no grant in place, however late it was given.
        let purge = Effect::TenantPurge {
            tenant: h::TENANT.to_string(),
        };
        let gone = [entry(&cell, 3, vec![purge])];
        assert_eq!(written(&cell, &gone, &[grant(2, 5)]), vec![grant(2, 5)]);
        assert_eq!(written(&cell, &gone, &[switch(true, 5)]), vec![]);
    }

    /// A value whose time nobody knows gives way. A node of an older release
    /// sends a switch with no time: it is set now, later than what is in place
    /// even when that was set by a clock ahead of this one.
    #[test]
    fn a_switch_with_no_time_is_set_now() {
        let mut cell = h::Cell::new("limits-no-time");
        let plain = |enabled: bool| Effect::FlagSet {
            key: Switches::KEY_KV.to_string(),
            value: format!(r#"{{"enabled":{enabled}}}"#).into_bytes(),
        };
        let now = cell.now();
        assert_eq!(
            written(&cell, &[], &[plain(false)]),
            vec![switch(false, now)]
        );
        cell.run(&[h::effects(1, vec![switch(true, now + 1_000_000)])]);
        assert_eq!(
            written(&cell, &[], &[plain(false)]),
            vec![switch(false, now + 1_000_001)]
        );
        // One that says that its time is not known does not replace it.
        assert_eq!(written(&cell, &[], &[switch(false, 0)]), vec![]);
    }

    /// The overlay the planner keeps between cycles lets go of a limit with the
    /// entry that wrote it, and keeps what a later entry wrote.
    #[test]
    fn a_kept_overlay_lets_go_of_a_limit_that_landed() {
        let cell = h::Cell::new("limits-kept");
        let first = entry(&cell, 1, vec![grant(1, 10), switch(false, 10)]);
        let second = entry(&cell, 2, vec![grant(2, 20)]);
        let all = [(1, Arc::new(first)), (2, Arc::new(second))];
        let store = cell.node.store();
        let (pid, kv) = store
            .read(|r| Ok((r.next_pid()?, r.kv_version_next()?)))
            .expect("a read");
        let mut kept = KeptOverlay::rebuild(&all, 0, pid, kv);
        for applied in 1..=2 {
            kept = kept.advance(&all, applied, pid, kv).expect("advanced");
            let rebuilt = KeptOverlay::rebuild(&all, applied, pid, kv);
            assert_eq!(kept.diff(&rebuilt), None, "entry {applied} landed");
        }
    }
}
