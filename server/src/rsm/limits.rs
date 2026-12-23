//! What a tenant may use, and what an operator has switched off: the grants
//! ([`QuotaKind`]) and the four switches (`crate::switches`), alike in every
//! raft group of a cluster.
//!
//! Each group reads them from its own store: a stream is allowed where its
//! source queue lives, a timer fires where it waits, a node asks its own group
//! what an ephemeral queue may take. So a change has to reach every group.
//! Until 2026-12-23 only the ephemeral switch and grant did. A tenant's stream
//! was refused ("streams not granted for this tenant") in every sub-cluster but
//! the one of the caller's home, and a KV limit or a switch held there only.
//!
//! - **A change** goes to the caller's home, then to every other group and to
//!   the cluster's catalog (`facade/groups/limits.rs`).
//! - **The catalog** keeps the last value of each, in its rows `flag/<switch>`
//!   and `quota/<kind>/<tenant>`. At each report the leader of a sub-cluster
//!   compares them with its own group's ([`level`]) and writes what differs,
//!   on both sides. A sub-cluster that was down, or joined later, has them all
//!   within a report.
//! - **The later change wins**, by the time it was made ([`Limit::at_us`]),
//!   whatever way it came: a group's planner drops one that is not later than
//!   what is in place (`planner/limits.rs`).
//!
//! How much of a limit is used is counted elsewhere: KV rows, bytes and timers
//! by the quota gate (`crate::quota`), streams by each group alone
//! (`max_queries`), a rate by each node.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::rsm::catalog::{flag_key, quota_key, LimitRow};
use crate::rsm::effect::{Effect, QuotaGrant, QuotaKind};
use crate::rsm::facade::{ApiOut, RsmError};
use crate::rsm::store::{
    keys, rows, Keyspace, Reads, Result as StoreResult, StoreError, TypedReads,
};
use crate::switches::Switches;

/// When a change was made, in microseconds: this field of its catalog row, of
/// a switch's stored value and of an answer. As a query parameter it says that
/// a change was made then, in another group: this one takes it as it is.
pub const AT: &str = "updatedAtUs";

/// The kinds of grants.
pub const KINDS: [QuotaKind; 3] = [QuotaKind::Kv, QuotaKind::Ephemeral, QuotaKind::Streams];

/// The switches, by the names of their rows.
pub const SWITCHES: [&str; 4] = [
    Switches::KEY_KV,
    Switches::KEY_TIMERS_SCHEDULE,
    Switches::KEY_TIMERS_FIRE,
    Switches::KEY_EPHEMERAL,
];

/// The route of the KV and timer switches.
pub const KV_TIMERS_ROUTE: &str = "/api/v1/system/kv-timers";

/// The fields of that route's body, each with its switch.
const KV_TIMERS_FIELDS: [(&str, &str); 3] = [
    ("kv", Switches::KEY_KV),
    ("timersSchedule", Switches::KEY_TIMERS_SCHEDULE),
    ("timersFire", Switches::KEY_TIMERS_FIRE),
];

/// The route of the ephemeral switch.
pub const EPHEMERAL_ROUTE: &str = "/api/v1/system/ephemeral";

/// Whether a call changes grants or switches.
pub fn is_change(method: &str, path: &str) -> bool {
    method == "POST"
        && matches!(
            path,
            "/api/v1/resources/quota"
                | "/api/v1/system/quota"
                | "/api/v1/system/quotas"
                | KV_TIMERS_ROUTE
                | EPHEMERAL_ROUTE
        )
}

/// A kind of grant, as the API and the catalog's keys write it.
pub fn kind_name(kind: QuotaKind) -> &'static str {
    match kind {
        QuotaKind::Kv => "kv",
        QuotaKind::Ephemeral => "ephemeral",
        QuotaKind::Streams => "streams",
    }
}

fn kind_of(name: &str) -> Option<QuotaKind> {
    KINDS.into_iter().find(|k| kind_name(*k) == name)
}

/// Which grant or switch: a later change of the same one replaces it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum LimitKey {
    Grant(QuotaKind, String),
    Switch(&'static str),
}

impl LimitKey {
    /// Its row in the cluster's catalog.
    pub fn catalog_key(&self) -> String {
        match self {
            LimitKey::Grant(kind, tenant) => quota_key(kind_name(*kind), tenant),
            LimitKey::Switch(switch) => flag_key(switch),
        }
    }
}

/// A grant or a switch, as one change set it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Limit {
    Grant {
        kind: QuotaKind,
        tenant: String,
        /// Its `updated_at_us` is the time of the change.
        grant: QuotaGrant,
    },
    Switch {
        switch: &'static str,
        enabled: bool,
        at_us: i64,
    },
}

impl Limit {
    pub fn key(&self) -> LimitKey {
        match *self {
            Limit::Grant {
                kind, ref tenant, ..
            } => LimitKey::Grant(kind, tenant.clone()),
            Limit::Switch { switch, .. } => LimitKey::Switch(switch),
        }
    }

    /// When the change was made. 0: nobody knows, an older release did not
    /// write it down. Such a value gives way to any other.
    pub fn at_us(&self) -> i64 {
        match self {
            Limit::Grant { grant, .. } => grant.updated_at_us,
            Limit::Switch { at_us, .. } => *at_us,
        }
    }

    /// The same value, set at `at`.
    pub fn at(mut self, at: i64) -> Limit {
        match &mut self {
            Limit::Grant { grant, .. } => grant.updated_at_us = at,
            Limit::Switch { at_us, .. } => *at_us = at,
        }
        self
    }

    /// Whether both set the same value, at whatever times.
    pub fn same(&self, other: &Limit) -> bool {
        self.clone().at(0) == other.clone().at(0)
    }

    /// Whether this change of a grant or a switch is later than `other`, of the
    /// same one. Of two made in the same microsecond the greater value counts
    /// as the later, so that every group keeps the same one.
    pub fn supersedes(&self, other: &Limit) -> bool {
        (self.at_us(), self) > (other.at_us(), other)
    }

    /// The change that writes it into a group.
    pub fn effect(&self) -> Effect {
        match self {
            Limit::Grant {
                kind,
                tenant,
                grant,
            } => Effect::QuotaSet {
                kind: *kind,
                tenant: tenant.clone(),
                grant: grant.clone(),
            },
            Limit::Switch { switch, .. } => Effect::FlagSet {
                key: switch.to_string(),
                value: self.row().to_string().into_bytes(),
            },
        }
    }

    /// What `effect` sets, when it sets one of these. A group's flags hold
    /// other rows too (the link's, the moves').
    pub fn of_effect(effect: &Effect) -> Option<Limit> {
        match effect {
            Effect::QuotaSet {
                kind,
                tenant,
                grant,
            } => Some(Limit::Grant {
                kind: *kind,
                tenant: tenant.clone(),
                grant: grant.clone(),
            }),
            Effect::FlagSet { key, value } => Limit::of_flag(key, value),
            _ => None,
        }
    }

    /// A group's stored flag, when it is a switch. The value of another is not
    /// read: a standby's leader writes one of those in every entry.
    pub fn of_flag(name: &str, value: &[u8]) -> Option<Limit> {
        if !SWITCHES.contains(&name) {
            return None;
        }
        Limit::switch_of(name, &serde_json::from_slice(value).ok()?)
    }

    fn switch_of(name: &str, value: &Value) -> Option<Limit> {
        Some(Limit::Switch {
            switch: SWITCHES.into_iter().find(|s| *s == name)?,
            enabled: value.get("enabled")?.as_bool()?,
            at_us: at_of(value),
        })
    }

    /// Its catalog row, which is also a switch's stored value. A grant keeps
    /// the field names it always had there, which older releases read.
    pub fn row(&self) -> Value {
        let mut row = match self {
            Limit::Grant { grant, .. } => json!(grant),
            Limit::Switch { enabled, .. } => json!({ "enabled": enabled }),
        };
        row[AT] = json!(self.at_us());
        row
    }

    /// Catalog row `key`, when it is one of these and this release can read
    /// it. A row with no [`AT`] is an older release's, and its time is not
    /// known: that release wrote the ephemeral grants there a moment after the
    /// home had them, and without the message rate, so its `updated_at_us`
    /// would put the poorer value before the whole one.
    pub fn of_row(key: &str, row: &Value) -> Option<Limit> {
        if let Some(name) = key.strip_prefix("flag/") {
            return Limit::switch_of(name, row);
        }
        let (kind, tenant) = key.strip_prefix("quota/")?.split_once('/')?;
        let grant = Limit::Grant {
            kind: kind_of(kind)?,
            tenant: tenant.to_string(),
            grant: QuotaGrant::deserialize(row).ok()?,
        };
        Some(grant.at(at_of(row)))
    }
}

/// When a stored value, a catalog row or an answer says its change was made;
/// 0 when it does not say, as an older release's.
pub fn at_of(value: &Value) -> i64 {
    value.get(AT).and_then(Value::as_i64).unwrap_or(0)
}

/// Whether `effect` turns a switch and does not say when: a node of an older
/// release made it, just now.
pub fn is_untimed(effect: &Effect) -> bool {
    match effect {
        Effect::FlagSet { value, .. } => {
            serde_json::from_slice::<Value>(value).is_ok_and(|v| v.get(AT).is_none())
        }
        _ => false,
    }
}

/// The catalog row of each grant of a tenant that was removed at `at_us`. The
/// catalog never deletes a row, so this one says that there is no grant: an
/// earlier one, which a sub-cluster that was down still holds, does not come
/// back. To an older release it reads as a grant that allows nothing.
pub fn removed_row(at_us: i64) -> Value {
    let mut row = json!(QuotaGrant {
        updated_at_us: at_us,
        ..QuotaGrant::default()
    });
    row[AT] = json!(at_us);
    row["removed"] = json!(true);
    row
}

/// Whether a catalog row is [`removed_row`]'s.
pub fn is_removed(row: &Value) -> bool {
    row.get("removed").and_then(Value::as_bool) == Some(true)
}

// ---------------------------------------------------------------------------
// The calls
// ---------------------------------------------------------------------------

/// The answer to a call that asks for something wrong.
pub type Refused = Result<ApiOut, RsmError>;

fn rejected(code: &str, message: impl std::fmt::Display) -> Refused {
    Err(RsmError::Rejected {
        code: code.to_string(),
        message: message.to_string(),
    })
}

fn refused(status: u16, answer: Value) -> Refused {
    Ok(ApiOut::json(status, answer.to_string()))
}

fn wrong(what: &str) -> Refused {
    refused(400, json!({ "error": what }))
}

/// A grant or a removal that names a reserved tenant
/// ([`crate::config::is_reserved_tenant`]) is refused whoever asks: the owners
/// of those tenants act on them in-process and never through a route.
fn reserved_tenant(tenant: &str) -> Refused {
    refused(
        403,
        json!({
            "success": false,
            "error": format!("tenant {} is reserved: no route acts on it", tenant.trim()),
            "code": "reserved_tenant",
        }),
    )
}

fn body_json(body: &[u8]) -> Result<Value, Refused> {
    serde_json::from_slice(body).map_err(|e| rejected("bad_body", e))
}

/// The end of the year 9999. No change was made after it, and there is room
/// for a later one ([`step`]).
const LAST_US: i64 = 253_402_300_799_999_999;

/// When a call says that its change was made: [`AT`] in its query. None: now.
pub fn made_at(in_query: Option<&str>) -> Result<Option<i64>, Refused> {
    let Some(at) = in_query else {
        return Ok(None);
    };
    match at.parse::<i64>() {
        Ok(at) if (1..=LAST_US).contains(&at) => Ok(Some(at)),
        _ => Err(rejected(
            "bad_request",
            format!("{AT} must be a time in microseconds since 1970"),
        )),
    }
}

/// What a call ([`is_change`]) asks to set, with no time yet. A grant is
/// `caller`'s when the body names no tenant.
///
/// The group that writes a change and the router that tells the catalog of it
/// both read the body here. Until 2026-12-23 the router had a reader of its
/// own, with other field names, and the message rate of an ephemeral grant was
/// lost on its way to the other sub-clusters.
pub fn asked(path: &str, caller: &str, body: &[u8]) -> Result<Vec<Limit>, Refused> {
    let body = body_json(body)?;
    match path {
        KV_TIMERS_ROUTE => kv_timers_asked(&body),
        EPHEMERAL_ROUTE => match body.get("enabled").and_then(Value::as_bool) {
            Some(enabled) => Ok(vec![Limit::Switch {
                switch: Switches::KEY_EPHEMERAL,
                enabled,
                at_us: 0,
            }]),
            None => Err(wrong("enabled (boolean) is required")),
        },
        _ => Ok(vec![grant_asked(caller, &body)?]),
    }
}

fn kv_timers_asked(body: &Value) -> Result<Vec<Limit>, Refused> {
    let Some(fields) = body.as_object() else {
        return Err(wrong("object required"));
    };
    let mut asked = Vec::new();
    for (field, switch) in KV_TIMERS_FIELDS {
        let Some(value) = fields.get(field) else {
            continue;
        };
        let Some(enabled) = value.as_bool() else {
            return Err(wrong(&format!("{field} must be a boolean")));
        };
        asked.push(Limit::Switch {
            switch,
            enabled,
            at_us: 0,
        });
    }
    if asked.is_empty() {
        return Err(wrong(
            "at least one of kv, timersSchedule, timersFire (boolean) is required",
        ));
    }
    Ok(asked)
}

fn grant_asked(caller: &str, body: &Value) -> Result<Limit, Refused> {
    let tenant = body
        .get("tenant")
        .or_else(|| body.get("tenantId"))
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .unwrap_or(caller);
    if crate::config::is_reserved_tenant(tenant) {
        return Err(reserved_tenant(tenant));
    }
    let Some(kind) = body.get("kind").and_then(Value::as_str).and_then(kind_of) else {
        return Err(wrong("kind must be kv, ephemeral, or streams"));
    };
    let whole = |camel: &str, snake: &str| -> Result<Option<i64>, Refused> {
        let Some(v) = body.get(camel).or_else(|| body.get(snake)) else {
            return Ok(None);
        };
        match v.as_i64().filter(|n| *n >= 0) {
            Some(n) => Ok(Some(n)),
            None => Err(rejected(
                "bad_request",
                format!("{camel} must be non-negative"),
            )),
        }
    };
    let small = |camel: &str, snake: &str| -> Result<Option<i32>, Refused> {
        let Some(n) = whole(camel, snake)? else {
            return Ok(None);
        };
        match i32::try_from(n) {
            Ok(n) => Ok(Some(n)),
            Err(_) => Err(rejected("bad_request", format!("{camel} is too large"))),
        }
    };
    Ok(Limit::Grant {
        kind,
        tenant: tenant.to_string(),
        grant: QuotaGrant {
            enabled: body.get("enabled").and_then(Value::as_bool).unwrap_or(true),
            max_rows: whole("maxRows", "max_rows")?,
            max_bytes: whole("maxBytes", "max_bytes")?,
            max_timers: whole("maxTimers", "max_timers")?,
            max_timer_horizon_s: whole("maxTimerHorizonSeconds", "max_timer_horizon_s")?,
            max_reads_per_sec: small("maxReadsPerSecond", "max_reads_per_sec")?,
            max_writes_per_sec: small("maxWritesPerSecond", "max_writes_per_sec")?,
            max_queues: small("maxQueues", "max_queues")?,
            max_msgs_per_sec: small("maxMessagesPerSecond", "max_msgs_per_sec")?,
            max_queries: whole("maxQueries", "max_queries")?,
            updated_at_us: 0,
        },
    })
}

/// The answer to a call that set a grant: its fields under the names the call
/// uses.
pub fn grant_answer(kind: QuotaKind, tenant: &str, grant: &QuotaGrant) -> Value {
    json!({
        "success": true,
        "tenant": tenant,
        "kind": kind_name(kind),
        "enabled": grant.enabled,
        "maxRows": grant.max_rows,
        "maxBytes": grant.max_bytes,
        "maxTimers": grant.max_timers,
        "maxTimerHorizonSeconds": grant.max_timer_horizon_s,
        "maxReadsPerSecond": grant.max_reads_per_sec,
        "maxWritesPerSecond": grant.max_writes_per_sec,
        "maxQueues": grant.max_queues,
        "maxMessagesPerSecond": grant.max_msgs_per_sec,
        "maxQueries": grant.max_queries,
    })
}

/// Whom `DELETE /api/v1/resources/tenant` removes: the tenant its query names
/// (`in_query`), else the one its body names, else `caller`.
pub fn tenant_to_remove(
    caller: &str,
    in_query: Option<String>,
    body: &[u8],
) -> Result<String, Refused> {
    let in_body = if body.iter().all(u8::is_ascii_whitespace) {
        None
    } else {
        let body = body_json(body)?;
        body.get("tenant")
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let tenant = in_query.or(in_body).unwrap_or_else(|| caller.to_string());
    if tenant == crate::config::DEFAULT_TENANT {
        return Err(refused(
            400,
            json!({"success": false, "error": "refusing to purge the default tenant"}),
        ));
    }
    if crate::config::is_reserved_tenant(&tenant) {
        return Err(reserved_tenant(&tenant));
    }
    Ok(tenant)
}

// ---------------------------------------------------------------------------
// A group's store
// ---------------------------------------------------------------------------

/// What a group's store holds under `key`.
pub fn held<R: Reads + ?Sized>(r: &R, key: &LimitKey) -> StoreResult<Option<Limit>> {
    Ok(match key {
        LimitKey::Grant(kind, tenant) => r.quota(*kind, tenant)?.map(|grant| Limit::Grant {
            kind: *kind,
            tenant: tenant.clone(),
            grant,
        }),
        LimitKey::Switch(switch) => r.flag(switch)?.and_then(|v| Limit::of_flag(switch, &v)),
    })
}

/// Every grant and switch a group's store holds.
pub fn held_in<R: Reads + ?Sized>(r: &R) -> StoreResult<Vec<Limit>> {
    let mut out = Vec::new();
    for switch in SWITCHES {
        out.extend(held(r, &LimitKey::Switch(switch))?);
    }
    let mut unread = false;
    r.scan_raw(Keyspace::Quotas, &[], &[], usize::MAX, &mut |key, value| {
        match (keys::quota_parts(key), rows::quota_decode(value)) {
            (Some((kind, tenant)), Ok(grant)) => out.push(Limit::Grant {
                kind,
                tenant,
                grant,
            }),
            _ => unread = true,
        }
        !unread
    })?;
    if unread {
        return Err(StoreError::corrupt(Keyspace::Quotas, "quota row"));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// What to write
// ---------------------------------------------------------------------------

/// What a group does with a call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    /// What it writes, each with its time.
    pub write: Vec<Limit>,
    /// The time of what is in place then: of several, the latest.
    pub at_us: i64,
    /// Whether a later change, to another value, stays in place.
    pub superseded: bool,
}

/// What a group does with the changes `asked` of it, where `held` is in place
/// for each of them.
///
/// `made_at` is the time of a change that another group has already taken: it
/// is written where it is later than what is in place. A new change (`None`)
/// is always written, and is always later: a clock that is behind the one that
/// set what is in place does not lose it.
pub fn step(asked: Vec<Limit>, held: &[Option<Limit>], made_at: Option<i64>, now_us: i64) -> Step {
    let Some(made_at) = made_at else {
        let last = held.iter().flatten().map(Limit::at_us).max().unwrap_or(0);
        let at_us = now_us.max(last.saturating_add(1));
        return Step {
            write: asked.into_iter().map(|l| l.at(at_us)).collect(),
            at_us,
            superseded: false,
        };
    };
    let mut step = Step {
        write: Vec::new(),
        at_us: made_at,
        superseded: false,
    };
    for (new, held) in asked.into_iter().zip(held) {
        let new = new.at(made_at);
        match held {
            Some(old) if old.at_us() > 0 && !new.supersedes(old) => {
                step.at_us = step.at_us.max(old.at_us());
                step.superseded |= !new.same(old);
            }
            _ => step.write.push(new),
        }
    }
    step
}

/// What a report writes so that a group's store and the catalog say the same.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Level {
    /// Later in the catalog, or only there: for the group.
    pub to_store: Vec<Limit>,
    /// Later in the group, or only there: for the catalog, each with the
    /// version of the row it replaces (0: there is none).
    pub to_catalog: Vec<(Limit, u64)>,
}

/// Compare what a group's store holds with the catalog's rows, by their keys.
/// Of two values whose times nobody knows (an older release's) the catalog's
/// wins, so that every group ends with the same one.
pub fn level<'a>(
    held: &[Limit],
    rows: impl IntoIterator<Item = (&'a String, &'a LimitRow)>,
) -> Level {
    let mut out = Level::default();
    let mut held: BTreeMap<String, &Limit> = held
        .iter()
        .map(|limit| (limit.key().catalog_key(), limit))
        .collect();
    for (key, row) in rows {
        let mine = held.remove(key);
        match (mine, Limit::of_row(key, &row.value)) {
            (Some(mine), Some(theirs)) => {
                if mine.at_us() > 0 && mine.supersedes(&theirs) {
                    out.to_catalog.push((mine.clone(), row.version));
                } else if *mine != theirs {
                    out.to_store.push(theirs);
                }
            }
            (Some(mine), None) => out.to_catalog.push((mine.clone(), row.version)),
            // A removed tenant's grant is not written where there is none.
            (None, Some(theirs)) if !is_removed(&row.value) => out.to_store.push(theirs),
            (None, _) => {}
        }
    }
    out.to_catalog
        .extend(held.into_values().map(|mine| (mine.clone(), 0)));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rsm::catalog::{CatalogCopy, CatalogRow};

    const EVERY_FIELD: &str = r#"{
        "tenant": "acme", "kind": "ephemeral", "enabled": true,
        "maxRows": 1, "maxBytes": 2, "maxTimers": 3, "maxTimerHorizonSeconds": 4,
        "maxReadsPerSecond": 5, "maxWritesPerSecond": 6, "maxQueues": 7,
        "maxMessagesPerSecond": 8, "maxQueries": 9
    }"#;

    fn grant(tenant: &str, queries: i64, at: i64) -> Limit {
        Limit::Grant {
            kind: QuotaKind::Streams,
            tenant: tenant.to_string(),
            grant: QuotaGrant {
                enabled: true,
                max_queries: Some(queries),
                updated_at_us: at,
                ..QuotaGrant::default()
            },
        }
    }

    fn switch(enabled: bool, at_us: i64) -> Limit {
        Limit::Switch {
            switch: Switches::KEY_TIMERS_FIRE,
            enabled,
            at_us,
        }
    }

    fn catalog(rows: &[(&Limit, u64)]) -> BTreeMap<String, LimitRow> {
        rows.iter()
            .map(|(limit, version)| {
                let row = LimitRow {
                    value: limit.row(),
                    version: *version,
                };
                (limit.key().catalog_key(), row)
            })
            .collect()
    }

    /// Every field of a grant reaches the catalog and comes back from it. Until
    /// 2026-12-23 the router read the call a second time, looking for
    /// `maxMsgsPerSec`, `maxReadsPerSec`, `maxWritesPerSec` and
    /// `maxTimerHorizonS`: none of the four reached another sub-cluster.
    #[test]
    fn every_field_of_a_grant_survives_the_catalog() {
        let asked = asked("/api/v1/resources/quota", "other", EVERY_FIELD.as_bytes())
            .expect("a good call")
            .remove(0)
            .at(77);
        let Limit::Grant { tenant, grant, .. } = &asked else {
            panic!("a grant, not {asked:?}");
        };
        assert_eq!(tenant, "acme");
        assert_eq!(
            *grant,
            QuotaGrant {
                enabled: true,
                max_rows: Some(1),
                max_bytes: Some(2),
                max_timers: Some(3),
                max_timer_horizon_s: Some(4),
                max_reads_per_sec: Some(5),
                max_writes_per_sec: Some(6),
                max_queues: Some(7),
                max_msgs_per_sec: Some(8),
                max_queries: Some(9),
                updated_at_us: 77,
            }
        );
        let back = Limit::of_row("quota/ephemeral/acme", &asked.row());
        assert_eq!(back.as_ref(), Some(&asked));
        assert_eq!(Limit::of_effect(&asked.effect()).as_ref(), Some(&asked));

        let off = switch(false, 78);
        let key = off.key().catalog_key();
        assert_eq!(key, "flag/timers_fire_enabled");
        assert_eq!(Limit::of_row(&key, &off.row()).as_ref(), Some(&off));
        assert_eq!(Limit::of_effect(&off.effect()).as_ref(), Some(&off));
        // The other flags of a group are not limits.
        let other = Effect::FlagSet {
            key: crate::rsm::link::FLAG_ROLE.to_string(),
            value: br#"{"enabled":true}"#.to_vec(),
        };
        assert_eq!(Limit::of_effect(&other), None);
        assert_eq!(Limit::of_row("home/acme", &json!({"enabled": true})), None);
    }

    /// A mistake in a call is answered as it always was.
    #[test]
    fn a_wrong_call_is_refused_and_says_what_is_wrong() {
        let says = |path: &str, body: &str| match asked(path, "acme", body.as_bytes()) {
            Ok(limits) => panic!("refused, not {limits:?}"),
            Err(Ok(out)) => (out.status.to_string(), out.body),
            Err(Err(RsmError::Rejected { code, message })) => (code, message),
            Err(Err(e)) => panic!("rejected, not {e:?}"),
        };
        let quota = "/api/v1/resources/quota";
        for (path, body, code, part) in [
            (quota, "{", "bad_body", ""),
            (quota, r#"{"kind":"tables"}"#, "400", "kind must be"),
            (
                quota,
                r#"{"kind":"kv","maxRows":-1}"#,
                "bad_request",
                "maxRows must be non-negative",
            ),
            (
                quota,
                r#"{"kind":"kv","maxQueues":3000000000}"#,
                "bad_request",
                "maxQueues is too large",
            ),
            (
                quota,
                r#"{"kind":"kv","tenant":"00000000-0000-0000-0000-00000000fffd"}"#,
                "403",
                "reserved_tenant",
            ),
            (KV_TIMERS_ROUTE, "[]", "400", "object required"),
            (KV_TIMERS_ROUTE, "{}", "400", "at least one of kv"),
            (
                KV_TIMERS_ROUTE,
                r#"{"kv":1}"#,
                "400",
                "kv must be a boolean",
            ),
            (EPHEMERAL_ROUTE, "{}", "400", "enabled (boolean)"),
        ] {
            let (said, text) = says(path, body);
            assert_eq!(said, code, "{path} {body}: {text}");
            assert!(text.contains(part), "{path} {body}: {text}");
        }
        assert_eq!(made_at(None).ok(), Some(None));
        assert_eq!(made_at(Some("77")).ok(), Some(Some(77)));
        for at in ["", "soon", "0", "-5", "9223372036854775807"] {
            assert!(made_at(Some(at)).is_err(), "{at:?} is no time");
        }
    }

    /// The later change wins, whichever comes last. Two of the same moment are
    /// ordered by their values, the same way in every group.
    #[test]
    fn the_later_change_wins() {
        let (old, new) = (grant("acme", 5, 10), grant("acme", 1, 20));
        assert!(new.supersedes(&old));
        assert!(!old.supersedes(&new));
        assert!(!new.supersedes(&new));
        let (on, off) = (switch(true, 10), switch(false, 10));
        assert!(on.supersedes(&off));
        assert!(!off.supersedes(&on));
        assert!(switch(false, 11).supersedes(&on));
        assert!(grant("acme", 5, 10).same(&grant("acme", 5, 99)));
        assert!(!grant("acme", 5, 10).same(&grant("acme", 6, 10)));
    }

    /// A new change is later than what is in place, also when the clock of the
    /// node that takes it is behind.
    #[test]
    fn a_new_change_is_always_written() {
        let held = [Some(grant("acme", 5, 1_000))];
        let out = step(vec![grant("acme", 1, 0)], &held, None, 900);
        assert_eq!(out.write, vec![grant("acme", 1, 1_001)]);
        assert_eq!((out.at_us, out.superseded), (1_001, false));
        let out = step(vec![grant("acme", 1, 0)], &[None], None, 900);
        assert_eq!(out.write, vec![grant("acme", 1, 900)]);
    }

    /// A change that comes from another group is written where it is the later
    /// one, and says so where it is not.
    #[test]
    fn a_change_of_another_group_never_undoes_a_later_one() {
        let ask = |held: Option<Limit>| step(vec![grant("acme", 1, 0)], &[held], Some(50), 900);
        let whole = Step {
            write: vec![grant("acme", 1, 50)],
            at_us: 50,
            superseded: false,
        };
        assert_eq!(ask(None), whole);
        assert_eq!(ask(Some(grant("acme", 5, 49))), whole);
        // Nobody knows when this one was made.
        assert_eq!(ask(Some(grant("acme", 5, 0))), whole);
        let nothing = |at_us, superseded| Step {
            write: Vec::new(),
            at_us,
            superseded,
        };
        assert_eq!(ask(Some(grant("acme", 1, 50))), nothing(50, false));
        assert_eq!(ask(Some(grant("acme", 1, 60))), nothing(60, false));
        assert_eq!(ask(Some(grant("acme", 5, 60))), nothing(60, true));
    }

    /// A report writes only what differs, each way the later change.
    #[test]
    fn a_report_brings_the_later_change_to_both_sides() {
        let held = [
            grant("alike", 1, 10),
            grant("later-here", 2, 20),
            grant("later-there", 1, 10),
            grant("only-here", 4, 40),
            switch(true, 0),
        ];
        let there = [
            grant("alike", 1, 10),
            grant("later-here", 1, 10),
            grant("later-there", 3, 30),
            grant("only-there", 5, 50),
            switch(false, 0),
        ];
        let rows: Vec<(&Limit, u64)> = there.iter().zip(1..).collect();
        let out = level(&held, &catalog(&rows));
        assert_eq!(
            out.to_catalog,
            vec![
                (grant("later-here", 2, 20), 2),
                (grant("only-here", 4, 40), 0)
            ]
        );
        assert_eq!(
            out.to_store,
            vec![
                switch(false, 0),
                grant("later-there", 3, 30),
                grant("only-there", 5, 50)
            ]
        );
        // Both sides written, there is nothing left to do.
        let mut held = held.to_vec();
        for limit in out.to_store {
            held.retain(|h| h.key() != limit.key());
            held.push(limit);
        }
        let mut rows = catalog(&rows);
        for (limit, version) in out.to_catalog {
            let row = LimitRow {
                value: limit.row(),
                version: version + 100,
            };
            rows.insert(limit.key().catalog_key(), row);
        }
        assert_eq!(level(&held, &rows), Level::default());
    }

    /// The grant of a removed tenant does not come back from a sub-cluster
    /// that was down, and none is written where there is none. A grant given
    /// after the removal counts.
    #[test]
    fn a_removed_tenants_grant_does_not_come_back() {
        let key = grant("acme", 1, 0).key().catalog_key();
        let row = LimitRow {
            value: removed_row(30),
            version: 7,
        };
        assert!(is_removed(&row.value));
        let rows = BTreeMap::from([(key, row)]);
        assert_eq!(level(&[], &rows), Level::default());
        let out = level(&[grant("acme", 1, 20)], &rows);
        assert!(out.to_catalog.is_empty(), "{out:?}");
        let [Limit::Grant { grant: left, .. }] = &out.to_store[..] else {
            panic!("one grant, not {out:?}");
        };
        assert!(!left.enabled, "it allows nothing: {left:?}");
        assert_eq!(left.updated_at_us, 30);
        let again = grant("acme", 1, 40);
        assert!(!is_removed(&again.row()));
        let out = level(std::slice::from_ref(&again), &rows);
        assert_eq!((out.to_store, out.to_catalog), (vec![], vec![(again, 7)]));
    }

    /// The catalog rows an older release wrote: without the message rate, and
    /// stamped a moment after the grant itself. The grant wins.
    #[test]
    fn a_row_of_an_older_release_gives_way() {
        let whole = asked("/api/v1/resources/quota", "acme", EVERY_FIELD.as_bytes())
            .expect("a good call")
            .remove(0)
            .at(100);
        let mut old = whole.clone().at(105).row();
        let fields = old.as_object_mut().expect("an object");
        fields.remove(AT);
        fields.insert("max_msgs_per_sec".to_string(), Value::Null);
        let key = whole.key().catalog_key();
        let rows = BTreeMap::from([(
            key,
            LimitRow {
                value: old,
                version: 3,
            },
        )]);
        let out = level(std::slice::from_ref(&whole), &rows);
        assert_eq!((out.to_store, out.to_catalog), (vec![], vec![(whole, 3)]));
        // A group with none takes it until the whole one is there.
        assert_eq!(level(&[], &rows).to_store.len(), 1);
    }

    /// A node's copy of the catalog keeps every grant and switch. The file that
    /// an older release left has only the ephemeral ones: the node asks for all
    /// rows again.
    #[test]
    fn a_catalog_copy_keeps_every_limit_and_an_older_file_is_read_again() {
        let limits = [grant("acme", 3, 10), switch(false, 11)];
        let rows: Vec<CatalogRow> = limits
            .iter()
            .zip(5..)
            .map(|(limit, version)| CatalogRow {
                key: limit.key().catalog_key(),
                value: limit.row(),
                version,
            })
            .collect();
        let mut copy = CatalogCopy::default();
        assert!(copy.apply(&rows));
        assert_eq!(level(&limits, copy.limits.iter()), Level::default());
        assert_eq!(copy.version, 6);

        let dir = std::env::temp_dir().join(format!("queen-limits-copy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a folder");
        let path = dir.join("catalog.json");
        copy.save(&path).expect("save");
        assert_eq!(CatalogCopy::load(&path).as_ref(), Some(&copy));
        let mut file: Value =
            serde_json::from_slice(&std::fs::read(&path).expect("the file")).expect("json");
        file.as_object_mut().expect("an object").remove("limits");
        std::fs::write(&path, file.to_string()).expect("write");
        let old = CatalogCopy::load(&path).expect("an older file is read");
        assert_eq!(old.version, 0, "and all rows are asked for again");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
