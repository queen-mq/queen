//! WP-2.2 — KV on the RSM: the planner and apply against a real store (the
//! [`Cell`] harness: plan a cycle, apply its entry, take a durable point), the
//! KV semantic cases ported one by one, the receiver's pass 1, the expiry
//! index and the leader sweep, the outcome codec, and I2's determinism.
//!
//! A call goes through [`call`] exactly as the facade makes it: validated by
//! `parse_ops`, planned + applied when it writes, then rendered off the store
//! at `max(wall, last_now)` — so every answer asserted here is the wire answer.
//!
//! The sweep of a group that holds expired rows of a namespace that is not
//! active there is `kv/moved.rs`.

use serde_json::{json, Value};

use crate::rsm::effect::Effect;
use crate::rsm::entry::{
    decode_entry, encode_entry, Entry, KvGot, KvOpOutcome, KvOutcome, KvPrecondition, KvReason,
    KvWrite, Outcome,
};
use crate::rsm::planner::kv::{
    max_value_bytes, namespaces_of, page_of, parse_ops, precondition_detail, render_call, ts_jsonb,
    ts_list, KvInvalid, MAX_READ_BYTES, MAX_VALUE_BYTES_DEFAULT,
};
use crate::rsm::planner::{KvCommand, KvOp, Plan};
use crate::rsm::store::rows::KvRow;
use crate::rsm::store::{Keyspace, Reads, Store, TypedReads};

use super::planner_harness::{rid, txn, Cell, Cmd, BASE_US, TENANT};

mod moved;
mod steps;

const SEC: i64 = 1_000_000;
/// LMDB's default key ceiling, what the store reports.
const MAX_KEY: usize = 511;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn ops_for(tenant: &str, v: &Value) -> Vec<KvOp> {
    parse_ops(
        v.as_array().expect("an op array"),
        tenant,
        false,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .unwrap_or_else(|e| panic!("invalid ops {v}: {e:?}"))
}

fn kv_cmd(id: u64, v: Value) -> Cmd {
    Cmd::Kv(KvCommand {
        request_id: rid(id),
        tenant: TENANT.into(),
        ops: ops_for(TENANT, &v),
    })
}

enum Answer {
    Results(Vec<Value>),
    Precondition(Value),
}

/// One KV call of `tenant`, as the facade makes it.
fn call_as(cell: &mut Cell, tenant: &str, id: u64, v: Value) -> Answer {
    let ops = ops_for(tenant, &v);
    let pre: Vec<KvOpOutcome> = if ops.iter().any(KvOp::is_planned) {
        let cmd = Cmd::Kv(KvCommand {
            request_id: rid(id),
            tenant: tenant.into(),
            ops: ops.clone(),
        });
        let cycle = cell.run(&[cmd]);
        let o = match cycle.outcome(0) {
            Outcome::Kv(o) => o,
            other => panic!("a kv call answered {other:?}"),
        };
        if let Some(f) = &o.failed {
            let detail = precondition_detail(&ops, f);
            return Answer::Precondition(serde_json::from_str(&detail).expect("detail JSON"));
        }
        assert_eq!(o.results.len(), ops.len(), "index-aligned (§6.4)");
        o.results
    } else {
        vec![KvOpOutcome::Deferred; ops.len()]
    };
    let wall = cell.now();
    let out = cell
        .node
        .store()
        .read(|r| {
            let now = wall.max(r.last_now_us()?);
            render_call(r, tenant, &ops, &pre, now)
        })
        .expect("render");
    Answer::Results(out)
}

fn results(cell: &mut Cell, id: u64, v: Value) -> Vec<Value> {
    match call_as(cell, TENANT, id, v) {
        Answer::Results(r) => r,
        Answer::Precondition(d) => panic!("unexpected lost precondition: {d}"),
    }
}

fn one(cell: &mut Cell, id: u64, op: Value) -> Value {
    results(cell, id, json!([op])).remove(0)
}

fn applied(r: &Value) -> bool {
    r["applied"] == Value::Bool(true)
}

fn reason(r: &Value) -> &str {
    r["reason"].as_str().unwrap_or("<none>")
}

fn version(r: &Value) -> u64 {
    r["version"].as_u64().unwrap_or(0)
}

fn keys_of(rows: &Value) -> Vec<String> {
    rows.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|r| r["key"].as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

fn row(cell: &Cell, ns: &str, key: &str) -> Option<KvRow> {
    cell.node
        .store()
        .read(|r| r.kv(TENANT, ns, key))
        .expect("read")
}

fn count(cell: &Cell, ks: Keyspace) -> u64 {
    cell.node.store().read(|r| r.count(ks)).expect("count")
}

fn refused(v: Value) -> KvInvalid {
    parse_ops(
        v.as_array().unwrap(),
        TENANT,
        false,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .expect_err("the call must be refused")
}

// ---------------------------------------------------------------------------
// The basics
// ---------------------------------------------------------------------------

#[test]
fn a_put_is_read_back_and_a_second_put_keeps_the_lineage() {
    let mut c = Cell::new("kv-put-get");
    let p1 = one(
        &mut c,
        1,
        json!({"op":"put","ns":"orders","key":"o/1","value":{"n":1},"forever":true}),
    );
    assert!(applied(&p1), "{p1}");
    assert_eq!(p1["op"], "put");
    assert_eq!(
        p1["value"],
        json!({"n":1}),
        "an applied put answers its own value"
    );
    let v1 = version(&p1);
    assert!(v1 > 0, "0 is the version of an absent key");

    let g = one(&mut c, 2, json!({"op":"get","ns":"orders","key":"o/1"}));
    assert_eq!(g["found"], true);
    assert_eq!(g["value"], json!({"n":1}));
    assert_eq!(version(&g), v1);
    assert_eq!(g["expiresAt"], Value::Null, "forever");
    assert!(g["updatedAt"].as_str().unwrap().ends_with("+00:00"));

    let born = row(&c, "orders", "o/1").unwrap().created_at_us;
    c.advance(5 * SEC);
    let p2 = one(
        &mut c,
        3,
        json!({"op":"put","ns":"orders","key":"o/1","value":{"n":2},"ttlSeconds":60}),
    );
    assert!(applied(&p2));
    let v2 = version(&p2);
    assert!(v2 != v1 && v2 > 0);
    let r = row(&c, "orders", "o/1").unwrap();
    assert_eq!(r.created_at_us, born, "a live row keeps its birthday");
    assert_eq!(r.version, v2);
    assert_eq!(r.expires_at_us, Some(r.updated_at_us + 60 * SEC));
    assert_eq!(count(&c, Keyspace::KvExpiry), 1, "the TTL'd row is indexed");

    // A put never inherits the expiry: to forever drops the index row.
    let p3 = one(
        &mut c,
        4,
        json!({"op":"put","ns":"orders","key":"o/1","value":null,"forever":true}),
    );
    assert!(applied(&p3));
    assert_eq!(p3["value"], Value::Null);
    assert_eq!(count(&c, Keyspace::KvExpiry), 0);
    let g = one(&mut c, 5, json!({"op":"get","ns":"orders","key":"o/1"}));
    assert_eq!(g["found"], true, "null is a legal value, not an absent key");
    assert_eq!(g["value"], Value::Null);

    // Plain delete: applied, answers the removed value and version.
    let d = one(&mut c, 6, json!({"op":"delete","ns":"orders","key":"o/1"}));
    assert!(applied(&d));
    assert_eq!(version(&d), version(&p3));
    assert!(row(&c, "orders", "o/1").is_none());
    let d2 = one(&mut c, 7, json!({"op":"delete","ns":"orders","key":"o/1"}));
    assert!(!applied(&d2) && reason(&d2) == "absent" && version(&d2) == 0);
}

#[test]
fn exactly_one_put_if_absent_wins_inside_one_cycle() {
    // The planner is the one serial point here, and the overlay makes the
    // second command of the SAME cycle see the first.
    let mut c = Cell::new("kv-race");
    let cmds: Vec<Cmd> = (0..8u64)
        .map(|i| {
            kv_cmd(
                100 + i,
                json!([{"op":"putIfAbsent","ns":"race","key":"order-9f1",
                         "value":{"holder":i},"ttlSeconds":60}]),
            )
        })
        .collect();
    let cycle = c.run(&cmds);
    let outs: Vec<KvWrite> = (0..8)
        .map(|i| match cycle.outcome(i) {
            Outcome::Kv(o) => match &o.results[0] {
                KvOpOutcome::Write(w) => w.clone(),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        })
        .collect();
    let winners: Vec<usize> = (0..8).filter(|i| outs[*i].applied).collect();
    assert_eq!(winners, vec![0], "exactly one winner, the first planned");
    for (i, l) in outs.iter().enumerate().skip(1) {
        assert_eq!(l.reason, Some(KvReason::Exists), "loser {i}");
        assert_eq!(
            l.version, outs[0].version,
            "the loser carries the winner's version"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(l.value.as_ref().expect("value")).unwrap(),
            json!({"holder":0}),
            "and the winner's value (§5.3: no second round trip)"
        );
    }
    // The losers wrote nothing and were not logged.
    assert!(matches!(cycle.plan(1), Ok(Plan::Empty(_))));
    assert_eq!(count(&c, Keyspace::Kv), 1);
}

#[test]
fn expect_positive_never_creates() {
    let mut c = Cell::new("kv-expect");
    let r = one(
        &mut c,
        1,
        json!({"op":"put","ns":"kvexp","key":"ghost","value":{"x":1},
               "ttlSeconds":60,"expect":90101}),
    );
    assert!(!applied(&r) && reason(&r) == "absent", "{r}");
    assert_eq!(version(&r), 0);
    assert_eq!(r["value"], Value::Null);
    assert!(
        row(&c, "kvexp", "ghost").is_none(),
        "§5.3: the pure-UPDATE branch creates nothing"
    );

    let d = one(
        &mut c,
        2,
        json!({"op":"delete","ns":"kvexp","key":"ghost2","expect":90101}),
    );
    assert!(!applied(&d) && reason(&d) == "absent", "{d}");
    assert_eq!(count(&c, Keyspace::Kv), 0);

    // delete expect:0 on an absent key: idempotent success, version 0.
    let d0 = one(
        &mut c,
        3,
        json!({"op":"delete","ns":"kvexp","key":"ghost3","expect":0}),
    );
    assert!(
        applied(&d0) && version(&d0) == 0 && d0["value"] == Value::Null,
        "{d0}"
    );
}

#[test]
fn an_expired_key_reads_as_absent_and_put_if_absent_resurrects_it() {
    let mut c = Cell::new("kv-expired");
    let w = one(
        &mut c,
        1,
        json!({"op":"put","ns":"kvexpiry","key":"k1","value":{"v":1},"ttlSeconds":1}),
    );
    assert!(applied(&w));
    let v0 = version(&w);
    let created0 = row(&c, "kvexpiry", "k1").unwrap().created_at_us;

    c.advance(10 * SEC);
    let g = one(&mut c, 2, json!({"op":"get","ns":"kvexpiry","key":"k1"}));
    assert_eq!(g["found"], false, "§5.7: expired is absent: {g}");
    assert!(
        row(&c, "kvexpiry", "k1").is_some(),
        "the physical row is still there: the predicate is under test, not the sweep"
    );

    let m = one(
        &mut c,
        3,
        json!({"op":"getMany","ns":"kvexpiry","keys":["k1","never-written"]}),
    );
    assert!(keys_of(&m["rows"]).is_empty(), "{m}");
    assert_eq!(
        m["missing"],
        json!(["k1", "never-written"]),
        "absence is a datum"
    );
    assert_eq!(m["truncated"], false);

    let p = one(
        &mut c,
        4,
        json!({"op":"getPrefix","ns":"kvexpiry","prefix":"k"}),
    );
    assert!(keys_of(&p["rows"]).is_empty(), "{p}");

    // A CAS against the dead lineage cannot win either.
    let cas = one(
        &mut c,
        5,
        json!({"op":"put","ns":"kvexpiry","key":"k1","value":1,"ttlSeconds":60,"expect":v0}),
    );
    assert!(!applied(&cas) && reason(&cas) == "absent", "{cas}");

    // Resurrection: expect:0 wins against an expired-but-unpruned row and
    // starts a NEW lineage.
    let r = one(
        &mut c,
        6,
        json!({"op":"putIfAbsent","ns":"kvexpiry","key":"k1","value":{"v":2},"ttlSeconds":60}),
    );
    assert!(applied(&r), "{r}");
    assert_eq!(r["op"], "putIfAbsent");
    assert!(
        version(&r) > v0,
        "a fresh version, never an old one re-issued"
    );
    let created1 = row(&c, "kvexpiry", "k1").unwrap().created_at_us;
    assert!(
        created1 > created0,
        "a resurrected lineage resets created_at"
    );
    // The dead row's index entry went with it.
    assert_eq!(count(&c, Keyspace::KvExpiry), 1);
}

// ---------------------------------------------------------------------------
// incr (§5.4)
// ---------------------------------------------------------------------------

#[test]
fn incr_max_rejects_without_consuming() {
    let mut c = Cell::new("kv-incr-max");
    let op = json!({"op":"incr","ns":"kvquota","key":"acme:2026081712","delta":1,"max":3,
                    "ttlSeconds":60});
    for want in 1..=3i64 {
        let r = one(&mut c, want as u64, op.clone());
        assert!(applied(&r), "incr #{want}: {r}");
        assert_eq!(r["value"].as_i64(), Some(want));
        assert_eq!(r["op"], "incr");
    }
    let over = one(&mut c, 10, op.clone());
    assert!(!applied(&over) && reason(&over) == "limit", "{over}");
    assert_eq!(
        over["value"].as_i64(),
        Some(3),
        "the CURRENT value, never the would-be one"
    );
    let g = one(
        &mut c,
        11,
        json!({"op":"get","ns":"kvquota","key":"acme:2026081712"}),
    );
    assert_eq!(
        g["value"].as_i64(),
        Some(3),
        "a refused incr consumes nothing"
    );
    assert_eq!(
        version(&g),
        version(&over),
        "the refusal answers the current version"
    );
}

#[test]
fn the_first_incr_over_max_is_refused_and_writes_nothing() {
    let mut c = Cell::new("kv-incr-first");
    let r = one(
        &mut c,
        1,
        json!({"op":"incr","ns":"kvfirst","key":"burst","delta":10,"max":5,"ttlSeconds":60}),
    );
    assert!(!applied(&r) && reason(&r) == "limit", "{r}");
    assert_eq!(
        r["value"].as_i64(),
        Some(0),
        "the effective value of an absent counter"
    );
    assert_eq!(version(&r), 0);
    let n = one(
        &mut c,
        2,
        json!({"op":"incr","ns":"kvfirst","key":"burst","delta":-10,"min":0,"ttlSeconds":60}),
    );
    assert!(!applied(&n) && reason(&n) == "limit", "{n}");
    assert_eq!(count(&c, Keyspace::Kv), 0);

    // Decimal arithmetic, trimmed like NUMERIC.
    let a = one(
        &mut c,
        3,
        json!({"op":"incr","ns":"kvfirst","key":"dec","delta":0.1,"forever":true}),
    );
    let b = one(
        &mut c,
        4,
        json!({"op":"incr","ns":"kvfirst","key":"dec","delta":0.2,"forever":true}),
    );
    assert!(applied(&a) && applied(&b));
    assert_eq!(b["value"], json!(0.3));
}

#[test]
fn incr_over_an_expired_non_numeric_row_restarts_and_a_live_one_is_type() {
    let mut c = Cell::new("kv-incr-type");
    one(
        &mut c,
        1,
        json!({"op":"put","ns":"kvtype","key":"c1","value":{"count":0},"ttlSeconds":1}),
    );
    c.advance(10 * SEC);
    let r = one(
        &mut c,
        2,
        json!({"op":"incr","ns":"kvtype","key":"c1","delta":1,"ttlSeconds":60}),
    );
    assert!(
        applied(&r),
        "an expired non-numeric row counts as zero: {r}"
    );
    assert_eq!(reason(&r), "<none>");
    assert_eq!(r["value"].as_i64(), Some(1));

    one(
        &mut c,
        3,
        json!({"op":"put","ns":"kvtype","key":"c2","value":{"count":0},"ttlSeconds":600}),
    );
    let t = one(
        &mut c,
        4,
        json!({"op":"incr","ns":"kvtype","key":"c2","delta":1,"ttlSeconds":60}),
    );
    assert!(!applied(&t) && reason(&t) == "type", "{t}");
    assert_eq!(t["value"].as_i64(), Some(0));
}

/// Past the largest number a double holds there is no number to write: the
/// increment is refused with the current value. It was written as 0 and
/// answered `applied: true`.
#[test]
fn an_increment_past_the_largest_number_does_not_apply() {
    let mut c = Cell::new("kv-incr-huge");
    let add = |c: &mut Cell, id: u64, delta: Value| {
        one(
            c,
            id,
            json!({"op":"incr","ns":"kvhuge","key":"n","delta":delta,"forever":true}),
        )
    };
    assert!(applied(&add(&mut c, 1, json!(1e308))));
    let r = add(&mut c, 2, json!(1e308));
    assert!(!applied(&r) && reason(&r) == "limit", "{r}");
    assert_eq!(r["value"].as_f64(), Some(1e308), "{r}");
    let r = add(&mut c, 3, json!(-1e308));
    assert!(applied(&r), "the way back is open: {r}");
    assert_eq!(r["value"].as_f64(), Some(0.0), "{r}");
}

#[test]
fn the_ttl_of_incr_is_create_only() {
    let mut c = Cell::new("kv-incr-ttl");
    let a = one(
        &mut c,
        1,
        json!({"op":"incr","ns":"kvwindow","key":"w","delta":1,"ttlSeconds":60}),
    );
    assert!(applied(&a));
    let exp0 = row(&c, "kvwindow", "w").unwrap().expires_at_us;
    assert!(exp0.is_some());
    c.advance(SEC);
    let b = one(
        &mut c,
        2,
        json!({"op":"incr","ns":"kvwindow","key":"w","delta":1,"ttlSeconds":86400}),
    );
    assert_eq!(b["value"].as_i64(), Some(2));
    assert_eq!(
        row(&c, "kvwindow", "w").unwrap().expires_at_us,
        exp0,
        "the window never extends"
    );
    let f = one(
        &mut c,
        3,
        json!({"op":"incr","ns":"kvwindow","key":"w","delta":1,"forever":true}),
    );
    assert!(applied(&f));
    assert_eq!(
        row(&c, "kvwindow", "w").unwrap().expires_at_us,
        exp0,
        "nor becomes immortal"
    );
    // And once the window closes, the next incr opens a new one at 1.
    c.advance(120 * SEC);
    let n = one(
        &mut c,
        4,
        json!({"op":"incr","ns":"kvwindow","key":"w","delta":1,"ttlSeconds":60}),
    );
    assert_eq!(n["value"].as_i64(), Some(1), "{n}");
    assert!(row(&c, "kvwindow", "w").unwrap().expires_at_us > exp0);
}

// ---------------------------------------------------------------------------
// Reads (§5.5)
// ---------------------------------------------------------------------------

#[test]
fn prefix_metacharacters_are_literal_and_pages_come_back_in_byte_order() {
    let mut c = Cell::new("kv-prefix");
    let keys = ["a%b", "a%bc", "axb", "aXb", "a_b", "aQb", "ab", "a%"];
    let ops: Vec<Value> = keys
        .iter()
        .map(|k| json!({"op":"put","ns":"kvprefix","key":k,"value":{"k":k},"ttlSeconds":600}))
        .collect();
    let seeded = results(&mut c, 1, json!(ops));
    assert!(seeded.iter().all(applied));

    let p = one(
        &mut c,
        2,
        json!({"op":"getPrefix","ns":"kvprefix","prefix":"a%b"}),
    );
    assert_eq!(keys_of(&p["rows"]), vec!["a%b", "a%bc"], "'%' is a literal");
    let u = one(
        &mut c,
        3,
        json!({"op":"getPrefix","ns":"kvprefix","prefix":"a_b"}),
    );
    assert_eq!(keys_of(&u["rows"]), vec!["a_b"], "'_' is a literal");
    let all = one(
        &mut c,
        4,
        json!({"op":"getPrefix","ns":"kvprefix","prefix":"a"}),
    );
    let ordered = keys_of(&all["rows"]);
    let mut sorted = ordered.clone();
    sorted.sort();
    assert_eq!(ordered, sorted, "byte order (COLLATE \"C\")");
    assert_eq!(ordered.len(), keys.len());
    assert_eq!(all["truncated"], false);
    assert_eq!(all["nextAfter"], Value::Null);
    // keysOnly carries no value.
    let ko = one(
        &mut c,
        5,
        json!({"op":"getPrefix","ns":"kvprefix","prefix":"a","keysOnly":true,"limit":2}),
    );
    assert!(ko["rows"][0].get("value").is_none(), "{ko}");
    assert_eq!(ko["truncated"], true);
    assert_eq!(ko["nextAfter"], ko["rows"][1]["key"]);
}

#[test]
fn the_read_ceilings_clamp_and_tell_the_truth() {
    let mut c = Cell::new("kv-ceilings");
    for (n, chunk) in (0..1200).collect::<Vec<i32>>().chunks(200).enumerate() {
        let ops: Vec<Value> = chunk
            .iter()
            .map(|i| {
                json!({"op":"put","ns":"kvcap","key":format!("k{i:05}"),
                       "value":{"i":i},"ttlSeconds":600})
            })
            .collect();
        let r = results(&mut c, 100 + n as u64, json!(ops));
        assert!(r.iter().all(applied));
    }
    let big = one(
        &mut c,
        1,
        json!({"op":"getPrefix","ns":"kvcap","prefix":"k","limit":5000}),
    );
    let rows = keys_of(&big["rows"]);
    assert_eq!(rows.len(), 1000, "clamped, never refused");
    assert_eq!(big["truncated"], true);
    assert_eq!(big["nextAfter"].as_str(), rows.last().map(|s| s.as_str()));
    let def = one(
        &mut c,
        2,
        json!({"op":"getPrefix","ns":"kvcap","prefix":"k"}),
    );
    assert_eq!(keys_of(&def["rows"]).len(), 100, "the default limit");

    let p1 = one(
        &mut c,
        3,
        json!({"op":"getPrefix","ns":"kvcap","prefix":"k01","limit":3}),
    );
    let k1 = keys_of(&p1["rows"]);
    assert_eq!(k1, vec!["k01000", "k01001", "k01002"]);
    let p2 = one(
        &mut c,
        4,
        json!({"op":"getPrefix","ns":"kvcap","prefix":"k01","limit":3,"after":p1["nextAfter"]}),
    );
    assert_eq!(
        keys_of(&p2["rows"]),
        vec!["k01003", "k01004", "k01005"],
        "an exclusive cursor"
    );

    // The byte ceiling: 80 values of ~60 KiB are ~4.8 MiB > 4 MiB.
    let blob = "x".repeat(60 * 1024);
    for (n, chunk) in (0..80).collect::<Vec<i32>>().chunks(8).enumerate() {
        let ops: Vec<Value> = chunk
            .iter()
            .map(|i| {
                json!({"op":"put","ns":"kvbytes","key":format!("b{i:03}"),
                       "value":blob,"ttlSeconds":600})
            })
            .collect();
        assert!(results(&mut c, 200 + n as u64, json!(ops))
            .iter()
            .all(applied));
    }
    let fat = one(
        &mut c,
        5,
        json!({"op":"getPrefix","ns":"kvbytes","prefix":"b","limit":1000}),
    );
    let n = fat["rows"].as_array().unwrap().len();
    assert!(n < 80, "a ceiling in BYTES: {n} rows came back");
    assert_eq!(fat["truncated"], true);
    let bytes: i64 = fat["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["value"].to_string().len() as i64)
        .sum();
    assert!(
        bytes <= MAX_READ_BYTES + 65_536,
        "at most one straddling row over"
    );

    // ONE budget per call, spent in apply order: the getMany sorts at
    // (ns, '') — before the getPrefix at (ns, 'b') — so it is served whole
    // and the page gets only what it left.
    let many: Vec<String> = (0..40).map(|i| format!("b{i:03}")).collect();
    let both = results(
        &mut c,
        6,
        json!([
            {"op":"getPrefix","ns":"kvbytes","prefix":"b","limit":1000},
            {"op":"getMany","ns":"kvbytes","keys":many},
        ]),
    );
    assert_eq!(both[1]["truncated"], false);
    assert_eq!(both[1]["rows"].as_array().unwrap().len(), 40);
    let shared = both[0]["rows"].as_array().unwrap().len();
    assert!(
        shared < n,
        "the page shares the call's budget: {shared} vs {n} alone"
    );
    assert_eq!(both[0]["truncated"], true);

    // And a getMany cut by the budget reports the cut keys as NEITHER rows
    // NOR missing.
    let all: Vec<String> = (0..80).map(|i| format!("b{i:03}")).collect();
    let cut = one(&mut c, 7, json!({"op":"getMany","ns":"kvbytes","keys":all}));
    assert_eq!(cut["truncated"], true);
    assert!(cut["rows"].as_array().unwrap().len() < 80);
    assert!(
        cut["missing"].as_array().unwrap().is_empty(),
        "cut keys are not missing"
    );
}

// ---------------------------------------------------------------------------
// CAS and required (§5.3, §6.1 point 5)
// ---------------------------------------------------------------------------

#[test]
fn the_loser_of_a_cas_gets_the_current_value_and_version() {
    let mut c = Cell::new("kv-cas");
    let a = one(
        &mut c,
        1,
        json!({"op":"put","ns":"kvcas","key":"cas","value":{"n":1},"ttlSeconds":600}),
    );
    let v1 = version(&a);
    let born = row(&c, "kvcas", "cas").unwrap().created_at_us;
    c.advance(SEC);
    let lost = one(
        &mut c,
        2,
        json!({"op":"put","ns":"kvcas","key":"cas","value":{"n":2},"ttlSeconds":600,
               "expect":v1 + 777}),
    );
    assert!(!applied(&lost) && reason(&lost) == "version", "{lost}");
    assert_eq!(lost["value"], json!({"n":1}));
    assert_eq!(version(&lost), v1);
    let won = one(
        &mut c,
        3,
        json!({"op":"put","ns":"kvcas","key":"cas","value":{"n":3},"ttlSeconds":600,"expect":v1}),
    );
    assert!(applied(&won));
    let v3 = version(&won);
    let r = row(&c, "kvcas", "cas").unwrap();
    assert_eq!(
        r.created_at_us, born,
        "a CAS is an UPDATE: the lineage keeps its birthday"
    );
    assert!(r.updated_at_us > born);

    let dl = one(
        &mut c,
        4,
        json!({"op":"delete","ns":"kvcas","key":"cas","expect":v1}),
    );
    assert!(!applied(&dl) && reason(&dl) == "version", "{dl}");
    assert_eq!(dl["value"], json!({"n":3}));
    assert_eq!(version(&dl), v3);
    let d0 = one(
        &mut c,
        5,
        json!({"op":"delete","ns":"kvcas","key":"cas","expect":0}),
    );
    assert!(!applied(&d0) && reason(&d0) == "exists", "{d0}");
    let ok = one(
        &mut c,
        6,
        json!({"op":"delete","ns":"kvcas","key":"cas","expect":v3}),
    );
    assert!(applied(&ok));
    assert_eq!(
        ok["value"],
        json!({"n":3}),
        "an applied delete answers what it removed"
    );
    assert_eq!(version(&ok), v3);
    assert!(row(&c, "kvcas", "cas").is_none());
    assert_eq!(count(&c, Keyspace::KvExpiry), 0, "and its index row");
}

#[test]
fn a_lost_required_precondition_aborts_the_whole_call() {
    let mut c = Cell::new("kv-required");
    let b = one(
        &mut c,
        1,
        json!({"op":"put","ns":"saga","key":"b","value":{"b":1},"forever":true}),
    );
    let vb = version(&b);
    let before = c.digest();
    match call_as(
        &mut c,
        TENANT,
        2,
        json!([
            {"op":"put","ns":"saga","key":"a","value":{"a":1},"forever":true},
            {"op":"putIfAbsent","ns":"saga","key":"b","value":{"b":2},"forever":true,
             "required":true},
        ]),
    ) {
        Answer::Precondition(d) => {
            assert_eq!(d["index"], 1);
            assert_eq!(d["op"], "putIfAbsent");
            assert_eq!(d["ns"], "saga");
            assert_eq!(d["key"], "b");
            assert_eq!(d["reason"], "exists");
            assert_eq!(d["version"].as_u64(), Some(vb));
            assert_eq!(
                d["value"],
                json!({"b":1}),
                "the winner's value rides in the DETAIL"
            );
        }
        Answer::Results(r) => panic!("a lost required precondition must abort: {r:?}"),
    }
    assert!(
        row(&c, "saga", "a").is_none(),
        "nothing of the call was written"
    );
    assert_eq!(before, c.digest(), "and nothing was logged");

    // A required write that WINS is an ordinary call.
    let r = results(
        &mut c,
        3,
        json!([{"op":"put","ns":"saga","key":"a","value":1,"forever":true,"required":true}]),
    );
    assert!(applied(&r[0]));
}

#[test]
fn a_get_before_a_write_of_the_same_key_sees_the_old_value() {
    // Apply order is (ns, key, ordinal): a get sorted BEFORE the write
    // reads the old row, one sorted after reads the new.
    let mut c = Cell::new("kv-get-order");
    one(
        &mut c,
        1,
        json!({"op":"put","ns":"ord","key":"k","value":"v1","forever":true}),
    );
    let r = results(
        &mut c,
        2,
        json!([
            {"op":"get","ns":"ord","key":"k"},
            {"op":"put","ns":"ord","key":"k","value":"v2","forever":true},
        ]),
    );
    assert_eq!(r[0]["value"], "v1", "read before the write: {r:?}");
    assert!(applied(&r[1]));
    let r = results(
        &mut c,
        3,
        json!([
            {"op":"put","ns":"ord","key":"k","value":"v3","forever":true},
            {"op":"get","ns":"ord","key":"k"},
            {"op":"getMany","ns":"ord","keys":["k"]},
        ]),
    );
    assert_eq!(r[1]["value"], "v3", "read after the write: {r:?}");
    assert_eq!(r[2]["rows"][0]["value"], "v3", "multi-key reads run last");
    assert_eq!(r[1]["index"], 1);
    assert_eq!(r[2]["index"], 2);
}

// ---------------------------------------------------------------------------
// check: a precondition that writes nothing
// ---------------------------------------------------------------------------

#[test]
fn a_check_holds_or_loses_and_never_writes() {
    let mut c = Cell::new("kv-check");
    let put = one(
        &mut c,
        1,
        json!({"op":"put","ns":"chk","key":"k","value":{"n":1},"ttlSeconds":60}),
    );
    let v1 = version(&put);
    let before = c.digest();

    // Held: the version asked about, and no value (the caller holds it).
    let held = one(
        &mut c,
        2,
        json!({"op":"check","ns":"chk","key":"k","expect":v1}),
    );
    assert!(applied(&held), "{held}");
    assert_eq!(held["op"], "check");
    assert_eq!(held["key"], "k");
    assert_eq!(version(&held), v1);
    assert!(
        held.get("value").is_none(),
        "a held check hands back no value: {held}"
    );

    // Lost: what a reader would see, like every other loser.
    let stale = one(
        &mut c,
        3,
        json!({"op":"check","ns":"chk","key":"k","expect":v1 + 777}),
    );
    assert!(!applied(&stale) && reason(&stale) == "version", "{stale}");
    assert_eq!(stale["value"], json!({"n":1}));
    assert_eq!(version(&stale), v1);
    let taken = one(
        &mut c,
        4,
        json!({"op":"check","ns":"chk","key":"k","expect":0}),
    );
    assert!(!applied(&taken) && reason(&taken) == "exists", "{taken}");

    // A key that is not there: `expect: 0` holds, a version does not.
    let free = one(
        &mut c,
        5,
        json!({"op":"check","ns":"chk","key":"nobody","expect":0}),
    );
    assert!(applied(&free) && version(&free) == 0, "{free}");
    let gone = one(
        &mut c,
        6,
        json!({"op":"check","ns":"chk","key":"nobody","expect":v1}),
    );
    assert!(!applied(&gone) && reason(&gone) == "absent", "{gone}");
    assert_eq!(gone["value"], Value::Null);
    assert_eq!(version(&gone), 0);

    assert_eq!(before, c.digest(), "six checks, nothing logged");
    assert_eq!(
        row(&c, "chk", "k").unwrap().version,
        v1,
        "a check leaves the version it read"
    );

    // An expired row is not there, before the sweep takes it (§5.7).
    c.advance(61 * SEC);
    let expired = one(
        &mut c,
        7,
        json!({"op":"check","ns":"chk","key":"k","expect":v1}),
    );
    assert!(
        !applied(&expired) && reason(&expired) == "absent",
        "{expired}"
    );
    let reusable = one(
        &mut c,
        8,
        json!({"op":"check","ns":"chk","key":"k","expect":0}),
    );
    assert!(applied(&reusable), "{reusable}");
}

/// What a check is for: a call (or a transaction's `kv` rider) that commits
/// only while a key the call does not write is still at the version the
/// caller holds — a lock's row. The guard does not move the version, so the
/// holder keeps using the token it has.
#[test]
fn a_required_check_gates_the_whole_call_and_leaves_the_key_alone() {
    let mut c = Cell::new("kv-check-gate");
    let lock = one(
        &mut c,
        1,
        json!({"op":"putIfAbsent","ns":"locks","key":"report","value":{"owner":"a"},
               "ttlSeconds":30}),
    );
    let token = version(&lock);
    let step = |token: u64, n: u64| {
        json!([
            {"op":"check","ns":"locks","key":"report","expect":token,"required":true},
            {"op":"put","ns":"work","key":"result","value":{"n":n},"forever":true},
        ])
    };

    for n in 1..=3u64 {
        let r = results(&mut c, 10 + n, step(token, n));
        assert!(applied(&r[0]) && applied(&r[1]), "{r:?}");
        assert_eq!(version(&r[0]), token);
    }
    assert_eq!(
        row(&c, "locks", "report").unwrap().version,
        token,
        "three guarded steps, the token is the one acquire handed out"
    );

    // The lease expires and another holder takes the lock: the first holder's
    // next step commits nothing.
    c.advance(31 * SEC);
    let other = one(
        &mut c,
        20,
        json!({"op":"putIfAbsent","ns":"locks","key":"report","value":{"owner":"b"},
               "ttlSeconds":30}),
    );
    assert!(applied(&other), "{other}");
    let before = c.digest();
    match call_as(&mut c, TENANT, 21, step(token, 4)) {
        Answer::Precondition(d) => {
            assert_eq!(d["index"], 0);
            assert_eq!(d["op"], "check");
            assert_eq!(d["ns"], "locks");
            assert_eq!(d["key"], "report");
            assert_eq!(d["reason"], "version");
            assert_eq!(d["version"].as_u64(), Some(version(&other)));
            assert_eq!(d["value"], json!({"owner":"b"}));
        }
        Answer::Results(r) => panic!("a stale holder's step must abort: {r:?}"),
    }
    assert_eq!(before, c.digest(), "nothing of the stale step was logged");
    assert_eq!(
        serde_json::from_slice::<Value>(&row(&c, "work", "result").unwrap().value).unwrap(),
        json!({"n":3}),
        "the last step of the real holder stands"
    );
}

#[test]
fn pass_one_refuses_a_check_that_says_nothing_or_shadows_a_write() {
    let no_expect = refused(json!([{"op":"check","ns":"n","key":"k"}]));
    assert_eq!((no_expect.status, no_expect.reason), (400, "kv_bad_expect"));
    let negative = refused(json!([{"op":"check","ns":"n","key":"k","expect":-1}]));
    assert_eq!(negative.reason, "kv_bad_expect");
    let null = refused(json!([{"op":"check","ns":"n","key":"k","expect":null}]));
    assert_eq!(null.reason, "kv_bad_expect");
    // A key gets one verdict per call: a write's own `expect` is its check.
    let both = refused(json!([
        {"op":"check","ns":"n","key":"k","expect":1},
        {"op":"put","ns":"n","key":"k","value":1,"forever":true},
    ]));
    assert_eq!(both.reason, "kv_duplicate_key_in_call");
    let twice = refused(json!([
        {"op":"check","ns":"n","key":"k","expect":1},
        {"op":"check","ns":"n","key":"k","expect":1},
    ]));
    assert_eq!(twice.reason, "kv_duplicate_key_in_call");
    // It needs no lifetime (it writes nothing), and it is a transaction op.
    let in_txn = parse_ops(
        json!([{"op":"check","ns":"n","key":"k","expect":7,"required":true}])
            .as_array()
            .unwrap(),
        TENANT,
        true,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .expect("a check rides in a transaction");
    assert_eq!(
        in_txn[0],
        KvOp::Check {
            ns: "n".into(),
            key: "k".into(),
            expect: 7,
            required: true,
        }
    );
    assert!(in_txn[0].is_planned() && !in_txn[0].is_write() && !in_txn[0].is_read());
    assert_eq!(
        in_txn[0].min_cluster_version(),
        crate::rsm::effect::VERSION_5
    );
}

/// D20: a prepared command names an op by its position in the enum, so the
/// ops a 2.0.3 leader decodes keep theirs and the new one is last.
#[test]
fn check_is_the_last_variant_of_a_forwarded_kv_op() {
    let tag = |op: &KvOp| postcard::to_stdvec(op).expect("encode")[0];
    let ops = ops_for(
        TENANT,
        &json!([
            {"op":"get","ns":"n","key":"a"},
            {"op":"getMany","ns":"n","keys":["b"]},
            {"op":"getPrefix","ns":"n","prefix":"c"},
            {"op":"put","ns":"n","key":"d","value":1,"forever":true},
            {"op":"delete","ns":"n","key":"e"},
            {"op":"incr","ns":"n","key":"f","delta":1,"forever":true},
            {"op":"check","ns":"n","key":"g","expect":0},
        ]),
    );
    assert_eq!(
        ops.iter().map(tag).collect::<Vec<u8>>(),
        vec![0, 1, 2, 3, 4, 5, 6]
    );
}

/// THE FENCING CONTRACT (the planner's header): on one key a later write
/// carries a higher version, whatever happened to the key in between and
/// whatever other keys were written meanwhile.
#[test]
fn on_one_key_a_later_write_always_carries_a_higher_version() {
    fn write(c: &mut Cell, id: &mut u64, op: Value, what: &str) -> Value {
        *id += 1;
        let r = one(c, *id, op);
        assert!(applied(&r), "{what}: {r}");
        r
    }
    fn rises(last: &mut u64, r: &Value, what: &str) {
        let v = version(r);
        assert!(v > *last, "{what}: version {v} is not above {last}");
        *last = v;
    }
    let mut c = Cell::new("kv-fence");
    let (mut id, mut last) = (0u64, 0u64);

    let r = write(
        &mut c,
        &mut id,
        json!({"op":"putIfAbsent","ns":"f","key":"k","value":1,"ttlSeconds":30}),
        "create",
    );
    rises(&mut last, &r, "create");
    for n in 0..4u64 {
        // Other keys take versions in between.
        write(
            &mut c,
            &mut id,
            json!({"op":"put","ns":"f","key":format!("other-{n}"),"value":n,"forever":true}),
            "another key",
        );
        let r = write(
            &mut c,
            &mut id,
            json!({"op":"put","ns":"f","key":"k","value":n,"ttlSeconds":30,"expect":last}),
            "renew",
        );
        rises(&mut last, &r, "renew");
    }
    // Deleted and created again.
    write(
        &mut c,
        &mut id,
        json!({"op":"delete","ns":"f","key":"k","expect":last}),
        "delete",
    );
    let r = write(
        &mut c,
        &mut id,
        json!({"op":"putIfAbsent","ns":"f","key":"k","value":"again","ttlSeconds":30}),
        "re-create",
    );
    rises(&mut last, &r, "re-create after a delete");
    // Expired, not swept, and taken by a new holder.
    c.advance(31 * SEC);
    let r = write(
        &mut c,
        &mut id,
        json!({"op":"putIfAbsent","ns":"f","key":"k","value":"heir","ttlSeconds":30}),
        "take over",
    );
    rises(&mut last, &r, "re-create over an expired row");
    // A counter is a key like any other.
    let mut counter = 0u64;
    for _ in 0..4 {
        let r = write(
            &mut c,
            &mut id,
            json!({"op":"incr","ns":"f","key":"n","delta":1,"forever":true}),
            "incr",
        );
        rises(&mut counter, &r, "incr");
    }
}

/// A call that reads is answered at its own position in the log, so one that
/// writes nothing still needs a position: it logs a single no-op. A call
/// with no read needs none and logs nothing.
#[test]
fn a_call_that_reads_and_writes_nothing_logs_one_no_op_for_its_position() {
    let mut c = Cell::new("kv-noop-position");
    one(
        &mut c,
        1,
        json!({"op":"putIfAbsent","ns":"np","key":"k","value":1,"forever":true}),
    );
    let lost_and_read = kv_cmd(
        2,
        json!([
            {"op":"putIfAbsent","ns":"np","key":"k","value":2,"forever":true},
            {"op":"get","ns":"np","key":"k"},
        ]),
    );
    match c.plan_only(std::slice::from_ref(&lost_and_read)).remove(0) {
        Ok(Plan::Logged { effects, outcome }) => {
            assert_eq!(effects, vec![Effect::Noop]);
            match outcome {
                Outcome::Kv(o) => {
                    assert!(matches!(
                        &o.results[0],
                        KvOpOutcome::Write(KvWrite { applied: false, .. })
                    ));
                    assert_eq!(o.results[1], KvOpOutcome::Deferred);
                }
                other => panic!("{other:?}"),
            }
        }
        other => panic!("expected one logged no-op, planned {other:?}"),
    }
    for (what, ops) in [
        (
            "a lost write alone",
            json!([{"op":"putIfAbsent","ns":"np","key":"k","value":2,"forever":true}]),
        ),
        (
            "a check alone",
            json!([{"op":"check","ns":"np","key":"k","expect":0}]),
        ),
    ] {
        let cmd = kv_cmd(3, ops);
        assert!(
            matches!(
                c.plan_only(std::slice::from_ref(&cmd)).remove(0),
                Ok(Plan::Empty(_))
            ),
            "{what} logs nothing"
        );
    }
    // And a required precondition that is lost aborts, read or no read.
    let aborted = kv_cmd(
        4,
        json!([
            {"op":"check","ns":"np","key":"k","expect":0,"required":true},
            {"op":"get","ns":"np","key":"k"},
        ]),
    );
    match c.plan_only(std::slice::from_ref(&aborted)).remove(0) {
        Ok(Plan::Empty(Outcome::Kv(KvOutcome {
            failed: Some(KvPrecondition { index: 0, .. }),
            ..
        }))) => {}
        other => panic!("{other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Pass 1 (the receiver)
// ---------------------------------------------------------------------------

#[test]
fn pass_one_refuses_what_024_refuses() {
    let cases: Vec<(&str, Value, u16, &str)> = vec![
        (
            "no expiry",
            json!([{"op":"put","ns":"n","key":"k","value":1}]),
            400,
            "kv_expiry_not_specified",
        ),
        (
            "two expiries",
            json!([{"op":"put","ns":"n","key":"k","value":1,"ttlSeconds":60,"forever":true}]),
            400,
            "kv_expiry_not_specified",
        ),
        (
            "putIfAbsent no expiry",
            json!([{"op":"putIfAbsent","ns":"n","key":"k","value":1}]),
            400,
            "kv_expiry_not_specified",
        ),
        (
            "incr no expiry",
            json!([{"op":"incr","ns":"n","key":"k","delta":1}]),
            400,
            "kv_expiry_not_specified",
        ),
        (
            "forever false is no declaration",
            json!([{"op":"put","ns":"n","key":"k","value":1,"forever":false}]),
            400,
            "kv_expiry_not_specified",
        ),
        (
            "ttl 0",
            json!([{"op":"put","ns":"n","key":"k","value":1,"ttlSeconds":0}]),
            400,
            "kv_bad_ttl",
        ),
        (
            "ttl negative",
            json!([{"op":"put","ns":"n","key":"k","value":1,"ttlSeconds":-5}]),
            400,
            "kv_bad_ttl",
        ),
        (
            "ttl fractional",
            json!([{"op":"put","ns":"n","key":"k","value":1,"ttlSeconds":1.5}]),
            400,
            "kv_bad_ttl",
        ),
        (
            "ttl string",
            json!([{"op":"put","ns":"n","key":"k","value":1,"ttlSeconds":"60"}]),
            400,
            "kv_bad_ttl",
        ),
        (
            "no value",
            json!([{"op":"put","ns":"n","key":"k","forever":true}]),
            400,
            "kv_bad_request",
        ),
        (
            "bad namespace",
            json!([{"op":"get","ns":"Orders","key":"k"}]),
            400,
            "kv_bad_namespace",
        ),
        (
            "no namespace",
            json!([{"op":"get","key":"k"}]),
            400,
            "kv_bad_namespace",
        ),
        (
            "empty key",
            json!([{"op":"get","ns":"n","key":""}]),
            400,
            "kv_bad_key",
        ),
        (
            "nul key",
            json!([{"op":"get","ns":"n","key":"a\u{0}b"}]),
            400,
            "kv_bad_key",
        ),
        (
            "key over 512",
            json!([{"op":"get","ns":"n","key":"k".repeat(513)}]),
            413,
            "kv_key_too_large",
        ),
        (
            "value over 64 KiB",
            json!([{"op":"put","ns":"n","key":"k","value":"x".repeat(70_000),"forever":true}]),
            413,
            "kv_value_too_large",
        ),
        (
            "putIfAbsent with expect",
            json!([{"op":"putIfAbsent","ns":"n","key":"k","value":1,"forever":true,"expect":42}]),
            400,
            "kv_bad_expect",
        ),
        (
            "expect null",
            json!([{"op":"put","ns":"n","key":"k","value":1,"forever":true,"expect":null}]),
            400,
            "kv_bad_expect",
        ),
        (
            "expect negative",
            json!([{"op":"delete","ns":"n","key":"k","expect":-1}]),
            400,
            "kv_bad_expect",
        ),
        (
            "incr with expect",
            json!([{"op":"incr","ns":"n","key":"k","delta":1,"forever":true,"expect":1}]),
            400,
            "kv_bad_request",
        ),
        (
            "incr without delta",
            json!([{"op":"incr","ns":"n","key":"k","forever":true}]),
            400,
            "kv_bad_request",
        ),
        (
            "incr string max",
            json!([{"op":"incr","ns":"n","key":"k","delta":1,"max":"3","forever":true}]),
            400,
            "kv_bad_request",
        ),
        (
            "required not bool",
            json!([{"op":"delete","ns":"n","key":"k","required":1}]),
            400,
            "kv_bad_request",
        ),
        (
            "unknown op",
            json!([{"op":"scan","ns":"n","key":"k"}]),
            400,
            "kv_unknown_op",
        ),
        ("not an object", json!([7]), 400, "kv_bad_request"),
        (
            "tenant field",
            json!([{"op":"get","ns":"n","key":"k","tenantId":"x"}]),
            400,
            "kv_tenant_not_an_input",
        ),
        (
            "empty prefix",
            json!([{"op":"getPrefix","ns":"n","prefix":""}]),
            400,
            "kv_prefix_required",
        ),
        (
            "getMany keys not array",
            json!([{"op":"getMany","ns":"n","keys":"k"}]),
            400,
            "kv_bad_request",
        ),
        (
            "one write per key",
            json!([
            {"op":"put","ns":"n","key":"k","value":1,"forever":true},
            {"op":"delete","ns":"n","key":"k"}]),
            400,
            "kv_duplicate_key_in_call",
        ),
    ];
    for (what, ops, status, want) in cases {
        let e = refused(ops);
        assert_eq!((e.status, e.reason), (status, want), "{what}: {}", e.detail);
    }

    // Reads are exempt from one-write-per-key.
    assert!(parse_ops(
        json!([
            {"op":"get","ns":"n","key":"k"},
            {"op":"put","ns":"n","key":"k","value":1,"forever":true},
            {"op":"getMany","ns":"n","keys":["k","k"]},
        ])
        .as_array()
        .unwrap(),
        TENANT,
        false,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .is_ok());

    // The budgets: ops (256 / 64 in the wire), keys (4096 / 256).
    let many: Vec<Value> = (0..257)
        .map(|i| json!({"op":"get","ns":"n","key":format!("k{i}")}))
        .collect();
    assert_eq!(refused(json!(many)).reason, "kv_too_many_ops");
    let wire: Vec<Value> = (0..65)
        .map(|i| json!({"op":"get","ns":"n","key":format!("k{i}")}))
        .collect();
    let e = parse_ops(&wire, TENANT, true, MAX_KEY, MAX_VALUE_BYTES_DEFAULT).unwrap_err();
    assert_eq!(e.reason, "kv_too_many_ops");
    let keys: Vec<String> = (0..4097).map(|i| format!("k{i}")).collect();
    assert_eq!(
        refused(json!([{"op":"getMany","ns":"n","keys":keys}])).reason,
        "kv_too_many_keys"
    );
    let e = parse_ops(
        json!([{"op":"getPrefix","ns":"n","prefix":"k"}])
            .as_array()
            .unwrap(),
        TENANT,
        true,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .unwrap_err();
    assert_eq!(e.reason, "kv_get_prefix_not_allowed_in_transaction");

    // The store's own ceiling: a long tenant and namespace leave less room for
    // the key than the nominal 512 bytes — refused at the receiver (413),
    // never a `KeyTooLong` inside apply.
    let tenant = "t".repeat(300);
    let e = parse_ops(
        json!([{"op":"get","ns":"n","key":"k".repeat(300)}])
            .as_array()
            .unwrap(),
        &tenant,
        false,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .unwrap_err();
    assert_eq!(
        (e.status, e.reason),
        (413, "kv_key_too_large"),
        "{}",
        e.detail
    );
    // Right at the ceiling it fits.
    let room = MAX_KEY - (tenant.len() + 2) - ("n".len() + 2);
    assert!(parse_ops(
        json!([{"op":"get","ns":"n","key":"k".repeat(room)}])
            .as_array()
            .unwrap(),
        &tenant,
        false,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .is_ok());
}

#[test]
fn the_value_ceiling_is_the_setting_on_the_compact_json() {
    // QUEEN_KV_MAX_VALUE_BYTES, unset. What it takes is `config.rs`'s to test:
    // a positive byte count, never a ceiling of zero, and "64k" stops the boot.
    assert_eq!(max_value_bytes(), MAX_VALUE_BYTES_DEFAULT);

    // A 1 MiB value: refused at the default, accepted once the ceiling is
    // raised, in a plain call and in the transaction wire alike.
    let big = json!([{"op":"put","ns":"n","key":"k","value":"x".repeat(1 << 20),"forever":true}]);
    let big = big.as_array().unwrap();
    for in_wire in [false, true] {
        let e = parse_ops(big, TENANT, in_wire, MAX_KEY, MAX_VALUE_BYTES_DEFAULT).unwrap_err();
        assert_eq!(
            (e.status, e.reason),
            (413, "kv_value_too_large"),
            "{}",
            e.detail
        );
        assert!(e.detail.ends_with("the ceiling is 65536"), "{}", e.detail);
        assert!(parse_ops(big, TENANT, in_wire, MAX_KEY, 2 << 20).is_ok());
    }

    // Measured on the compact JSON: a string's two quotes count.
    let put =
        |n: usize| json!([{"op":"put","ns":"n","key":"k","value":"x".repeat(n),"forever":true}]);
    assert!(parse_ops(put(98).as_array().unwrap(), TENANT, false, MAX_KEY, 100).is_ok());
    assert!(parse_ops(put(99).as_array().unwrap(), TENANT, false, MAX_KEY, 100).is_err());
}

#[test]
fn a_key_at_the_store_ceiling_round_trips() {
    let mut c = Cell::new("kv-long-key");
    let room = MAX_KEY - (TENANT.len() + 2) - ("long".len() + 2);
    let key = "z".repeat(room);
    let w = one(
        &mut c,
        1,
        json!({"op":"put","ns":"long","key":key,"value":1,"ttlSeconds":5}),
    );
    assert!(applied(&w));
    let g = one(
        &mut c,
        2,
        json!({"op":"getPrefix","ns":"long","prefix":"z","after":"z".repeat(room + 40)}),
    );
    assert!(
        keys_of(&g["rows"]).is_empty(),
        "a cursor past every storable key: {g}"
    );
    let g = one(
        &mut c,
        3,
        json!({"op":"getPrefix","ns":"long","prefix":"zz"}),
    );
    assert_eq!(keys_of(&g["rows"]), vec![key.clone()]);
    c.advance(10 * SEC);
    let s = c.run(&[Cmd::KvSweep { id: 9, limit: 8 }]);
    assert!(s.logged);
    assert!(row(&c, "long", &key).is_none());
}

// ---------------------------------------------------------------------------
// The expiry index and the leader sweep
// ---------------------------------------------------------------------------

#[test]
fn the_sweep_prunes_only_what_is_expired_and_the_index_stays_exact() {
    let mut c = Cell::new("kv-sweep");
    results(
        &mut c,
        1,
        json!([
            {"op":"put","ns":"sw","key":"a","value":1,"ttlSeconds":1},
            {"op":"put","ns":"sw","key":"b","value":2,"ttlSeconds":100},
            {"op":"put","ns":"sw","key":"c","value":3,"forever":true},
            {"op":"incr","ns":"sw","key":"n","delta":1,"ttlSeconds":1},
        ]),
    );
    assert_eq!(
        count(&c, Keyspace::KvExpiry),
        3,
        "three rows expire, one is forever"
    );

    // Nothing due yet: the sweep plans nothing and nothing is logged.
    let s0 = c.run(&[Cmd::KvSweep { id: 10, limit: 16 }]);
    assert!(!s0.logged);

    c.advance(2 * SEC);
    let s1 = c.run(&[Cmd::KvSweep { id: 11, limit: 16 }]);
    assert!(s1.logged);
    assert!(row(&c, "sw", "a").is_none() && row(&c, "sw", "n").is_none());
    assert!(row(&c, "sw", "b").is_some() && row(&c, "sw", "c").is_some());
    assert_eq!(count(&c, Keyspace::Kv), 2);
    assert_eq!(count(&c, Keyspace::KvExpiry), 1, "only b is indexed");

    // The limit bounds one step.
    let ops: Vec<Value> = (0..5)
        .map(|i| json!({"op":"put","ns":"sw","key":format!("x{i}"),"value":i,"ttlSeconds":1}))
        .collect();
    results(&mut c, 2, json!(ops));
    c.advance(2 * SEC);
    c.run(&[Cmd::KvSweep { id: 12, limit: 2 }]);
    assert_eq!(count(&c, Keyspace::Kv), 2 + 3);
    c.run(&[Cmd::KvSweep { id: 13, limit: 16 }]);
    assert_eq!(count(&c, Keyspace::Kv), 2);

    // A key rewritten EARLIER IN THE SAME CYCLE is judged against the
    // overlay: the sweep sees the new live version and leaves it alone.
    one(
        &mut c,
        3,
        json!({"op":"put","ns":"sw","key":"d","value":"old","ttlSeconds":1}),
    );
    c.advance(2 * SEC);
    let cycle = c.run(&[
        kv_cmd(
            4,
            json!([{"op":"put","ns":"sw","key":"d","value":"new","ttlSeconds":100}]),
        ),
        Cmd::KvSweep { id: 14, limit: 16 },
    ]);
    assert!(
        matches!(cycle.plan(1), Ok(Plan::Empty(_))),
        "nothing else was due"
    );
    let d = row(&c, "sw", "d").expect("the rewritten row survives the sweep");
    assert_eq!(
        serde_json::from_slice::<Value>(&d.value).unwrap(),
        json!("new")
    );
    assert_eq!(
        count(&c, Keyspace::KvExpiry),
        2,
        "b and the new d: the old entry went"
    );
}

#[test]
fn the_same_calls_produce_the_same_state_on_two_nodes() {
    // I2: apply is a pure function of the entries.
    let run = |tag: &str| {
        let mut c = Cell::new(tag);
        results(
            &mut c,
            1,
            json!([
                {"op":"put","ns":"d","key":"a","value":{"x":[1,2]},"ttlSeconds":5},
                {"op":"incr","ns":"d","key":"n","delta":2.5,"forever":true},
                {"op":"putIfAbsent","ns":"e","key":"z","value":null,"ttlSeconds":1},
            ]),
        );
        c.advance(3 * SEC);
        results(
            &mut c,
            2,
            json!([
                {"op":"delete","ns":"d","key":"a"},
                {"op":"incr","ns":"d","key":"n","delta":-1,"forever":true},
            ]),
        );
        c.run(&[Cmd::KvSweep { id: 50, limit: 8 }]);
        c.digest()
    };
    let a = run("kv-det-a");
    let b = run("kv-det-b");
    assert_eq!(
        a.whole,
        b.whole,
        "first difference: {:?}",
        a.first_difference(&b)
    );
}

// ---------------------------------------------------------------------------
// Tenancy, the console reads
// ---------------------------------------------------------------------------

/// The rule `handlers/kv.rs` states: the tenant is part of the key. A tenant
/// asking for another's namespace and keys by name finds them free, writes its
/// own, and leaves the other's as they were.
#[test]
fn no_operation_reads_or_writes_another_tenants_keys() {
    let mut c = Cell::new("kv-tenants");
    let theirs = results(
        &mut c,
        1,
        json!([
            {"op":"put","ns":"a","key":"x","value":{"secret":1},"forever":true},
            {"op":"incr","ns":"a","key":"n","delta":7,"forever":true},
        ]),
    );
    let held = version(&theirs[0]);
    let before = (row(&c, "a", "x"), row(&c, "a", "n"));
    let mut other = |id: u64, op: Value| match call_as(&mut c, "t2", id, json!([op])) {
        Answer::Results(mut r) => r.remove(0),
        Answer::Precondition(d) => panic!("{d}"),
    };

    // Read: every way there is, the version of theirs included.
    let get = other(2, json!({"op":"get","ns":"a","key":"x"}));
    assert_eq!(get["value"], Value::Null, "{get}");
    let many = other(3, json!({"op":"getMany","ns":"a","keys":["x","n"]}));
    assert!(keys_of(&many["rows"]).is_empty(), "{many}");
    let prefix = other(4, json!({"op":"getPrefix","ns":"a","prefix":"x"}));
    assert!(keys_of(&prefix["rows"]).is_empty(), "{prefix}");
    let check = other(5, json!({"op":"check","ns":"a","key":"x","expect":held}));
    assert!(!applied(&check) && reason(&check) == "absent", "{check}");
    assert_eq!(check["value"], Value::Null, "{check}");

    // Write: nothing of theirs to change, and the names are free.
    let cas = json!({"op":"put","ns":"a","key":"x","value":0,"expect":held,"forever":true});
    let cas = other(6, cas);
    assert!(!applied(&cas) && reason(&cas) == "absent", "{cas}");
    let delete = other(7, json!({"op":"delete","ns":"a","key":"x"}));
    assert!(!applied(&delete), "{delete}");
    let first = json!({"op":"putIfAbsent","ns":"a","key":"x","value":"mine","forever":true});
    assert!(applied(&other(8, first)), "the name is free");
    let one_more = other(
        9,
        json!({"op":"incr","ns":"a","key":"n","delta":1,"forever":true}),
    );
    assert_eq!(
        one_more["value"], 1,
        "counted from its own zero: {one_more}"
    );
    assert!(applied(&other(
        10,
        json!({"op":"delete","ns":"a","key":"n"})
    )));

    assert_eq!(
        before,
        (row(&c, "a", "x"), row(&c, "a", "n")),
        "theirs are as they were"
    );
}

#[test]
fn tenants_never_see_each_other_and_the_console_reads_count_every_row() {
    let mut c = Cell::new("kv-console");
    results(
        &mut c,
        1,
        json!([
            {"op":"put","ns":"a","key":"x","value":1,"forever":true},
            {"op":"put","ns":"a","key":"y","value":{"big":"yy"},"forever":true},
            {"op":"put","ns":"b","key":"z","value":3,"ttlSeconds":1},
        ]),
    );
    // Another tenant, the same names.
    match call_as(
        &mut c,
        "t2",
        2,
        json!([{"op":"put","ns":"a","key":"x","value":"theirs","forever":true}]),
    ) {
        Answer::Results(r) => assert!(applied(&r[0])),
        Answer::Precondition(d) => panic!("{d}"),
    }
    let g = one(&mut c, 3, json!({"op":"get","ns":"a","key":"x"}));
    assert_eq!(g["value"], 1, "the tenant is part of the key");

    c.advance(5 * SEC);
    let store = c.node.store();
    let now = c.now();
    let ns = store.read(|r| namespaces_of(r, TENANT)).unwrap();
    assert_eq!(
        ns,
        json!([{"namespace":"a","keys":2},{"namespace":"b","keys":1}]),
        "every row, the expired one included"
    );
    let ns2 = store.read(|r| namespaces_of(r, "t2")).unwrap();
    assert_eq!(ns2, json!([{"namespace":"a","keys":1}]));

    let page = store
        .read(|r| {
            page_of(
                r,
                TENANT,
                "b",
                "",
                None,
                100,
                false,
                true,
                now,
                MAX_READ_BYTES,
                ts_list,
            )
        })
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0]["expired"], true);
    let exp = page.rows[0]["expiresAt"].as_str().unwrap();
    assert!(
        exp.ends_with('Z') && exp.len() == "2026-09-22T10:15:30.123456Z".len(),
        "{exp}"
    );
    let hidden = store
        .read(|r| {
            page_of(
                r,
                TENANT,
                "b",
                "",
                None,
                100,
                false,
                false,
                now,
                MAX_READ_BYTES,
                ts_list,
            )
        })
        .unwrap();
    assert!(hidden.rows.is_empty());

    let p1 = store
        .read(|r| {
            page_of(
                r,
                TENANT,
                "a",
                "",
                None,
                1,
                false,
                true,
                now,
                MAX_READ_BYTES,
                ts_list,
            )
        })
        .unwrap();
    assert_eq!(keys_of(&Value::Array(p1.rows.clone())), vec!["x"]);
    assert!(p1.truncated);
    assert_eq!(p1.next_after.as_deref(), Some("x"));
    assert_eq!(p1.bytes, 1);
    let p2 = store
        .read(|r| {
            page_of(
                r,
                TENANT,
                "a",
                "",
                Some("x"),
                1,
                true,
                true,
                now,
                MAX_READ_BYTES,
                ts_list,
            )
        })
        .unwrap();
    assert_eq!(keys_of(&Value::Array(p2.rows.clone())), vec!["y"]);
    assert!(!p2.truncated && p2.next_after.is_none());
    assert!(p2.rows[0].get("value").is_none());
    assert_eq!(p2.bytes, 0, "keysOnly charges nothing");
}

// ---------------------------------------------------------------------------
// The outcome codec
// ---------------------------------------------------------------------------

#[test]
fn the_kv_outcome_round_trips_alone_and_inside_an_entry() {
    let o = Outcome::Kv(KvOutcome {
        results: vec![
            KvOpOutcome::Deferred,
            KvOpOutcome::Got(None),
            KvOpOutcome::Got(Some(KvGot {
                value: b"{\"a\":1}".to_vec(),
                version: 7,
                expires_at_us: Some(BASE_US + 5),
                updated_at_us: BASE_US,
            })),
            KvOpOutcome::Write(KvWrite {
                applied: true,
                reason: None,
                value: None,
                version: 9,
            }),
            KvOpOutcome::Write(KvWrite {
                applied: false,
                reason: Some(KvReason::Type),
                value: Some(b"0".to_vec()),
                version: 3,
            }),
        ],
        failed: None,
    });
    assert_eq!(Outcome::decode(&o.encode()).unwrap(), o);
    let f = Outcome::Kv(KvOutcome {
        results: Vec::new(),
        failed: Some(KvPrecondition {
            index: 2,
            reason: KvReason::Exists,
            version: 11,
            value: Some(b"null".to_vec()),
        }),
    });
    assert_eq!(Outcome::decode(&f.encode()).unwrap(), f);

    let mut e = Entry::new(BASE_US, 1, 40);
    e.add_command(
        rid(1),
        o,
        vec![
            Effect::KvPut {
                tenant: TENANT.into(),
                ns: "n".into(),
                key: "k".into(),
                value: b"1".to_vec(),
                version: 40,
                expires_at_us: None,
                created_at_us: BASE_US,
                updated_at_us: BASE_US,
            },
            Effect::KvDelete {
                tenant: TENANT.into(),
                ns: "n".into(),
                key: "j".into(),
            },
        ],
    )
    .unwrap();
    assert_eq!(e.kinds_version, 1, "a new TAG at catalogue version 1");
    let bytes = encode_entry(&e).expect("encode");
    assert_eq!(decode_entry(&bytes).unwrap(), e);
}

#[test]
fn timestamps_keep_the_wire_format() {
    // 2026-09-22T10:15:30.123400 UTC.
    let us = 1_790_072_130_123_400i64;
    assert_eq!(ts_jsonb(us), "2026-09-22T10:15:30.1234+00:00");
    assert_eq!(ts_jsonb(us - 123_400), "2026-09-22T10:15:30+00:00");
    assert_eq!(ts_list(us), "2026-09-22T10:15:30.123400Z");
}

/// Jepsen W4 (19 G1c cycles in a no-fault run): two calls planned into ONE
/// entry, each reading the key the other writes. Their reads are rendered at
/// their own positions (`kv_reads`): the first sees nothing of the second,
/// the second sees the first's write — a serial order, never a cycle. Read
/// after the entry had applied (the old path), both saw each other's write.
#[test]
fn a_writing_calls_reads_see_nothing_planned_after_it() {
    let mut c = Cell::new("kv-read-position");
    let (ida, idb) = (0x5734_0001u64, 0x5734_0002u64);
    let a = json!([
        {"op":"getMany","ns":"w4","keys":["y"]},
        {"op":"put","ns":"w4","key":"x","value":"a","forever":true},
    ]);
    let b = json!([
        {"op":"getMany","ns":"w4","keys":["x"]},
        {"op":"put","ns":"w4","key":"y","value":"b","forever":true},
    ]);
    let reads = crate::rsm::kv_reads::global();
    let ra = reads
        .register(rid(ida), TENANT, &ops_for(TENANT, &a), false)
        .expect("register a");
    let rb = reads
        .register(rid(idb), TENANT, &ops_for(TENANT, &b), false)
        .expect("register b");
    let cycle = c.run(&[kv_cmd(ida, a.clone()), kv_cmd(idb, b.clone())]);
    assert!(cycle.logged, "both calls write");
    let got_a = ra.take().expect("a rendered at its position").expect("a");
    let got_b = rb.take().expect("b rendered at its position").expect("b");
    assert_eq!(
        got_a[0]["rows"],
        json!([]),
        "a read b's later write: {got_a:?}"
    );
    assert_eq!(got_a[0]["missing"], json!(["y"]));
    assert_eq!(
        got_b[0]["rows"][0]["value"], "a",
        "b reads a's write: {got_b:?}"
    );
    assert!(applied(&got_a[1]) && applied(&got_b[1]));
    // Nothing is left waiting once the calls are done.
    drop((ra, rb));
    assert!(reads.call(&rid(ida)).is_none() && reads.call(&rid(idb)).is_none());
}

/// A transaction's KV rider, validated as the transaction wire validates it.
fn txn_ops(v: &Value) -> Vec<KvOp> {
    parse_ops(
        v.as_array().expect("an op array"),
        TENANT,
        true,
        MAX_KEY,
        MAX_VALUE_BYTES_DEFAULT,
    )
    .unwrap_or_else(|e| panic!("invalid ops {v}: {e:?}"))
}

/// A transaction of KV ops alone.
fn kv_txn(id: u64, ops: Vec<KvOp>) -> Cmd {
    let mut t = txn(id);
    t.kv = ops;
    Cmd::Txn(t)
}

/// Jepsen W32 (2026-11-15: 141 G1c cycles in a 60 s run with no faults; two
/// transactions sent together, each reading the key the other writes, both
/// saw the other's write in 243 of 300 pairs): the fix above, for a
/// transaction's KV rider. Two transactions planned into ONE entry. Their
/// reads, rendered at their own positions (`kv_reads`): the first sees nothing
/// of the second, the second sees the first's write. Read off the state once
/// the entry has applied, as the receiver read them before, each sees the
/// other's write.
#[test]
fn a_transactions_reads_see_nothing_planned_after_it() {
    let mut c = Cell::new("txn-read-position");
    let (ida, idb) = (0x3232_0001u64, 0x3232_0002u64);
    let a = txn_ops(&json!([
        {"op":"get","ns":"w32","key":"y"},
        {"op":"put","ns":"w32","key":"x","value":"a","forever":true},
    ]));
    let b = txn_ops(&json!([
        {"op":"get","ns":"w32","key":"x"},
        {"op":"put","ns":"w32","key":"y","value":"b","forever":true},
    ]));
    let reads = crate::rsm::kv_reads::global();
    let ra = reads
        .register(rid(ida), TENANT, &a, false)
        .expect("register a");
    let rb = reads
        .register(rid(idb), TENANT, &b, false)
        .expect("register b");
    let cycle = c.run(&[kv_txn(ida, a.clone()), kv_txn(idb, b.clone())]);
    assert!(cycle.logged, "both transactions write");
    let got_a = ra.take().expect("a rendered at its position").expect("a");
    let got_b = rb.take().expect("b rendered at its position").expect("b");
    assert_eq!(
        got_a[0]["found"], false,
        "a read b's later write: {got_a:?}"
    );
    assert_eq!(got_b[0]["found"], true, "b reads a's write: {got_b:?}");
    assert_eq!(got_b[0]["value"], "a", "{got_b:?}");
    assert!(applied(&got_a[1]) && applied(&got_b[1]));

    // What the receiver answered before: the state once the entry applied,
    // where each reads the other's write, a cycle no serial order explains.
    let pre_a = crate::rsm::batcher::TxnOutcome::from_outcome(&cycle.outcome(0))
        .expect("a transaction outcome")
        .kv
        .results;
    let now = c.now();
    let late_a = c
        .node
        .store()
        .read(|r| render_call(r, TENANT, &a, &pre_a, now))
        .expect("render");
    assert_eq!(late_a[0]["found"], true, "{late_a:?}");
    assert_eq!(late_a[0]["value"], "b", "{late_a:?}");

    drop((ra, rb));
    assert!(reads.call(&rid(ida)).is_none() && reads.call(&rid(idb)).is_none());
}

/// A transaction that only reads (or whose writes all lost a precondition
/// that was not required) would log nothing, and so have no position for
/// apply to render its reads at: its receiver would wait for a rendering
/// that never comes. Every transaction that reads logs one no-op, last.
#[test]
fn a_transaction_that_reads_logs_a_noop_as_its_position() {
    let mut c = Cell::new("txn-read-noop");
    let put = c.run(&[kv_cmd(
        0x3232_0010,
        json!([{"op":"put","ns":"w32","key":"r","value":"v","forever":true}]),
    )]);
    assert!(put.logged);

    let id = 0x3232_0011u64;
    let ops = txn_ops(&json!([
        {"op":"get","ns":"w32","key":"r"},
        {"op":"getMany","ns":"w32","keys":["r","none"]},
        // Not required: it loses, and logs nothing of its own.
        {"op":"putIfAbsent","ns":"w32","key":"r","value":"w","forever":true},
    ]));
    let reads = crate::rsm::kv_reads::global();
    let reg = reads
        .register(rid(id), TENANT, &ops, false)
        .expect("register");
    let cycle = c.run(&[kv_txn(id, ops)]);
    assert!(cycle.logged, "a transaction that reads has a position");
    match &cycle.results[0] {
        Ok(Plan::Logged { effects, .. }) => assert_eq!(effects, &vec![Effect::Noop]),
        other => panic!("planned {other:?}"),
    }
    let got = reg.take().expect("rendered at its position").expect("read");
    assert_eq!(got[0]["found"], true, "{got:?}");
    assert_eq!(got[0]["value"], "v", "{got:?}");
    assert_eq!(got[1]["missing"], json!(["none"]), "{got:?}");
    assert_eq!(got[2]["applied"], false, "{got:?}");

    // A transaction that writes ends with it too, after everything else.
    let id2 = 0x3232_0012u64;
    let ops2 = txn_ops(&json!([
        {"op":"get","ns":"w32","key":"r"},
        {"op":"put","ns":"w32","key":"s","value":"w","forever":true},
    ]));
    let reg2 = reads
        .register(rid(id2), TENANT, &ops2, false)
        .expect("register");
    let cycle = c.run(&[kv_txn(id2, ops2)]);
    match &cycle.results[0] {
        Ok(Plan::Logged { effects, .. }) => {
            assert_eq!(effects.len(), 2, "{effects:?}");
            assert!(matches!(effects[0], Effect::KvPut { .. }), "{effects:?}");
            assert_eq!(effects[1], Effect::Noop);
        }
        other => panic!("planned {other:?}"),
    }
    assert!(reg2.take().is_some(), "rendered at its position");

    // One that does not read logs nothing more than its writes.
    let cycle = c.run(&[kv_txn(
        0x3232_0013,
        txn_ops(&json!([{"op":"put","ns":"w32","key":"t","value":"w","forever":true}])),
    )]);
    match &cycle.results[0] {
        Ok(Plan::Logged { effects, .. }) => assert_eq!(effects.len(), 1, "{effects:?}"),
        other => panic!("planned {other:?}"),
    }
}

/// Jepsen W25 (2026-11-14, two holders of one claim): the expiry of a put is
/// stamped when it is planned, and only the row at the call's own position
/// says it. Claim `a` is planned with a 2 s lifetime; its entry lands 4 s
/// later, by which time claim `b` was planned against an expired key and took
/// it. `a`'s answer, rendered at its own position, carries `a`'s expiry even
/// though the row is `b`'s by the time anybody reads the state; judged when
/// it is answered, `a` holds nothing and `b` does.
#[test]
fn a_ttl_put_answers_its_own_expiry_whoever_owns_the_row_later() {
    use crate::rsm::planner::kv::{expire_late_puts, render_answer};
    let mut c = Cell::new("kv-ttl-answer");
    let (ida, idb) = (0x7725_0001u64, 0x7725_0002u64);
    let claim =
        |v: &str| json!([{"op":"putIfAbsent","ns":"w25","key":"claim","value":v,"ttlSeconds":2}]);
    let (a, b) = (claim("a"), claim("b"));
    let (ops_a, ops_b) = (ops_for(TENANT, &a), ops_for(TENANT, &b));
    let reads = crate::rsm::kv_reads::global();
    let t0 = c.now();

    let ra = reads
        .register(rid(ida), TENANT, &ops_a, false)
        .expect("register a");
    let cycle_a = c.run(&[kv_cmd(ida, a.clone())]);
    assert!(cycle_a.logged);
    let pre_a = match cycle_a.outcome(0) {
        Outcome::Kv(o) => o.results,
        other => panic!("a kv call answered {other:?}"),
    };
    let mut got_a = ra.take().expect("a rendered at its position").expect("a");
    assert!(applied(&got_a[0]), "{got_a:?}");
    assert_eq!(got_a[0]["expiresAt"], json!(ts_jsonb(t0 + 2 * SEC)));

    // The key has expired when b is planned: b takes it.
    c.advance(4 * SEC);
    let rb = reads
        .register(rid(idb), TENANT, &ops_b, false)
        .expect("register b");
    assert!(c.run(&[kv_cmd(idb, b.clone())]).logged);
    let mut got_b = rb.take().expect("b rendered at its position").expect("b");
    assert!(applied(&got_b[0]), "{got_b:?}");
    assert_eq!(got_b[0]["expiresAt"], json!(ts_jsonb(t0 + 6 * SEC)));
    assert!(got_b[0]["version"].as_u64() > got_a[0]["version"].as_u64());

    // Read off the state as it is now, nothing can be said of a's write: the
    // row is b's. This is all the receiver had before it was answered at its
    // position.
    let now = c.now();
    let late = c
        .node
        .store()
        .read(|r| render_answer(r, TENANT, &ops_a, &pre_a, now, false))
        .expect("render");
    assert!(applied(&late[0]), "{late:?}");
    assert!(late[0].get("expiresAt").is_none(), "{late:?}");

    // The receiver's judgment when each is answered.
    expire_late_puts(&ops_a, &mut got_a, now);
    assert_eq!(
        got_a[0],
        json!({"index":0,"op":"putIfAbsent","applied":false,"reason":"expired",
               "key":"claim","value":null,"version":0})
    );
    expire_late_puts(&ops_b, &mut got_b, now);
    assert!(applied(&got_b[0]), "{got_b:?}");
    assert_eq!(got_b[0]["expiresAt"], json!(ts_jsonb(t0 + 6 * SEC)));
    drop((ra, rb));
}

/// What `expire_late_puts` judges: an applied put that set a ttl and whose
/// own expiry has come. Nothing else: not a key that never expires, not an
/// `incr` (the lifetime it finds is not its own), not a write that lost, not
/// a put whose row was no longer its own when the answer was rendered.
#[test]
fn only_a_put_whose_own_ttl_is_over_is_answered_expired() {
    use crate::rsm::planner::kv::expire_late_puts;
    let ops = ops_for(
        TENANT,
        &json!([
            {"op":"put","ns":"n","key":"a","value":1,"ttlSeconds":5},
            {"op":"put","ns":"n","key":"b","value":1,"ttlSeconds":5},
            {"op":"put","ns":"n","key":"c","value":1,"forever":true},
            {"op":"incr","ns":"n","key":"d","delta":1,"ttlSeconds":5},
            {"op":"putIfAbsent","ns":"n","key":"e","value":1,"ttlSeconds":5},
            {"op":"put","ns":"n","key":"f","value":1,"ttlSeconds":5},
        ]),
    );
    let now = BASE_US;
    let (past, ahead) = (ts_jsonb(now - SEC), ts_jsonb(now + SEC));
    let mut results = vec![
        json!({"index":0,"op":"put","applied":true,"key":"a","value":1,"version":7,"expiresAt":past}),
        json!({"index":1,"op":"put","applied":true,"key":"b","value":1,"version":8,"expiresAt":ahead}),
        json!({"index":2,"op":"put","applied":true,"key":"c","value":1,"version":9,"expiresAt":past}),
        json!({"index":3,"op":"incr","applied":true,"key":"d","value":1,"version":10,"expiresAt":past}),
        json!({"index":4,"op":"putIfAbsent","applied":false,"reason":"exists","key":"e","value":2,"version":3,"expiresAt":past}),
        json!({"index":5,"op":"put","applied":true,"key":"f","value":1,"version":11}),
    ];
    let before = results.clone();
    expire_late_puts(&ops, &mut results, now);
    assert_eq!(
        results[0],
        json!({"index":0,"op":"put","applied":false,"reason":"expired","key":"a","value":null,"version":0})
    );
    assert_eq!(results[1..], before[1..]);
    // The boundary is the reader's: a row is dead AT its expiry (§5.7).
    let mut edge = vec![
        json!({"index":0,"op":"put","applied":true,"key":"a","value":1,"version":7,"expiresAt":ts_jsonb(now)}),
    ];
    expire_late_puts(&ops[..1], &mut edge, now);
    assert_eq!(edge[0]["applied"], false, "{edge:?}");
}

/// Jepsen W4 pause (G-single): a read-only call returned one key of a two-key
/// batch before the other had applied — the RAM keyspaces are read live, and
/// the read landed between the batch's two effects. A reader at the entry gate
/// (`EntryGate::whole`, what `kv_read` holds) that starts in the middle of the
/// entry waits for apply to finish it, and sees the batch whole.
#[test]
fn a_read_at_the_entry_gate_never_sees_half_a_batch() {
    use std::time::Duration;

    use crate::rsm::apply::{Applier, Committed as ApplyCommitted, NoNotify};

    use super::apply::cfg;

    let batch = |v: &str| {
        json!([
            {"op":"put","ns":"w4","key":"a","value":v,"forever":true},
            {"op":"put","ns":"w4","key":"b","value":v,"forever":true},
        ])
    };
    let mut c = Cell::new("kv-entry-gate");
    assert!(c.run(&[kv_cmd(0x6a7e_0001, batch("old"))]).logged);
    let entry = c
        .plan_entry(&[kv_cmd(0x6a7e_0002, batch("new"))], None)
        .expect("the second batch writes");
    assert!(entry.effects.len() >= 2, "two puts: {:?}", entry.effects);
    let store = c.node.store();
    let (mut a, _) = Applier::open(store, c.node.path(), cfg(), std::sync::Arc::new(NoNotify))
        .expect("open applier");

    let (go, started) = std::sync::mpsc::channel::<()>();
    let (seen_tx, seen) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(move || {
            started.recv().expect("mid-entry");
            let _whole = store.entry_gate().whole();
            let rows = store
                .read(|r| Ok((r.kv(TENANT, "w4", "a")?, r.kv(TENANT, "w4", "b")?)))
                .expect("read");
            seen_tx.send(rows).expect("seen");
        });
        crate::rsm::faults::set_mid_entry_hook(Some(Box::new(move || {
            let _ = go.send(());
            // Ample for a reader that does not wait to read right here.
            std::thread::sleep(Duration::from_millis(200));
        })));
        let done = a.apply(&ApplyCommitted {
            index: 2,
            term: 1,
            entry: entry.into(),
        });
        crate::rsm::faults::set_mid_entry_hook(None);
        done.expect("apply");
    });
    let (ra, rb) = seen.recv().expect("the reader read");
    let (ra, rb) = (ra.expect("a"), rb.expect("b"));
    assert_eq!(
        ra.value, rb.value,
        "half a batch: a={:?} b={:?}",
        ra.value, rb.value
    );
    assert_eq!(
        ra.value,
        b"\"new\"".to_vec(),
        "the whole entry, after it applied"
    );
}

/// The HTTP routes render stored values raw (`render_call_raw`, printed by
/// `to_json_spliced`): byte for byte the answer the tree prints, for every
/// read op and every value shape, with no tree built for the values.
#[test]
fn raw_rendering_prints_the_same_answer_as_the_tree() {
    use crate::rsm::planner::kv::{render_call_raw, to_json_spliced};
    let mut c = Cell::new("kv-raw-render");
    let values = [
        json!({"z": 1, "a": [1, 2.5, -3e7, null, true], "m": {"y": "q\"uote", "b": "\u{e9}\u{0}\n"}}),
        json!("plain string"),
        json!(12345678901234i64),
        json!([{"k": {"deep": [[], {}]}}]),
        json!(null),
        json!(false),
    ];
    for (i, v) in values.iter().enumerate() {
        let r = one(
            &mut c,
            100 + i as u64,
            json!({"op":"put","ns":"raw","key": format!("k{i}"),"value": v,"forever":true}),
        );
        assert!(applied(&r), "{r}");
    }
    let reads = json!([
        {"op":"get","ns":"raw","key":"k0"},
        {"op":"get","ns":"raw","key":"k3"},
        {"op":"get","ns":"raw","key":"missing"},
        {"op":"getMany","ns":"raw","keys":["k1","k2","k4","k5","nope"]},
        {"op":"getPrefix","ns":"raw","prefix":"k"}
    ]);
    let ops = ops_for(TENANT, &reads);
    let pre = vec![KvOpOutcome::Deferred; ops.len()];
    let now = c.now();
    let (tree, raw) = c
        .node
        .store()
        .read(|r| {
            let now = now.max(r.last_now_us()?);
            Ok((
                render_call(r, TENANT, &ops, &pre, now)?,
                render_call_raw(r, TENANT, &ops, &pre, now)?,
            ))
        })
        .expect("render");
    let tree = Value::Array(tree).to_string();
    let raw_printed = to_json_spliced(&Value::Array(raw.clone()));
    assert_eq!(
        raw_printed, tree,
        "the raw answer prints byte for byte as the tree"
    );
    // And the values really were not trees: each is one raw string.
    let first = &raw[0]["value"];
    assert!(
        first.is_string(),
        "a raw value is carried as its text: {first}"
    );
    // The metered answer bytes are the printed ones, not the marker string's.
    let tree_values: Vec<Value> = c
        .node
        .store()
        .read(|r| render_call(r, TENANT, &ops, &pre, now.max(r.last_now_us()?)))
        .expect("render");
    for (t, r) in tree_values.iter().zip(raw.iter()) {
        if let (Some(tv), Some(rv)) = (t.get("value"), r.get("value")) {
            assert_eq!(
                crate::rsm::planner::kv::spliced_len(rv),
                tv.to_string().len(),
                "{tv}"
            );
        }
        let (tr, rr) = (
            t.get("rows").and_then(Value::as_array),
            r.get("rows").and_then(Value::as_array),
        );
        for (trow, rrow) in tr.into_iter().flatten().zip(rr.into_iter().flatten()) {
            let (tv, rv) = (&trow["value"], &rrow["value"]);
            assert_eq!(
                crate::rsm::planner::kv::spliced_len(rv),
                tv.to_string().len(),
                "{tv}"
            );
        }
    }
    // The raw mode never leaks into a later plain render on this thread.
    let again = c
        .node
        .store()
        .read(|r| render_call(r, TENANT, &ops, &pre, now.max(r.last_now_us()?)))
        .expect("render");
    assert!(
        again[0]["value"].is_object(),
        "plain render after raw: {}",
        again[0]["value"]
    );
}
