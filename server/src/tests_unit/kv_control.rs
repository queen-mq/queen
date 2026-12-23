//! The KV and timer limits and switches on every broker of a cluster, and what
//! a limit is checked against (`src/handlers/kv_control.rs`, `src/quota.rs`).
//!
//! A limit and a switch are replicated rows, and each broker checks the calls
//! it takes against its own memory. Until 2026-12-23 a change reached the
//! memory of the broker that served it, and that of the others when they were
//! started again. And a broker counted what a tenant holds when it started;
//! after that it only added up the calls it let in itself.
//!
//! The first part runs whole brokers without their HTTP listener: the
//! handlers, the gate and the loop of each, over the rows of one real group.
//! `rsm/tests/raft_cluster/kv_control.rs` does the same with three nodes. The
//! second part drives the gate alone.
//!
//! The module is a child of `handlers/kv_control.rs` (`#[path]`, resolved from
//! `src/handlers/`), so `use super::*` reaches its private items.

use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::response::Response;
use serde_json::Value;

use super::*;
use crate::auth::AuthedSub;
use crate::config::DEFAULT_TENANT;
use crate::handlers::raft::{build_raft_state_with, dispatch_api};
use crate::handlers::{handle_kv_batch, handle_timers_batch};
use crate::quota::{Limits, Resource, Running, TenantRow, TestKnobs, Verdict};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{NotReady, Rsm, RsmBuildCtx};
use crate::rsm::store::TypedReads;
use crate::tenant::Tenant;

/// The tenant whose limits the tests set.
pub(crate) const TENANT: &str = "acme";

/// How long a test waits for what has to come. The machines are loaded.
const PATIENCE: Duration = Duration::from_secs(60);

const SWITCHES: &str = "/api/v1/system/kv-timers";

// ---------------------------------------------------------------------------
// Whole brokers
// ---------------------------------------------------------------------------

/// How a call was answered: its status, and the `error` of a refusal.
pub(crate) type Said = (u16, String);

pub(crate) fn said(status: u16, error: &str) -> Said {
    (status, error.to_string())
}

pub(crate) fn taken() -> Said {
    said(200, "")
}

/// The refusal of one more row.
pub(crate) fn full() -> Said {
    said(403, "kv_quota_exceeded")
}

async fn read(resp: Response) -> (u16, Value) {
    let status = resp.status().as_u16();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await;
    let body = body.expect("the body of an answer");
    (status, serde_json::from_slice(&body).unwrap_or_default())
}

async fn said_by(resp: Response) -> Said {
    let (status, v) = read(resp).await;
    said(status, v["error"].as_str().unwrap_or_default())
}

/// Look again and again until `want` is seen: a broker has a change within
/// about a second, and later on a loaded machine.
pub(crate) async fn until<T, F>(what: &str, look: impl Fn() -> F, want: T)
where
    T: PartialEq + std::fmt::Debug,
    F: Future<Output = T>,
{
    let end = Instant::now() + PATIENCE;
    loop {
        let seen = look().await;
        if seen == want {
            return;
        }
        assert!(Instant::now() < end, "{what}: {seen:?}, not {want:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// What a broker's gate says in the answer about the switches: the tenants
/// with a limits row, for how many ms a count has been waited for, and the
/// tenants that are full or nearly.
pub(crate) type Gate = (u64, Option<i64>, u64);

/// One broker: its own memory, and the loop that keeps it in line with the
/// rows. It counts a tenant that writes once a second.
pub(crate) struct Broker {
    st: Arc<AppState>,
    follows: JoinHandle<()>,
}

impl Broker {
    /// A broker that starts now, over `rsm`. `needs_grant`: a tenant without a
    /// limits row may not write.
    pub(crate) fn over(rsm: Arc<dyn Rsm>, needs_grant: bool) -> Broker {
        let mut cfg = crate::config::load();
        cfg.kv_quota_count_s = 1;
        cfg.kv_require_grant = needs_grant;
        // The tests are about what a tenant holds, not about how fast it writes.
        cfg.kv_write_rate = u32::MAX;
        cfg.kv_write_burst = u32::MAX;
        let st = build_raft_state_with(&cfg, Some(rsm)).expect("a broker");
        let follows = spawn_kv_control(&st);
        Broker { st, follows }
    }

    /// The broker stops. Its loop ends by itself once nobody uses its state: an
    /// embedded broker that was closed must not keep its directory's store open.
    pub(crate) async fn stop(self) {
        drop(self.st);
        tokio::time::timeout(PATIENCE, self.follows)
            .await
            .expect("the loop outlives its broker")
            .expect("the loop panicked");
    }

    /// `POST /api/v1/kv`, as the tenant.
    async fn kv_answer(&self, ops: Value) -> Response {
        let tenant = Extension(Tenant(TENANT.into()));
        let body = Bytes::from(ops.to_string());
        handle_kv_batch(State(self.st.clone()), tenant, None, body).await
    }

    async fn kv(&self, ops: Value) -> Said {
        said_by(self.kv_answer(ops).await).await
    }

    /// Write `key`, which stays until it is deleted.
    pub(crate) async fn put(&self, key: &str) -> Said {
        let put = json!({"op": "put", "ns": "orders", "key": key, "value": 1, "forever": true});
        self.kv(json!([put])).await
    }

    /// Write `key` until it is there. A cluster of several nodes can answer 503
    /// to a write that it carries out all the same: when that was the last row
    /// there is room for, the next try is refused, and the row is there.
    pub(crate) async fn adds(&self, key: &str) {
        let end = Instant::now() + PATIENCE;
        loop {
            let answer = self.put(key).await;
            if answer == taken() || (answer == full() && self.has(key).await) {
                return;
            }
            assert!(Instant::now() < end, "{key}: {answer:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn has(&self, key: &str) -> bool {
        let get = json!({"op": "get", "ns": "orders", "key": key});
        let (_, v) = read(self.kv_answer(json!([get])).await).await;
        v["results"][0]["found"].as_bool() == Some(true)
    }

    pub(crate) async fn delete(&self, key: &str) -> Said {
        let delete = json!({"op": "delete", "ns": "orders", "key": key});
        self.kv(json!([delete])).await
    }

    /// `POST /api/v1/timers` with one operation, as the tenant.
    async fn timer(&self, op: Value) -> Said {
        let nobody = Extension(AuthedSub(None));
        let tenant = Extension(Tenant(TENANT.into()));
        let body = Bytes::from(json!([op]).to_string());
        said_by(handle_timers_batch(State(self.st.clone()), nobody, tenant, None, body).await).await
    }

    /// Schedule timer `key`, which is not due while a test runs.
    pub(crate) async fn schedule(&self, key: &str) -> Said {
        self.timer(
            json!({"op": "schedule", "queue": "reminders", "timerKey": key, "txn": key,
                          "delayMs": 3_600_000, "payload": "e30="}),
        )
        .await
    }

    async fn cancel(&self, key: &str) -> Said {
        self.timer(json!({"op": "cancel", "queue": "reminders", "timerKey": key}))
            .await
    }

    /// An operator's call that has to work: its answer. A cluster that cannot
    /// take it now answers 503, and it is sent again.
    pub(crate) async fn operator(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        body: Value,
    ) -> Value {
        let body = match body {
            Value::Null => Bytes::new(),
            body => Bytes::from(body.to_string()),
        };
        let end = Instant::now() + PATIENCE;
        loop {
            let call = dispatch_api(&self.st, DEFAULT_TENANT, method, path, query, body.clone());
            let (status, v) = read(call.await).await;
            if status == 200 {
                return v;
            }
            assert!(
                status == 503 && Instant::now() < end,
                "{method} {path}: {status} {v}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Turn the switches that `set` names.
    pub(crate) async fn switch(&self, set: Value) {
        self.operator("POST", SWITCHES, None, set).await;
    }

    /// Give the tenant these limits, and no others.
    pub(crate) async fn limit(&self, mut limits: Value) {
        limits["tenant"] = json!(TENANT);
        limits["kind"] = json!("kv");
        self.operator("POST", "/api/v1/resources/quota", None, limits)
            .await;
    }

    /// Delete the tenant, its limits included.
    pub(crate) async fn delete_tenant(&self) {
        let tenant = format!("tenant={TENANT}");
        let path = "/api/v1/resources/tenant";
        self.operator("DELETE", path, Some(&tenant), Value::Null)
            .await;
    }

    pub(crate) async fn gate(&self) -> Gate {
        let v = self.operator("GET", SWITCHES, None, Value::Null).await;
        let number = |field: &str| v[field].as_u64().unwrap_or_else(|| panic!("{field}: {v}"));
        (
            number("quotaTenants"),
            v["quotaAgeMs"].as_i64(),
            number("quotaHot"),
        )
    }

    /// How many tenants have a limits row, as this broker has it.
    pub(crate) async fn limited(&self) -> u64 {
        self.gate().await.0
    }

    /// Whether the timers fire, as this broker has it.
    pub(crate) async fn fires(&self) -> bool {
        self.st.switches.fire_allowed()
    }

    /// Write over `key`, a row that is there, until this broker refuses it.
    /// Each call that it lets in is charged as a new row until the next count,
    /// so none is sent while a count is waited for: the tenant is refused for
    /// the rows that were counted, whoever wrote them.
    pub(crate) async fn refuses(&self, key: &str) {
        let end = Instant::now() + PATIENCE;
        loop {
            if self.st.quota.waited(TENANT).is_zero() && self.put(key).await == full() {
                return;
            }
            assert!(Instant::now() < end, "it still takes a row");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// The rows that all brokers of a cluster have: here one group of one node.
struct Cell {
    dir: PathBuf,
    group: Arc<RaftFacade>,
}

impl Cell {
    fn open(tag: &str) -> Cell {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        // A small store map keeps the sparse file tiny on a laptop.
        std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
        let dir = std::env::temp_dir().join(format!(
            "queen-kv-control-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let ctx = RsmBuildCtx {
            data_dir: dir.display().to_string(),
            notifier: crate::notify::Notifier::new(false),
            disk_high_pct: 99.0,
            disk_low_pct: 98.0,
        };
        let group = RaftFacade::open(&ctx).unwrap_or_else(|e| panic!("open the group: {e}"));
        Cell {
            dir,
            group: Arc::new(group),
        }
    }

    fn broker(&self) -> Broker {
        Broker::over(self.group.clone(), false)
    }

    /// How many KV rows the tenant has in the store.
    fn rows(&self) -> i64 {
        self.group.with_store_for_test(|r| {
            let mut rows = 0;
            r.scan_kv_tenant(TENANT, usize::MAX, &mut |_, _, _| {
                rows += 1;
                true
            })?;
            Ok(rows)
        })
    }

    async fn close(self, brokers: impl IntoIterator<Item = Broker>) {
        for b in brokers {
            b.stop().await;
        }
        let end = Instant::now() + PATIENCE;
        let mut group = self.group;
        let group = loop {
            match Arc::try_unwrap(group) {
                Ok(group) => break group,
                Err(shared) => {
                    assert!(Instant::now() < end, "the group is still in use");
                    group = shared;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        group.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A switch turned through one broker is turned on the other, both ways. Until
/// 2026-12-23 the other one had the switches of the moment it started: a KV
/// stopped by its switch went on through it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_switch_turned_through_one_broker_holds_on_the_other() {
    let cell = Cell::open("switch");
    let (a, b) = (cell.broker(), cell.broker());
    a.switch(json!({"kv": false, "timersFire": false})).await;
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.put("k"), said(503, "kv_disabled")).await;
        until(name, || on.fires(), false).await;
        // To schedule a timer has a switch of its own.
        assert_eq!(on.schedule("t").await, taken(), "{name}");
    }
    b.switch(json!({"kv": true, "timersFire": true, "timersSchedule": false}))
        .await;
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.schedule("t"), said(503, "timers_disabled")).await;
        until(name, || on.put("k"), taken()).await;
        until(name, || on.fires(), true).await;
    }
    cell.close([a, b]).await;
}

/// A limit set through one broker holds on the other, and so does the one that
/// replaces it. Until 2026-12-23 the other one had the limits of the moment it
/// started, or none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_set_through_one_broker_holds_on_the_other() {
    let cell = Cell::open("limit");
    let (a, b) = (cell.broker(), cell.broker());
    a.limit(json!({"maxRows": 2, "maxTimers": 1})).await;
    until("b has the limits", || b.limited(), 1).await;
    // What is let in is asked for until it is: a row whose call runs while the
    // rows are counted is held for two until the next count.
    for key in ["k1", "k2"] {
        until(key, || b.put(key), taken()).await;
    }
    assert_eq!(b.put("k3").await, full());
    until("t1", || b.schedule("t1"), taken()).await;
    assert_eq!(b.schedule("t2").await, said(403, "timers_quota_exceeded"));
    // More rows, and no limit on the timers.
    a.limit(json!({"maxRows": 5})).await;
    until("k3", || b.put("k3"), taken()).await;
    until("t2", || b.schedule("t2"), taken()).await;
    cell.close([a, b]).await;
}

/// Where a tenant needs a grant, one given through a broker lets it in through
/// the other too, and goes from both when the tenant is deleted. Until
/// 2026-12-23 the other one refused the tenant until it was started again, and
/// served it after it was deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_and_its_removal_reach_the_other_broker() {
    let cell = Cell::open("grant");
    let broker = || Broker::over(cell.group.clone(), true);
    let (a, b) = (broker(), broker());
    let no_grant = said(403, "feature_gated");
    for on in [&a, &b] {
        assert_eq!(on.put("k").await, no_grant);
    }
    a.limit(json!({})).await;
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.put("k"), taken()).await;
    }
    b.delete_tenant().await;
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.put("k"), no_grant.clone()).await;
        assert_eq!(on.limited().await, 0, "{name}");
    }
    cell.close([a, b]).await;
}

/// What one broker let in fills the tenant on the other too. Until 2026-12-23
/// each knew of its own calls only, and three of them let 3,000 rows in under
/// a limit of 1,000.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_counts_what_the_other_broker_let_in() {
    let cell = Cell::open("counts");
    let (a, b) = (cell.broker(), cell.broker());
    a.limit(json!({"maxRows": 10})).await;
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.limited(), 1).await;
    }
    for n in 0..10 {
        let key = format!("k{n}");
        until(&key, || a.put(&key), taken()).await;
    }
    assert_eq!(a.put("more").await, full());
    b.refuses("k0").await;
    assert_eq!(b.gate().await.2, 1, "b refuses for what it counted");
    assert_eq!(b.put("more").await, full());
    assert_eq!(cell.rows(), 10);
    cell.close([a, b]).await;
}

/// What is deleted through one broker leaves room on both: rows, and timers
/// that are cancelled. Until 2026-12-23 nothing was given back: a broker that
/// had let in as many rows as the limit says refused every further one until
/// it was started again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_is_deleted_leaves_room_on_every_broker() {
    let cell = Cell::open("deleted");
    let (a, b) = (cell.broker(), cell.broker());
    a.limit(json!({"maxRows": 10, "maxTimers": 1})).await;
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.limited(), 1).await;
    }
    for n in 0..10 {
        let key = format!("k{n}");
        until(&key, || a.put(&key), taken()).await;
    }
    until("t1", || a.schedule("t1"), taken()).await;
    assert_eq!(a.put("more").await, full());
    assert_eq!(a.schedule("t2").await, said(403, "timers_quota_exceeded"));
    b.refuses("k0").await;
    for n in 0..10 {
        assert_eq!(b.delete(&format!("k{n}")).await, taken());
    }
    assert_eq!(b.cancel("t1").await, taken());
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.put(name), taken()).await;
    }
    until("t2", || a.schedule("t2"), taken()).await;
    cell.close([a, b]).await;
}

/// Rows that expire leave room too, although no call says so. Until 2026-12-23
/// they were never given back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_that_expire_leave_room() {
    let cell = Cell::open("expired");
    let (a, b) = (cell.broker(), cell.broker());
    a.limit(json!({"maxRows": 10})).await;
    until("a has the limit", || a.limited(), 1).await;
    let soon = |key: &str| {
        let put = json!({"op": "put", "ns": "orders", "key": key, "value": 1, "ttlSeconds": 1});
        json!([put])
    };
    for n in 0..10 {
        let key = format!("k{n}");
        until(&key, || a.kv(soon(&key)), taken()).await;
    }
    for (name, on) in [("a", &a), ("b", &b)] {
        until(name, || on.put(name), taken()).await;
    }
    cell.close([a, b]).await;
}

/// A broker that is alone lets nothing in over a limit, also while the rows are
/// counted and calls come and go. And the room that deletes make is used again
/// and again: until 2026-12-23 a broker let in as many rows as the limit says,
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broker_alone_never_goes_over_a_limit() {
    const LIMIT: i64 = 40;
    let cell = Cell::open("alone");
    let b = cell.broker();
    b.limit(json!({"maxRows": LIMIT})).await;
    until("the limit", || b.limited(), 1).await;

    // Each writer writes new keys, and deletes its own when it is refused.
    let let_in = AtomicU64::new(0);
    let writer = |w: usize| {
        let (b, let_in) = (&b, &let_in);
        async move {
            let mut mine: Vec<String> = Vec::new();
            for n in 0u64.. {
                if let_in.load(Ordering::Relaxed) >= 4 * LIMIT as u64 {
                    return;
                }
                let key = format!("w{w}-{n}");
                let answer = b.put(&key).await;
                if answer == taken() {
                    let_in.fetch_add(1, Ordering::Relaxed);
                    mine.push(key);
                    continue;
                }
                assert_eq!(answer, full());
                for key in mine.drain(..) {
                    assert_eq!(b.delete(&key).await, taken());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    let done = AtomicBool::new(false);
    let write = async {
        futures_util::future::join_all((0..8).map(writer)).await;
        done.store(true, Ordering::Relaxed);
    };
    let watch = async {
        while !done.load(Ordering::Relaxed) {
            let rows = cell.rows();
            assert!(rows <= LIMIT, "{rows} rows under a limit of {LIMIT}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(PATIENCE, async { tokio::join!(write, watch) })
        .await
        .expect("the room that deletes make is used again");
    cell.close([b]).await;
}

/// One key that is written again and again is one row. Until 2026-12-23 each
/// write was held for a new row, and after as many as the limit says the
/// broker refused every further one until it was started again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_written_again_and_again_is_one_row() {
    let cell = Cell::open("again");
    let b = cell.broker();
    b.limit(json!({"maxRows": 10})).await;
    until("the limit", || b.limited(), 1).await;
    for _ in 0..50 {
        until("the same key", || b.put("k"), taken()).await;
    }
    assert_eq!(cell.rows(), 1);
    cell.close([b]).await;
}

/// The answer about the switches says what this broker's gate does. Until
/// 2026-12-23 it always said 0, null and 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_answer_about_the_switches_shows_this_brokers_gate() {
    let cell = Cell::open("gate");
    let b = cell.broker();
    assert_eq!(b.gate().await, (0, None, 0));
    // A limit on the rate alone: nothing is counted.
    b.limit(json!({"maxReadsPerSecond": 1000})).await;
    until("a rate", || b.gate(), (1, None, 0)).await;
    b.limit(json!({"maxRows": 10})).await;
    until("a limit", || b.gate(), (1, Some(0), 0)).await;
    for n in 0..8 {
        let key = format!("k{n}");
        until(&key, || b.put(&key), taken()).await;
    }
    until("8 rows of 10", || b.gate(), (1, Some(0), 1)).await;
    // The answer to a change says it too.
    let v = b
        .operator("POST", SWITCHES, None, json!({"kv": true}))
        .await;
    assert_eq!(v["kvEnabled"], true, "{v}");
    assert_eq!((&v["quotaTenants"], &v["quotaHot"]), (&json!(1), &json!(1)));
    cell.close([b]).await;
}

/// A count is what the tenant holds now: its rows that have not expired, the
/// bytes of their values and the timers that wait. It walks only what has a
/// limit, and stops once it is past every one: what it says of the rows of a
/// tenant that is past its limit on bytes is not too low.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_count_is_what_the_tenant_holds_now() {
    let cell = Cell::open("usage");
    let b = cell.broker();
    let rows = json!([
        {"op": "put", "ns": "carts", "key": "gone", "value": 1, "ttlSeconds": 1},
        {"op": "put", "ns": "orders", "key": "a", "value": "four", "forever": true},
        {"op": "put", "ns": "orders", "key": "b", "value": 12, "ttlSeconds": 3600},
    ]);
    assert_eq!(b.kv(rows).await, taken());
    for key in ["t1", "t2", "t3"] {
        assert_eq!(b.schedule(key).await, taken());
    }
    assert_eq!(b.cancel("t2").await, taken());

    let count = |tenant: &'static str, rows, bytes, timers| {
        let group = cell.group.clone();
        async move {
            let ctx = ReqCtx::new(tenant, Deadline::after(COUNT_WAIT));
            let caps = KvCaps {
                rows,
                bytes,
                timers,
            };
            let held = group.kv_usage(ctx, caps).await.expect("a count");
            (held.rows, held.bytes, held.timers)
        }
    };
    let all = Some(i64::MAX);
    // `"four"` with its quotes and `12` are 8 bytes.
    until("all", || count(TENANT, all, all, all), (2, 8, 2)).await;
    assert_eq!(count("globex", all, all, all).await, (0, 0, 0));
    assert_eq!(count(TENANT, Some(0), None, None).await, (1, 6, 0));
    assert_eq!(count(TENANT, None, Some(6), None).await, (2, 8, 0));
    assert_eq!(count(TENANT, Some(0), Some(0), None).await, (1, 6, 0));
    assert_eq!(count(TENANT, Some(5), Some(0), None).await, (2, 8, 0));
    assert_eq!(count(TENANT, Some(0), Some(9), None).await, (2, 8, 0));
    assert_eq!(count(TENANT, None, None, Some(0)).await, (0, 0, 1));
    cell.close([b]).await;
}

/// A count reads the size and the expiry of a row without its value: they are
/// what the whole row says.
#[test]
fn a_rows_size_is_what_the_row_says() {
    use crate::rsm::store::rows::{kv_encode, kv_size, KvRow};
    for (value, expires_at_us) in [("", None), ("null", Some(7)), ("[1, 2]", Some(-1))] {
        let row = kv_encode(&KvRow {
            value: value.into(),
            version: 3,
            expires_at_us,
            created_at_us: 5,
            updated_at_us: 6,
        });
        let size = kv_size(&row).expect("a row");
        assert_eq!(size, (value.len(), expires_at_us));
        assert!(kv_size(&row[..value.len() + 2]).is_err(), "a cut row");
    }
}

/// A broker whose group answers nothing.
fn cut_off() -> Arc<AppState> {
    let cfg = crate::config::load();
    build_raft_state_with(&cfg, Some(Arc::new(NotReady::new()))).expect("a broker")
}

/// Rows that cannot be read change nothing: no switch goes back to its default,
/// and no tenant loses its limits.
#[tokio::test]
async fn rows_that_cannot_be_read_change_nothing() {
    let st = cut_off();
    st.switches.set_kv(false);
    st.quota.upsert_limits(TENANT, max_rows(10));
    follow_rows(&st).await;
    assert!(!st.switches.kv_on());
    assert_eq!(st.quota.status().tenants, 1);
}

/// A count that fails says nothing: what was let in stays charged, and the next
/// count is due at once.
#[tokio::test]
async fn a_count_that_fails_is_tried_again() {
    let st = cut_off();
    st.quota.upsert_limits(TENANT, max_rows(10));
    assert_eq!(write(&st.quota, 4), Verdict::Allow);
    let mut counts = st.quota.start_counts();
    let count = counts.pop().expect("a new limit is counted for");
    count_one(Arc::downgrade(&st), st.quota.clone(), count).await;
    assert_eq!(st.quota.delta_of(TENANT), (4, 0, 0));
    assert!(!st.quota.waited(TENANT).is_zero());
    assert_eq!(st.quota.start_counts().len(), 1);
}

// ---------------------------------------------------------------------------
// The gate alone
// ---------------------------------------------------------------------------

const OVER: Verdict = Verdict::OverQuota(Resource::KvRows);

/// What a tenant can have a limit on.
const LIMITED: [Resource; 3] = [Resource::KvRows, Resource::KvBytes, Resource::Timers];

/// A limit of `max` on `what`, and none on the rest.
fn limit_of(what: Resource, max: i64) -> Limits {
    let only = |r: Resource| (r == what).then_some(max);
    Limits {
        enabled: true,
        max_rows: only(Resource::KvRows),
        max_bytes: only(Resource::KvBytes),
        max_timers: only(Resource::Timers),
        ..Limits::default()
    }
}

fn max_rows(max: i64) -> Limits {
    limit_of(Resource::KvRows, max)
}

/// What a count finds: `n` of `what`, and nothing else.
fn holds_of(what: Resource, n: i64) -> Measure {
    let only = |r: Resource| if r == what { n } else { 0 };
    Measure {
        kv_rows: only(Resource::KvRows),
        kv_bytes: only(Resource::KvBytes),
        timer_rows: only(Resource::Timers),
        ..Measure::default()
    }
}

fn holds(rows: i64) -> Measure {
    holds_of(Resource::KvRows, rows)
}

/// The counts that were asked for run, and find `m`: how many they are.
fn count_finds(q: &Quotas, m: Measure) -> usize {
    let counts = q.start_counts();
    let n = counts.len();
    for c in counts {
        q.counted(&c, m);
        q.count_ended(c);
    }
    n
}

/// The counts that were asked for run, and find `rows` rows: how many they are.
fn count(q: &Quotas, rows: i64) -> usize {
    count_finds(q, holds(rows))
}

/// The tenant is counted, and has `n` of `what`.
fn recount(q: &Quotas, what: Resource, n: i64) {
    q.ask_counts();
    assert_eq!(
        count_finds(q, holds_of(what, n)),
        1,
        "{what:?}: none is due"
    );
}

/// A gate whose tenant may have 10 rows, and has `rows` by its last count.
fn gate_at(rows: i64) -> Quotas {
    let q = Quotas::for_test(TestKnobs::default());
    q.set_limits(vec![(TENANT.to_string(), max_rows(10))]);
    assert_eq!(count(&q, rows), 1, "a new limit is counted for");
    q
}

/// A gate whose tenant may have 1,000 of `what`.
fn gate_of(what: Resource) -> Quotas {
    let q = Quotas::for_test(TestKnobs::default());
    q.set_limits(vec![(TENANT.to_string(), limit_of(what, 1_000))]);
    q
}

/// A call that can add `n` of `what`, answered at once if it is let in.
fn add(q: &Quotas, what: Resource, n: i64) -> Verdict {
    match what {
        Resource::KvRows => q.charge_kv_write(TENANT, n, 0),
        Resource::KvBytes => q.charge_kv_write(TENANT, 0, n),
        Resource::Timers => q.charge_timers(TENANT, n),
    }
}

/// A call that writes `rows` rows, answered at once if it is let in.
fn write(q: &Quotas, rows: i64) -> Verdict {
    add(q, Resource::KvRows, rows)
}

/// A count takes out of the delta what had answered when it began, and no more.
/// A call that still ran may have written after the count read the store, and
/// so did a call let in since. Until 2026-12-23 nothing left the delta.
#[test]
fn a_count_takes_out_what_had_answered_when_it_began() {
    let q = gate_at(1);
    for _ in 0..5 {
        assert_eq!(write(&q, 1), Verdict::Allow);
    }
    let runs = q.begin_kv_write(TENANT, 2, 0).expect("there is room");
    let c = q.start_counts().pop().expect("half of the room is used");
    assert_eq!(write(&q, 1), Verdict::Allow);
    assert_eq!(q.delta_of(TENANT), (8, 0, 0));
    // The five calls wrote over one key.
    q.counted(&c, holds(1));
    q.count_ended(c);
    assert_eq!(q.delta_of(TENANT), (3, 0, 0));
    drop(runs);
    // The next one, on the slow clock.
    assert_eq!(count(&q, 4), 0);
    q.ask_counts();
    assert_eq!(count(&q, 4), 1);
    assert_eq!(q.delta_of(TENANT), (0, 0, 0));
}

/// To count is to walk the tenant's rows. One that has no limit on them is
/// never counted, whatever it writes, nor is one that may not write at all.
#[test]
fn a_tenant_without_a_limit_on_what_it_holds_is_never_counted() {
    let q = Quotas::for_test(TestKnobs::default());
    let rate = Limits {
        enabled: true,
        max_writes_per_sec: Some(1_000_000),
        ..Limits::default()
    };
    let off = Limits {
        enabled: false,
        ..max_rows(1)
    };
    q.set_limits(vec![("rate".into(), rate), ("off".into(), off)]);
    for tenant in ["rate", "off", "no-row"] {
        for _ in 0..100 {
            q.charge_kv_write(tenant, 1, 1);
            q.charge_timers(tenant, 1);
        }
    }
    q.ask_counts();
    assert!(q.start_counts().is_empty());
    assert_eq!(q.status().waited_ms, None);
}

/// Rows expire, and other brokers write, with no call here to say so. A tenant
/// that is full or nearly is counted on the slow clock although it writes
/// nothing, so its first call after that is not refused for rows that are gone.
#[test]
fn a_tenant_that_is_full_or_nearly_is_counted_while_it_is_idle() {
    for (rows, counts) in [(10, 1), (8, 1), (5, 0)] {
        let q = gate_at(rows);
        q.ask_counts();
        assert_eq!(count(&q, rows), counts, "{rows} rows of 10");
    }
    let q = gate_at(10);
    assert_eq!(write(&q, 1), OVER);
    assert_eq!(count(&q, 10), 1, "a refusal asks for a count");
    q.ask_counts();
    assert_eq!(count(&q, 3), 1);
    assert_eq!(write(&q, 1), Verdict::Allow);
}

/// What a broker finds in its own group when it starts can be behind, and is
/// that group's alone: the first call asks for a count, and so does the slow
/// clock for a tenant that looks full.
#[test]
fn the_measure_a_broker_starts_with_is_counted_anew() {
    for rows in [2, 10] {
        let q = Quotas::for_test(TestKnobs::default());
        q.refresh(vec![TenantRow {
            tenant: TENANT.into(),
            limits: Some(max_rows(10)),
            measure: holds(rows),
        }]);
        assert!(q.start_counts().is_empty());
        if rows == 10 {
            q.ask_counts();
        } else {
            assert_eq!(write(&q, 1), Verdict::Allow);
        }
        assert_eq!(count(&q, 3), 1, "{rows} rows of 10");
        assert_eq!(write(&q, 1), Verdict::Allow);
    }
}

/// A limit that is raised lets a full tenant write again at once, and one that
/// is lowered refuses it at once. Until 2026-12-23 a full tenant stayed refused
/// after its limit was raised, until the broker was started again.
#[test]
fn a_limit_that_changes_is_in_force_at_once() {
    let q = gate_at(10);
    assert_eq!(write(&q, 1), OVER);
    q.upsert_limits(TENANT, max_rows(20));
    assert_eq!(write(&q, 1), Verdict::Allow);
    q.upsert_limits(TENANT, max_rows(5));
    assert_eq!(write(&q, 1), OVER);

    // A count stops once it is past the limit. What is above it is not known,
    // so a higher limit is no room before the next count.
    let q = gate_at(11);
    q.upsert_limits(TENANT, max_rows(20));
    assert_eq!(write(&q, 1), OVER);
    assert_eq!(count(&q, 15), 1, "a new limit is counted for");
    assert_eq!(write(&q, 1), Verdict::Allow);

    // A full tenant waits until it is well under its limit, but not when it is
    // the limit that moves: a few percent more are room.
    let q = gate_of(Resource::KvRows);
    recount(&q, Resource::KvRows, 1_000);
    assert_eq!(write(&q, 1), OVER);
    q.upsert_limits(TENANT, max_rows(1_050));
    assert_eq!(write(&q, 50), Verdict::Allow);
    assert_eq!(write(&q, 1), OVER);
}

/// The gate takes a `put` over an existing key for a new row, so a tenant that
/// writes over its own keys looks full before the next count. The count finds
/// room, and the tenant goes on. Until 2026-12-23 one with more than 90 % of
/// its limit was refused from then on, until it deleted something: the gate
/// treated it as a tenant that had been full.
#[test]
fn a_tenant_that_writes_over_its_own_keys_is_let_in_after_each_count() {
    for what in LIMITED {
        let q = gate_of(what);
        for round in 0..20 {
            recount(&q, what, 950);
            for n in 0..60 {
                let want = if n < 50 {
                    Verdict::Allow
                } else {
                    Verdict::OverQuota(what)
                };
                assert_eq!(add(&q, what, 1), want, "{what:?}: round {round}, call {n}");
            }
        }
    }
}

/// A tenant that a count found full is let in again once it has 90 % of its
/// limit or less, so that it does not go in and out with every row that goes.
/// Also when the gate had refused it before that count.
#[test]
fn a_tenant_that_a_count_found_full_waits_for_the_band() {
    for what in LIMITED {
        let refusal = Verdict::OverQuota(what);
        // What it has at first, and how many more are let in then.
        for (first, more) in [(1_000, 0), (990, 10)] {
            let q = gate_of(what);
            recount(&q, what, first);
            for _ in 0..more {
                assert_eq!(add(&q, what, 1), Verdict::Allow, "{what:?} at {first}");
            }
            assert_eq!(add(&q, what, 1), refusal, "{what:?} at {first}");
            for left in [1_000, 999, 950, 901] {
                recount(&q, what, left);
                assert_eq!(add(&q, what, 1), refusal, "{what:?} from {first} to {left}");
            }
            recount(&q, what, 900);
            assert_eq!(add(&q, what, 1), Verdict::Allow, "{what:?} from {first}");
        }
    }
}

/// A count that ran while the limit changed stopped at the old one: it says
/// nothing about the new one, and another count follows.
#[test]
fn a_count_for_the_limit_before_is_taken_again() {
    let q = gate_at(5);
    assert_eq!(write(&q, 4), Verdict::Allow);
    q.ask_counts();
    let c = q.start_counts().pop().expect("the tenant wrote");
    q.upsert_limits(TENANT, max_rows(20));
    q.counted(&c, holds(9));
    assert_eq!(q.delta_of(TENANT), (4, 0, 0));
    assert!(q.start_counts().is_empty(), "one count at a time");
    q.count_ended(c);
    assert_eq!(count(&q, 9), 1);
    assert_eq!(q.delta_of(TENANT), (0, 0, 0));
}

/// The end of a call does not wait for the gate's lock, which every KV write of
/// every tenant takes when it begins: here somebody has it until the call has
/// ended. The next count covers the call.
#[test]
fn a_call_that_ends_waits_for_nobody() {
    let q = gate_at(0);
    let running = q.begin_kv_write(TENANT, 1, 1).expect("there is room");
    let (ended, wait) = std::sync::mpsc::channel();
    q.while_locked(|| {
        std::thread::spawn(move || {
            drop(running);
            let _ = ended.send(());
        });
        wait.recv_timeout(PATIENCE)
            .expect("the end of a call waits for the lock");
    });
    q.ask_counts();
    assert_eq!(count(&q, 1), 1);
    assert_eq!(q.delta_of(TENANT), (0, 0, 0));
}

/// A tenant that is deleted and made again, or measured anew by a refresh, has
/// nothing of the calls and the count that began before: when they end, they
/// take nothing off what its own calls are charged.
#[test]
fn what_began_before_a_tenant_was_made_again_takes_nothing_off() {
    let made_again = |q: &Quotas| {
        q.set_limits(vec![]);
        q.set_limits(vec![(TENANT.to_string(), max_rows(10))]);
    };
    let measured = |q: &Quotas| {
        q.refresh(vec![TenantRow {
            tenant: TENANT.into(),
            limits: Some(max_rows(10)),
            measure: holds(2),
        }]);
    };
    let anew: [&dyn Fn(&Quotas); 2] = [&made_again, &measured];
    for (i, anew) in anew.into_iter().enumerate() {
        let q = gate_at(0);
        assert_eq!(write(&q, 1), Verdict::Allow);
        q.ask_counts();
        let old_count = q.start_counts().pop().expect("the tenant wrote");
        let old_call = q.begin_kv_write(TENANT, 3, 0).expect("there is room");
        anew(&q);
        let call = q.begin_kv_write(TENANT, 4, 0).expect("there is room");
        drop(old_call);
        q.counted(&old_count, holds(9));
        q.count_ended(old_count);
        assert_eq!(q.delta_of(TENANT), (4, 0, 0), "case {i}");
        // Its own count, which begins while its call still runs.
        assert_eq!(count(&q, 0), 1, "case {i}");
        assert_eq!(q.delta_of(TENANT), (4, 0, 0), "case {i}");
        drop(call);
        q.ask_counts();
        assert_eq!(count(&q, 4), 1, "case {i}");
        assert_eq!(q.delta_of(TENANT), (0, 0, 0), "case {i}");
    }
}

/// The limits are what the rows say each time they are read: a new one, a
/// changed one, and none for a tenant whose row is gone.
#[test]
fn the_limits_are_what_the_rows_say() {
    let q = Quotas::for_test(TestKnobs {
        require_grant: true,
        ..TestKnobs::default()
    });
    let row = |tenant: &str, max: i64| (tenant.to_string(), max_rows(max));
    q.set_limits(vec![row(TENANT, 1), row("globex", 5)]);
    assert_eq!(write(&q, 1), Verdict::Allow);
    assert_eq!(write(&q, 1), OVER);
    // The same rows again: what was let in is not forgotten.
    q.set_limits(vec![row("globex", 5), row(TENANT, 1)]);
    assert_eq!(write(&q, 1), OVER);
    assert_eq!(q.charge_kv_write("globex", 1, 0), Verdict::Allow);
    q.set_limits(vec![row(TENANT, 3)]);
    assert_eq!(write(&q, 1), Verdict::Allow);
    assert_eq!(q.charge_kv_write("globex", 1, 0), Verdict::NotGranted);
    // Deleted, and made again: it starts anew.
    q.set_limits(vec![]);
    assert_eq!(write(&q, 1), Verdict::NotGranted);
    q.set_limits(vec![row(TENANT, 1)]);
    assert_eq!(write(&q, 1), Verdict::Allow);
}

/// Numbers in no order, and the same ones in every run.
struct Dice(u64);

impl Dice {
    fn new(seed: u64) -> Dice {
        Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % sides as u64) as usize
    }
}

/// A call that was let in and has not answered.
struct Call {
    _running: Running,
    /// How many rows it adds: none when its key is there already.
    adds: i64,
    landed: bool,
}

/// A call that writes one key begins, if it is let in.
fn begin(q: &Quotas, dice: &mut Dice) -> Option<Call> {
    let running = q.begin_kv_write(TENANT, 1, 0).ok()?;
    Some(Call {
        _running: running,
        adds: i64::from(dice.roll(4) > 0),
        landed: false,
    })
}

/// In whatever order calls land and answer, rows go, and counts begin, read the
/// store and end, a broker that is alone never has more rows in the store than
/// the limit. And it lets the tenant in after each count that finds room: at
/// once when no count had found it full, else once it is under the band. Until
/// 2026-12-23 it waited for the band also when it had only looked full.
#[test]
fn no_order_of_calls_and_counts_takes_a_tenant_over_its_limit() {
    const MAX: i64 = 10;
    /// A tenant that was full is let in with this many rows or less. Half of
    /// the limit: many counts find a number between the two.
    const BAND: i64 = 5;
    let (mut full, mut again) = (0i64, 0i64);
    for seed in 1..=300 {
        let mut dice = Dice::new(seed);
        let q = Quotas::for_test(TestKnobs {
            release_percent: 100 * BAND / MAX,
            ..TestKnobs::default()
        });
        q.set_limits(vec![(TENANT.to_string(), max_rows(MAX))]);
        let (mut stored, mut most) = (0i64, 0i64);
        let mut calls: Vec<Call> = Vec::new();
        // The count under way, and how many rows it found.
        let mut counting: Option<(Count, Option<i64>)> = None;
        // Whether the last call was refused, and whether a count found the
        // tenant full and none since that it is under the band.
        let (mut refused, mut was_full) = (false, false);
        for _ in 0..600 {
            match dice.roll(8) {
                0 | 1 => {
                    let call = begin(&q, &mut dice);
                    refused = call.is_none();
                    calls.extend(call);
                }
                2 if !calls.is_empty() => {
                    let at = dice.roll(calls.len());
                    if !calls[at].landed {
                        calls[at].landed = true;
                        stored += calls[at].adds;
                    }
                }
                3 if !calls.is_empty() => {
                    let call = calls.swap_remove(dice.roll(calls.len()));
                    if !call.landed && dice.roll(4) == 0 {
                        // It failed, and its charge is given back.
                        q.refund(TENANT, 1, 0, 0);
                    } else if !call.landed {
                        stored += call.adds;
                    }
                }
                4 if dice.roll(4) == 0 => stored = (stored - 1).max(0),
                5 => q.ask_counts(),
                6 | 7 => match counting.take() {
                    None => counting = q.start_counts().pop().map(|c| (c, None)),
                    // It stops once it is past the limit.
                    Some((c, None)) => counting = Some((c, Some(stored.min(MAX + 1)))),
                    Some((c, Some(found))) => {
                        // One of four fails.
                        if dice.roll(4) > 0 {
                            q.counted(&c, holds(found));
                            was_full = found >= MAX || (was_full && found > BAND);
                            // Room beside what the calls since are charged.
                            if !was_full && found + q.delta_of(TENANT).0 < MAX {
                                let call = begin(&q, &mut dice);
                                assert!(call.is_some(), "seed {seed}: refused at {found} rows");
                                again += i64::from(refused && found > BAND);
                                refused = false;
                                calls.extend(call);
                            }
                        }
                        q.count_ended(c);
                    }
                },
                _ => {}
            }
            assert!(stored <= MAX, "seed {seed}: {stored} rows");
            most = most.max(stored);
        }
        for call in calls.drain(..) {
            stored += if call.landed { 0 } else { call.adds };
        }
        assert!(stored <= MAX, "seed {seed}: {stored} rows at the end");
        full += i64::from(most == MAX);
        if let Some((c, _)) = counting.take() {
            q.count_ended(c);
        }
        q.ask_counts();
        if count(&q, stored) == 1 {
            was_full = stored >= MAX || (was_full && stored > BAND);
        }
        if !was_full && stored < MAX {
            assert_eq!(write(&q, 1), Verdict::Allow, "seed {seed}: {stored} rows");
        }
        // Under the band it is let in whatever was before.
        q.ask_counts();
        count(&q, stored.min(BAND));
        assert_eq!(write(&q, 1), Verdict::Allow, "seed {seed}: there is room");
    }
    assert!(full > 100, "the tenant was full in {full} of 300 runs only");
    assert!(again > 100, "it had only looked full {again} times");
}
