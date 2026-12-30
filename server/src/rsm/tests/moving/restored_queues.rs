//! A tenant's home restored from a backup that is older than the queues, the
//! ephemeral declarations and the aliases of namespaces that live in other
//! sub-clusters. Before the home serves again, its directory names those that
//! are there now, and no other (`facade/groups/mover/directory.rs`).
//!
//! Group 0 is the home. Namespace `billing` lives in group 1, or goes from
//! there to group 2. Some tests bring a real backup back ([`Site`]). The others
//! make what a restore leaves: a home that does not know a queue, because the
//! queue was made in its group alone, or one that names a queue that is not
//! there ([`as_in_a_backup`]).

use std::sync::atomic::AtomicBool;
use std::sync::Mutex;

use super::super::retry::api_until_answered;
use super::*;
use crate::namespaces::CATALOG_KV_NS;
use crate::rsm::effect::{Effect, ImportedRow, QueueConfig};
use crate::rsm::planner::catalog::CatalogOp;
use crate::rsm::planner::timers::implicit_queue_config;
use crate::rsm::store::{keys, rows, Keyspace, TypedReads};

/// Three groups on one node, and a backup of group 0.
struct Site {
    dir: PathBuf,
    backup: PathBuf,
}

impl Site {
    fn new(tag: &str) -> Site {
        Site {
            dir: scratch(tag),
            backup: scratch(&format!("{tag}-backup")),
        }
    }

    /// Back group 0 up, and open the groups again.
    async fn backed_up(&self, gs: Vec<Arc<RaftFacade>>) -> Vec<Arc<RaftFacade>> {
        close(gs).await;
        copy_dir(&self.dir, &self.backup, &["groups"]);
        open_groups(&self.dir, 50).await
    }

    /// Bring group 0 back as it was backed up an hour ago, beside the others
    /// as they are now. It is held, and not checked yet.
    async fn restored(&self, gs: Vec<Arc<RaftFacade>>) -> Vec<Arc<RaftFacade>> {
        close(gs).await;
        restore_dir(&self.backup, &self.dir, &["groups"]);
        let gs = open_groups(&self.dir, 50).await;
        an_hour_old(&gs[0]).await;
        gs[0].hold_for_restore();
        gs
    }

    async fn end(self, gs: Vec<Arc<RaftFacade>>) {
        close(gs).await;
        let _ = std::fs::remove_dir_all(&self.dir);
        let _ = std::fs::remove_dir_all(&self.backup);
    }
}

/// Three groups, `billing` placed in group 1.
async fn billing_placed(dir: &Path) -> Vec<Arc<RaftFacade>> {
    let gs = open_groups(dir, 50).await;
    let r = router_of(&gs);
    place(&r, "billing", 1).await;
    drop(r);
    gs
}

/// Make what the directory of the home names an hour old. A row that is new can
/// be that of a queue that is being made (`rsm::moving::MAKING_US`).
async fn an_hour_old(home: &RaftFacade) {
    let mut names: Vec<ImportedRow> = Vec::new();
    home.with_store_for_test(|r| {
        let limit = usize::MAX;
        r.scan_kv(TENANT, CATALOG_KV_NS, "", None, limit, &mut |key, row| {
            if crate::rsm::moving::is_name(key) {
                let older = rows::KvRow {
                    updated_at_us: row.updated_at_us - 3_600_000_000,
                    ..row
                };
                names.push(ImportedRow {
                    ks: Keyspace::Kv.slot() as u8,
                    key: keys::kv(TENANT, CATALOG_KV_NS, key),
                    value: Some(rows::kv_encode(&older)),
                });
            }
            true
        })
    });
    if names.is_empty() {
        return;
    }
    let older = Effect::ImportRows { rows: names };
    let write = |cx: ReqCtx| {
        let effects = vec![older.clone()];
        async move { home.submit_effects_for_test(&cx, effects).await }
    };
    until_answered(ctx(), write).await.expect("older rows");
}

/// Make group 0 the home that a backup brings back whose directory names
/// `keys` too, all in `billing`. It is held, and not checked yet.
async fn as_in_a_backup(home: &RaftFacade, keys: Vec<String>) {
    let named = |key: String| (key, "billing".to_string());
    let rows: Vec<(String, String)> = keys.into_iter().map(named).collect();
    home.hold_for_restore();
    for some in rows.chunks(500) {
        let op = MoveOp::Directory {
            set: some.to_vec(),
            gone: Vec::new(),
        };
        answer(home, MoveReq::Write(op)).await;
    }
}

/// What the directory of the home names, in the order of its keys: each queue
/// (`q/`), ephemeral declaration (`eph/`) and alias (`alias/`), with its
/// namespace.
pub(super) fn listed(home: &RaftFacade) -> Vec<String> {
    home.with_store_for_test(|r| {
        let mut out = Vec::new();
        let limit = usize::MAX;
        r.scan_kv(TENANT, CATALOG_KV_NS, "", None, limit, &mut |key, row| {
            if crate::rsm::moving::is_name(key) {
                let row = parse(&String::from_utf8_lossy(&row.value));
                let ns = row["namespace"].as_str().expect("a namespace");
                out.push(format!("{key} in {ns}"));
            }
            true
        })?;
        Ok(out)
    })
}

/// Whether group `g` has a queue named `queue`.
pub(super) fn has_queue(g: &RaftFacade, queue: &str) -> bool {
    g.with_store_for_test(|r| Ok(r.queue(TENANT, queue)?.is_some()))
}

// A group that is busy does not take a call, and says so: each call below is
// sent again then, as clients do.

/// Push message `n` to `queue` through `r`, as a client that names no
/// namespace, and what the push says of it.
pub(super) async fn pushed(r: &dyn Rsm, queue: &str, n: u64) -> Value {
    let raw = json!({ "items": [item(queue, "p0", n)] }).to_string();
    let raw = raw.into_bytes();
    let push = |cx: ReqCtx| r.push(cx, PushReq { raw: raw.clone() });
    let out = until_answered(ctx(), push).await.expect("push");
    parse(&out.body)[0]["status"].clone()
}

/// The messages of `queue` that a pop through `r` gets, by their transaction
/// ids.
pub(super) async fn popped(r: &dyn Rsm, queue: &str) -> Vec<String> {
    let pop = |cx: ReqCtx| r.pop_wildcard(cx, pop_req(queue, None, 10));
    let out = until_answered(ctx(), pop).await.expect("pop");
    if out.empty {
        return Vec::new();
    }
    let got = parse(&out.body);
    let messages = got["messages"].as_array().cloned().unwrap_or_default();
    let id = |m: &Value| m["transactionId"].as_str().expect("an id").to_string();
    messages.iter().map(id).collect()
}

/// KV operations `ops` through `r`, and what each of them answers.
pub(super) async fn kv_done(r: &dyn Rsm, ops: Value) -> Vec<Value> {
    let ops = ops.as_array().expect("ops").clone();
    let kv = |cx: ReqCtx| r.kv(cx, KvReq { ops: ops.clone() });
    until_answered(ctx(), kv).await.expect("kv").results
}

/// A call of the HTTP API through `r` that has to succeed: its status and its
/// answer.
pub(super) async fn done(r: &dyn Rsm, method: &str, path: &str, body: Value) -> (u16, Value) {
    let body = match body.is_null() {
        true => Vec::new(),
        false => body.to_string().into_bytes(),
    };
    let req = ApiReq {
        method: method.into(),
        path: path.into(),
        query: None,
        body,
    };
    let out = api_until_answered(r, ctx(), req).await;
    let out = out.unwrap_or_else(|e| panic!("{method} {path}: {e}"));
    assert!(
        out.status < 300,
        "{method} {path}: {} {}",
        out.status,
        out.body
    );
    (out.status, parse(&out.body))
}

/// Place namespace `ns` in group `group` through `r`.
pub(super) async fn place(r: &dyn Rsm, ns: &str, group: usize) {
    let path = format!("/api/v1/namespaces/{ns}");
    done(r, "PUT", &path, json!({ "group": group })).await;
}

/// Configure queue `queue` in namespace `ns` through `r`.
pub(super) async fn configure(r: &dyn Rsm, queue: &str, ns: &str) {
    let body = json!({"queue": queue, "namespace": ns});
    done(r, "POST", "/api/v1/configure", body).await;
}

/// Delete queue `queue` through `r`: once this returns it is gone.
pub(super) async fn delete(r: &dyn Rsm, queue: &str) {
    let path = format!("/api/v1/resources/queues/{queue}");
    let end = Instant::now() + Duration::from_secs(45);
    // 202: it is still being deleted when the call's time is up.
    while done(r, "DELETE", &path, Value::Null).await.0 == 202 {
        assert!(Instant::now() < end, "{queue} is still being deleted");
    }
}

/// Declare ephemeral queue `queue` in namespace `ns` through `r`.
pub(super) async fn declare(r: &dyn Rsm, queue: &str, ns: &str) {
    let body = json!({"queue": queue, "namespace": ns, "options": {"maxLength": 100}});
    done(r, "POST", "/api/v1/ephemeral/configure", body).await;
}

/// Give namespace `ns` the KV namespaces and the locks of `names`.
async fn alias(r: &dyn Rsm, ns: &str, names: Value) {
    let path = format!("/api/v1/namespaces/{ns}/aliases");
    done(r, "PUT", &path, names).await;
}

/// What group `g` answers call `req` of a move.
async fn answer(g: &dyn Rsm, req: MoveReq) -> MoveOut {
    let asked = until_answered(ctx(), |cx| g.moving(cx, req.clone())).await;
    asked.unwrap_or_else(|e| panic!("{req:?}: {e}"))
}

/// Change the directory in group `g`, a home that serves.
async fn change(g: &dyn Rsm, op: CatalogOp) {
    let changed = until_answered(ctx(), |cx| g.catalog_change(cx, op.clone())).await;
    changed.unwrap_or_else(|e| panic!("{op:?}: {e}"));
}

/// Namespace `billing` in group `g`, with two queues and a message in each.
async fn two_queues(g: &dyn Rsm) {
    for queue in ["billing.invoices", "billing.orders"] {
        configure(g, queue, "billing").await;
        assert_eq!(pushed(g, queue, 1).await, "queued");
    }
}

/// The home checks itself: `here` reaches its leader, `rest` the other groups.
async fn check(
    gs: &[Arc<RaftFacade>],
    here: &dyn Rsm,
    rest: &[(usize, Arc<dyn Rsm>)],
) -> Result<mover::RestoreChecked, mover::MoveFailed> {
    let of = |m: &crate::rsm::catalog::MoveRow| groups_of(gs, m.from, m.to);
    mover::check_after_restore(here, &*gs[0], 0, &[], &of, rest, &|_| true).await
}

/// A queue made since the backup, and one deleted since, in a namespace of
/// another sub-cluster. Until 2026-12-23 the restored home did not know the
/// first: a push that named it made a second queue of that name in the home,
/// beside the one that has the messages. And it went on sending the calls for
/// the second one to where it no longer was: nobody could push to that name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_knows_the_queues_made_and_deleted_since() {
    let site = Site::new("restored-queues");
    let gs = billing_placed(&site.dir).await;
    let r = router_of(&gs);
    for queue in ["orders", "refunds"] {
        configure(&r, queue, "billing").await;
    }
    drop(r);
    let gs = site.backed_up(gs).await;
    let r = router_of(&gs);
    configure(&r, "invoices", "billing").await;
    assert_eq!(pushed(&r, "invoices", 1).await, "queued");
    delete(&r, "refunds").await;
    drop(r);
    let gs = site.restored(gs).await;
    assert_eq!(
        listed(&gs[0]),
        ["q/orders in billing", "q/refunds in billing"],
        "as the backup has it"
    );

    let out = checked(&gs, 0, &[]).await;
    assert_eq!((out.written, out.removed), (1, 1), "{out:?}");
    assert!(!gs[0].restore_held());
    assert_eq!(
        listed(&gs[0]),
        ["q/invoices in billing", "q/orders in billing"]
    );
    let r = router_of(&gs);
    assert_eq!(pushed(&r, "invoices", 2).await, "queued");
    assert_eq!(
        popped(&r, "invoices").await,
        ["t-invoices-p0-1", "t-invoices-p0-2"]
    );
    assert!(!has_queue(&gs[0], "invoices"), "there is no second one");
    assert_eq!(pushed(&r, "refunds", 1).await, "queued", "the name is free");
    assert!(has_queue(&gs[0], "refunds") && !has_queue(&gs[1], "refunds"));
    drop(r);
    site.end(gs).await;
}

/// The same of ephemeral declarations and of aliases. Until 2026-12-23 the
/// restored home knew none made since the backup: it served the ephemeral queue
/// itself, and an alias's KV rows and locks were written and given out there a
/// second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_knows_the_aliases_and_ephemeral_queues_made_since() {
    let site = Site::new("restored-names");
    let gs = billing_placed(&site.dir).await;
    let r = router_of(&gs);
    declare(&r, "old-inbox", "billing").await;
    drop(r);
    let gs = site.backed_up(gs).await;
    let r = router_of(&gs);
    declare(&r, "inbox", "billing").await;
    let old = "/api/v1/ephemeral/queue/old-inbox";
    done(&r, "DELETE", old, Value::Null).await;
    let names = json!({"kv": ["rates"], "locks": ["nightly"]});
    alias(&r, "billing", names).await;
    let put = json!([{"op": "put", "ns": "rates", "key": "eur", "value": 7, "forever": true}]);
    kv_done(&r, put).await;
    drop(r);
    let gs = site.restored(gs).await;
    assert_eq!(
        listed(&gs[0]),
        ["eph/old-inbox in billing"],
        "as the backup has it"
    );

    let out = checked(&gs, 0, &[]).await;
    assert_eq!((out.written, out.removed), (3, 1), "{out:?}");
    assert_eq!(
        listed(&gs[0]),
        [
            "alias/kv/rates in billing",
            "alias/lock/nightly in billing",
            "eph/inbox in billing"
        ]
    );
    let r = router_of(&gs);
    let get = json!([{"op": "get", "ns": "rates", "key": "eur"}]);
    let got = kv_done(&r, get).await;
    assert_eq!(got[0]["value"], json!(7), "the row written: {got:?}");
    drop(r);
    site.end(gs).await;
}

/// 2,500 queues made since the backup, and 1,500 deleted. A group lists them
/// page by page, and they go into the log in commands of a bounded size. A
/// check that is cut off in the middle starts again from what is there. A
/// hidden queue gets no row: nobody calls it by its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_takes_many_queues_page_by_page_and_starts_again() {
    let dir = scratch("restored-many");
    let gs = billing_placed(&dir).await;
    let made: Vec<String> = (0..2_500).map(|n| format!("made-{n:04}")).collect();
    let hidden = crate::rsm::route::hidden_queue("made-0000", "audit");
    let upsert = |queue: &String| Effect::QueueUpsert {
        tenant: TENANT.into(),
        queue: queue.clone(),
        cfg: QueueConfig {
            namespace: Some("billing".into()),
            ..implicit_queue_config()
        },
    };
    let mut effects: Vec<Effect> = made.iter().map(upsert).collect();
    effects.push(upsert(&hidden));
    for some in effects.chunks(500) {
        let write = |cx: ReqCtx| {
            let (g, some) = (&gs[1], some.to_vec());
            async move { g.submit_effects_for_test(&cx, some).await }
        };
        until_answered(ctx(), write).await.expect("queues");
    }
    let deleted = (0..1_500).map(|n| format!("q/deleted-{n:04}"));
    as_in_a_backup(&gs[0], deleted.collect()).await;

    // How many names each page has, and how many rows each command that the
    // home took. One that is sent again, because the group was busy, counts
    // once: when it is answered. The first check ends with its second command.
    let pages: Arc<Mutex<Vec<usize>>> = Arc::default();
    let commands: Arc<Mutex<Vec<usize>>> = Arc::default();
    let cut = Arc::new(AtomicBool::new(true));
    let sizes = pages.clone();
    let mut rest = others(&gs, 0);
    rest[0].1 = through(&gs[1], move |g, ctx, req| {
        let sizes = sizes.clone();
        Box::pin(async move {
            let out = g.moving(ctx, req).await;
            if let Ok(MoveOut::Names { names, .. }) = &out {
                sizes.lock().expect("sizes").push(names.len());
            }
            out
        })
    });
    let (sizes, cuts) = (commands.clone(), cut.clone());
    let home = through(&gs[0], move |g, ctx, req| {
        let (sizes, cuts) = (sizes.clone(), cuts.clone());
        Box::pin(async move {
            let rows = match &req {
                MoveReq::Write(MoveOp::Directory { set, gone }) => set.len() + gone.len(),
                _ => return g.moving(ctx, req).await,
            };
            let taken = sizes.lock().expect("sizes").len();
            if taken == 1 && cuts.load(Ordering::Relaxed) {
                return Err(RsmError::InDoubt);
            }
            let out = g.moving(ctx, req).await;
            if out.is_ok() {
                sizes.lock().expect("sizes").push(rows);
            }
            out
        })
    });
    let cut_off = check(&gs, &*home, &rest).await;
    assert!(cut_off.is_err() && gs[0].restore_held(), "{cut_off:?}");
    cut.store(false, Ordering::Relaxed);
    let out = check(&gs, &*home, &rest).await.expect("the next check");
    assert!(!gs[0].restore_held());
    assert_eq!((out.written, out.removed), (1_500, 1_500));

    let want: Vec<String> = made.iter().map(|q| format!("q/{q} in billing")).collect();
    let got = listed(&gs[0]);
    assert!(got == want, "{} rows, not {}", got.len(), want.len());
    let pages = pages.lock().expect("sizes").clone();
    assert!(pages.iter().all(|n| *n <= 2_000), "{pages:?}");
    assert!(pages.contains(&2_000), "more than one page: {pages:?}");
    let commands = commands.lock().expect("sizes").clone();
    let want: [usize; 5] = [1_000, 1_000, 500, 1_000, 500];
    assert_eq!(commands, want, "written, cut off, written, and removed");
    drop((home, rest));
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A page can end at any row, between two kinds of names as well: whatever its
/// size, the pages together name everything once and in order. So do those of
/// the home's own directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_of_any_size_name_everything_once() {
    let dir = scratch("restored-pages");
    let gs = billing_placed(&dir).await;
    let r = router_of(&gs);
    place(&r, "ledger", 1).await;
    for (queue, ns) in [
        ("accounts", "ledger"),
        ("invoices", "billing"),
        ("orders", "billing"),
        ("totals", "ledger"),
    ] {
        configure(&r, queue, ns).await;
    }
    for (queue, ns) in [
        ("asks", "ledger"),
        ("inbox", "billing"),
        ("news", "billing"),
    ] {
        declare(&r, queue, ns).await;
    }
    alias(&r, "ledger", json!({"kv": ["books"]})).await;
    let names = json!({"kv": ["rates"], "locks": ["nightly"]});
    alias(&r, "billing", names).await;
    drop(r);
    gs[0].hold_for_restore();
    let of_billing = [
        "alias/kv/rates",
        "alias/lock/nightly",
        "eph/inbox",
        "eph/news",
        "q/invoices",
        "q/orders",
    ];
    let of_the_home = [
        "alias/kv/books",
        "alias/kv/rates",
        "alias/lock/nightly",
        "eph/asks",
        "eph/inbox",
        "eph/news",
        "ns/billing",
        "ns/ledger",
        "q/accounts",
        "q/invoices",
        "q/orders",
        "q/totals",
    ];
    for limit in 1..=14 {
        let (mut keys, mut after) = (Vec::new(), String::new());
        loop {
            let req = MoveReq::Names {
                tenant: TENANT.into(),
                namespaces: vec!["billing".into()],
                after,
                limit,
            };
            let MoveOut::Names { names, next } = answer(&*gs[1], req).await else {
                panic!("a page of names answered something else");
            };
            assert!(names.len() <= limit, "{limit}: {names:?}");
            assert!(names.iter().all(|(_, ns)| ns == "billing"), "{names:?}");
            keys.extend(names.into_iter().map(|(key, _)| key));
            match next {
                Some(last) => after = last,
                None => break,
            }
        }
        assert_eq!(keys, of_billing, "names in pages of {limit}");

        let (mut keys, mut after) = (Vec::new(), String::new());
        loop {
            let req = MoveReq::Directory {
                tenant: TENANT.into(),
                after,
                limit,
            };
            let MoveOut::Directory { held, rows, next } = answer(&*gs[0], req).await else {
                panic!("a page of the directory answered something else");
            };
            assert!(held && rows.len() <= limit, "{limit}: {rows:?}");
            keys.extend(rows.into_iter().map(|row| row.key));
            match next {
                Some(last) => after = last,
                None => break,
            }
        }
        assert_eq!(keys, of_the_home, "the directory in pages of {limit}");
    }
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A group says which namespaces live there, and not what they have: it goes
/// down just then, or its leader runs an older release. The home does not know,
/// so it goes on serving nothing, and says which group it waits for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_waits_for_every_group_to_list_its_queues() {
    let dir = scratch("restored-waits");
    let gs = billing_placed(&dir).await;
    configure(&*gs[1], "invoices", "billing").await;
    gs[0].hold_for_restore();
    for e in [
        RsmError::InDoubt,
        RsmError::Internal("move call: an unknown variant".into()),
    ] {
        let mut rest = others(&gs, 0);
        rest[0].1 = through(&gs[1], move |g, ctx, req| {
            let fails = matches!(req, MoveReq::Names { .. }).then(|| e.clone());
            Box::pin(async move {
                match fails {
                    Some(e) => Err(e),
                    None => g.moving(ctx, req).await,
                }
            })
        });
        let out = check(&gs, &*gs[0], &rest).await;
        let e = out.expect_err("group 1 does not list its queues");
        assert!(e.message.contains("sub-cluster 1"), "{e:?}");
        assert!(e.message.contains("upgrade"), "{e:?}");
        assert!(gs[0].restore_held(), "{e:?}");
        let home: &dyn Rsm = &*gs[0];
        let raw = json!({ "items": [item("invoices", "p0", 1)] }).to_string();
        let raw = raw.into_bytes();
        let sent = home.push(short_ctx(500), PushReq { raw }).await;
        let took = sent.is_ok_and(|out| parse(&out.body)[0]["status"] == "queued");
        assert!(!took && !has_queue(&gs[0], "invoices"), "{e:?}");
    }
    checked(&gs, 0, &[]).await;
    assert!(!gs[0].restore_held());
    assert_eq!(listed(&gs[0]), ["q/invoices in billing"]);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `billing` left the home after the backup. The restored home has its queues
/// in the old copy, and lists them by that copy once its check has given
/// `billing` away again. Where `billing` lives now, one of them was deleted
/// since, and another was made. The same check corrects both: a row that it
/// wrote itself is not that of a queue that is being made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_knows_the_queues_of_a_namespace_that_left_it_since() {
    let site = Site::new("restored-left");
    let gs = open_groups(&site.dir, 50).await;
    two_queues(&*gs[0]).await;
    let gs = site.backed_up(gs).await;
    moves(&gs, "m-out", 0, 1).await;
    let r = router_of(&gs);
    delete(&r, "billing.invoices").await;
    configure(&r, "refunds", "billing").await;
    drop(r);
    let gs = site.restored(gs).await;
    assert!(listed(&gs[0]).is_empty(), "as the backup has it");

    let out = checked(&gs, 0, &[given_away("m-out", 0, 1)]).await;
    assert_eq!(out.away, ["billing"], "{out:?}");
    assert_eq!((out.written, out.removed), (1, 1), "{out:?}");
    assert_eq!(
        listed(&gs[0]),
        ["q/billing.orders in billing", "q/refunds in billing"]
    );
    let r = router_of(&gs);
    assert_eq!(pushed(&r, "refunds", 1).await, "queued");
    assert!(has_queue(&gs[1], "refunds") && !has_queue(&gs[0], "refunds"));
    drop(r);
    site.end(gs).await;
}

/// A queue that the home had when it was backed up was deleted since, and made
/// again in a namespace of another sub-cluster: both have one of that name
/// after the restore. Calls go to the later one, as before the restore. Until
/// 2026-12-23 they went to the home's, with the messages of the backup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_that_two_groups_have_is_the_later_queues() {
    let site = Site::new("restored-twice");
    let gs = billing_placed(&site.dir).await;
    let r = router_of(&gs);
    assert_eq!(pushed(&r, "reports", 1).await, "queued");
    drop(r);
    let gs = site.backed_up(gs).await;
    let r = router_of(&gs);
    delete(&r, "reports").await;
    configure(&r, "reports", "billing").await;
    assert_eq!(pushed(&r, "reports", 2).await, "queued");
    drop(r);
    let gs = site.restored(gs).await;
    assert!(has_queue(&gs[0], "reports") && has_queue(&gs[1], "reports"));

    checked(&gs, 0, &[]).await;
    assert_eq!(listed(&gs[0]), ["q/reports in billing"]);
    let r = router_of(&gs);
    assert_eq!(popped(&r, "reports").await, ["t-reports-p0-2"]);
    drop(r);
    site.end(gs).await;
}

/// `billing` is on its way from group 1 to group 2 when the home is checked,
/// and the driver of its move is gone. Until group 1 has given it away it lives
/// there. After that neither group has it for its own: group 2 has all of it
/// and takes it next. The home names the right group, and the queues made
/// since its backup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_knows_the_queues_of_a_namespace_that_moves() {
    for (last, lives) in [("following", 1), ("givenAway", 2)] {
        let dir = scratch("restored-moving");
        let gs = billing_placed(&dir).await;
        configure(&*gs[1], "invoices", "billing").await;
        assert_eq!(pushed(&*gs[1], "invoices", 1).await, "queued");
        let dies = MoveOptions {
            die_after: Some(last),
            ..MoveOptions::default()
        };
        let s = spec("m-r", "billing", 1, 2);
        mover::run(&groups_of(&gs, 1, 2), s, dies, &|_p| {})
            .await
            .expect_err("the driver died");
        gs[0].hold_for_restore();
        let out = checked(&gs, 0, &[]).await;
        assert_eq!((out.written, out.removed), (1, 0), "{last}: {out:?}");
        assert_eq!(listed(&gs[0]), ["q/invoices in billing"], "{last}");
        let row = owner_row(&*gs[0], "billing").await.expect("a row");
        assert_eq!(row.group, lives, "{last}: {row:?}");
        // Group 2 takes it once group 1 has said that it gave it away.
        let end = Instant::now() + Duration::from_secs(30);
        while lives == 2 && watch(&gs, 2).await.taken == 0 {
            assert!(Instant::now() < end, "{last}: group 2 does not take it");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let r = router_of(&gs);
        assert_eq!(pushed(&r, "invoices", 2).await, "queued", "{last}");
        assert_eq!(
            popped(&r, "invoices").await,
            ["t-invoices-p0-1", "t-invoices-p0-2"],
            "{last}"
        );
        drop(r);
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `billing` went from group 1 to group 2, group 2 is lost for good, and group
/// 1 takes back the copy it kept. It does not serve `billing` yet when the home
/// is checked, and nobody can ask group 2. The home names group 1, and the
/// queues of that copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_home_knows_the_queues_of_a_namespace_that_is_taken_back() {
    let dir = scratch("restored-back");
    let gs = billing_placed(&dir).await;
    configure(&*gs[1], "invoices", "billing").await;
    moves(&gs, "m-lost", 1, 2).await;
    let lost = owner_row(&*gs[2], "billing").await.expect("a row");
    let back = MoveSpec {
        version: lost.version + 2,
        ..spec("m-lost-taken-back", "billing", 2, 1)
    };
    let op = MoveOp::TakeBack {
        spec: back,
        undoes: "m-lost".into(),
    };
    answer(&*gs[1], MoveReq::Write(op)).await;
    gs[0].hold_for_restore();
    let mut rest = others(&gs, 0);
    rest.truncate(1);
    let out = check(&gs, &*gs[0], &rest).await.expect("checked");
    assert_eq!(out.elsewhere, ["billing"], "{out:?}");
    assert_eq!((out.written, out.removed), (1, 0), "{out:?}");
    assert_eq!(listed(&gs[0]), ["q/invoices in billing"]);
    let row = owner_row(&*gs[0], "billing").await.expect("a row");
    assert_eq!(row.group, 1, "{row:?}");
    drop(rest);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A home that is held gives no name out: by its old list a name can be free
/// that a queue of another sub-cluster has. Until 2026-12-23 it gave them out.
/// And a correction that comes late, when the home serves, changes nothing:
/// from then on the home keeps its list itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_home_gives_no_name_out_and_a_late_correction_changes_nothing() {
    let dir = scratch("restored-late");
    let gs = billing_placed(&dir).await;
    let r = router_of(&gs);
    configure(&r, "orders", "billing").await;
    drop(r);
    gs[0].hold_for_restore();
    let assign = CatalogOp::AssignQueue {
        queue: "refunds".into(),
        namespace: "billing".into(),
    };
    let declared = CatalogOp::AssignEphQueue {
        queue: "inbox".into(),
        namespace: "billing".into(),
    };
    let alias = CatalogOp::Alias {
        kind: "kv".into(),
        name: "rates".into(),
        namespace: "billing".into(),
    };
    let placed = CatalogOp::Place {
        namespace: "ledger".into(),
        group: 2,
    };
    for op in [assign.clone(), declared, alias, placed] {
        let out = gs[0].catalog_change(short_ctx(300), op.clone()).await;
        assert!(out.is_err(), "held, and yet: {op:?}");
    }
    checked(&gs, 0, &[]).await;
    assert_eq!(listed(&gs[0]), ["q/orders in billing"]);

    let orders = gs[0]
        .with_store_for_test(|r| r.kv(TENANT, CATALOG_KV_NS, "q/orders"))
        .expect("a row");
    let late = MoveOp::Directory {
        set: vec![("q/refunds".into(), "billing".into())],
        gone: vec![("q/orders".into(), orders.version)],
    };
    answer(&*gs[0], MoveReq::Write(late)).await;
    assert_eq!(listed(&gs[0]), ["q/orders in billing"]);
    change(&*gs[0], assign).await;
    assert_eq!(
        listed(&gs[0]),
        ["q/orders in billing", "q/refunds in billing"]
    );
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `billing` left the home, and one of its queues is deleted where it lives
/// now. Until 2026-12-23 the cleanup of the copy that the home had kept wrote
/// that queue into the list again, as the copy had it, and calls for it went
/// where it no longer was. A home that is restored from before such a move
/// cleans its copy up right after its check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cleanup_of_a_kept_copy_does_not_list_a_deleted_queue_again() {
    let dir = scratch("cleanup-lists");
    let gs = open_groups(&dir, 50).await;
    two_queues(&*gs[0]).await;
    moves(&gs, "m-out", 0, 1).await;
    assert_eq!(
        listed(&gs[0]),
        [
            "q/billing.invoices in billing",
            "q/billing.orders in billing"
        ]
    );
    let r = router_of(&gs);
    delete(&r, "billing.invoices").await;
    drop(r);
    assert_eq!(listed(&gs[0]), ["q/billing.orders in billing"]);
    keep_time_over(&gs[0], "billing").await;
    copy_goes(&gs, 0, "billing").await;
    assert_eq!(listed(&gs[0]), ["q/billing.orders in billing"]);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Group 1 was restored too, from before `billing` came to it, and holds
/// `billing` until a person has decided. That it does not have a queue proves
/// nothing then: the home goes on naming the queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_held_by_its_own_group_keeps_its_rows() {
    let dir = scratch("restored-doubt");
    let gs = billing_placed(&dir).await;
    let r = router_of(&gs);
    configure(&r, "orders", "billing").await;
    drop(r);
    as_in_a_backup(&gs[0], vec!["q/lost".into()]).await;
    let spec = spec("m-r", "billing", 0, 1);
    let held_there = MoveReq::Write(MoveOp::RestoredHold { spec });
    answer(&*gs[1], held_there).await;
    let out = checked(&gs, 0, &[]).await;
    assert_eq!((out.written, out.removed), (0, 0), "{out:?}");
    assert_eq!(listed(&gs[0]), ["q/lost in billing", "q/orders in billing"]);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two sub-clusters restored at once answer each other while they are held:
/// neither waits for the other's check. Group 1 comes back from before
/// `billing` went on to group 2, so both say that they have it. The later owner
/// is right, and what it has is what the home names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_restored_sub_clusters_answer_each_other() {
    let dir = scratch("restored-both");
    let gs = billing_placed(&dir).await;
    let r = router_of(&gs);
    for queue in ["orders", "refunds"] {
        configure(&r, queue, "billing").await;
    }
    drop(r);
    let mut then = Vec::new();
    for g in [0, 1] {
        then.push(owner_row(&*gs[g], "billing").await.expect("a row"));
    }
    moves(&gs, "m-on", 1, 2).await;
    let r = router_of(&gs);
    delete(&r, "refunds").await;
    drop(r);
    configure(&*gs[2], "invoices", "billing").await;
    // Both backups are from before the move.
    for (g, row) in then.iter().enumerate() {
        let row = row.to_json();
        set_owner_row(&gs[g], "billing", |_| Some(row.clone())).await;
    }
    as_in_a_backup(&gs[0], vec!["q/refunds".into()]).await;
    gs[1].hold_for_restore();
    assert!(has_queue(&gs[1], "refunds"), "group 1's old copy has it");

    let on = given_away("m-on", 1, 2);
    let out = checked(&gs, 0, std::slice::from_ref(&on)).await;
    assert_eq!(out.elsewhere, ["billing"], "{out:?}");
    assert_eq!((out.written, out.removed), (1, 1), "{out:?}");
    assert_eq!(
        listed(&gs[0]),
        ["q/invoices in billing", "q/orders in billing"]
    );
    let out = checked(&gs, 1, &[on]).await;
    assert_eq!(out.away, ["billing"], "{out:?}");
    assert!(!gs[0].restore_held() && !gs[1].restore_held());
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A configure gives its queue a row in the home first, and then makes the
/// queue in its group. The member of the home's group that took it was checked
/// already, and the one that leads now is not. A row that new whose queue is
/// not there is not removed, and the check is not over: the next one finds the
/// queue. When nobody makes it, its row goes once it is old.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_that_is_being_made_keeps_its_row() {
    for comes in [true, false] {
        let dir = scratch("restored-making");
        let gs = billing_placed(&dir).await;
        let first = CatalogOp::AssignQueue {
            queue: "invoices".into(),
            namespace: "billing".into(),
        };
        change(&*gs[0], first).await;
        // The next leader begins, and is held.
        close(gs).await;
        let gs = open_groups(&dir, 50).await;
        gs[0].hold_for_restore();
        let out = check(&gs, &*gs[0], &others(&gs, 0)).await;
        assert!(out.is_err() && gs[0].restore_held(), "{out:?}");
        assert_eq!(listed(&gs[0]), ["q/invoices in billing"]);

        if comes {
            configure(&*gs[1], "invoices", "billing").await;
        } else {
            gs[0].release_restore_hold();
            an_hour_old(&gs[0]).await;
            gs[0].hold_for_restore();
        }
        let out = checked(&gs, 0, &[]).await;
        let removed = usize::from(!comes);
        assert_eq!((out.written, out.removed), (0, removed), "{out:?}");
        assert_eq!(listed(&gs[0]).len(), 1 - removed, "{out:?}");
        close(gs).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A queue is deleted right after its group has listed it. Its delete finds no
/// row to take away, and the check writes one after that. So the check asks
/// again, and takes the row away itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queue_deleted_during_the_check_is_not_listed() {
    let dir = scratch("restored-deleted");
    let gs = billing_placed(&dir).await;
    for queue in ["orders", "refunds"] {
        configure(&*gs[1], queue, "billing").await;
    }
    gs[0].hold_for_restore();
    let deleted = Arc::new(AtomicBool::new(false));
    let mut rest = others(&gs, 0);
    rest[0].1 = through(&gs[1], move |g, ctx, req| {
        let deleted = deleted.clone();
        Box::pin(async move {
            let out = g.moving(ctx, req).await;
            let lists = matches!(out, Ok(MoveOut::Names { .. }));
            if lists && !deleted.swap(true, Ordering::Relaxed) {
                delete(&*g, "refunds").await;
            }
            out
        })
    });
    let out = check(&gs, &*gs[0], &rest).await.expect("checked");
    assert_eq!((out.written, out.removed), (2, 1), "{out:?}");
    assert_eq!(listed(&gs[0]), ["q/orders in billing"]);
    drop(rest);
    close(gs).await;
    let _ = std::fs::remove_dir_all(&dir);
}
