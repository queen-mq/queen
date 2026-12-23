//! Who owns what (`crate::rsm::owner`, PLAN_GROUPS_AND_MOVES.md part 0).
//!
//! What they prove:
//! - every row a real workload leaves in a store has an owner, and the rows a
//!   move would copy for a namespace are exactly the rows owned by it: the
//!   walk by prefixes finds them all, and finds nothing of anyone else;
//! - an effect names its owners: a configure that moves a queue's label names
//!   both namespaces, the broker's own KV namespaces are the group's, a move's
//!   import is judged by the rows it brings;
//! - the KV expiry index keeps two keys that share an expiry instant and a
//!   version apart (a row that arrived by a move keeps its version);
//! - a lease tag names a group up to the cap, and the largest partition id is
//!   exact in JavaScript.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::namespaces;
use crate::rsm::batcher::BatcherConfig;
use crate::rsm::effect::{Effect, GroupMeta, ImportedRow, Pid, SubscriptionMode};
use crate::rsm::facade::groups::{group_place, placement_with};
use crate::rsm::facade::real::RaftFacade;
use crate::rsm::facade::{
    AckReq, ApiReq, Deadline, KvReq, PopReq, PushReq, ReqCtx, Rsm, RsmBuildCtx, TimersReq,
};
use crate::rsm::owner::{
    effect_owners, for_each_row, keyspace_role, row_owner, KeyspaceRole, NsKey, Owner, OwnerReads,
    StoreOwner,
};
use crate::rsm::store::rows::KvRow;
use crate::rsm::store::{Keyspace, Reads, Store, TypedReads, TypedWrites, Writes};

use super::store::TempStore;

const TENANT: &str = "acme";

static SEQ: AtomicU64 = AtomicU64::new(0);

fn scratch(tag: &str) -> PathBuf {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-owner-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn build_ctx(dir: &Path) -> RsmBuildCtx {
    RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    }
}

fn ctx() -> ReqCtx {
    ReqCtx::new(TENANT, Deadline::after(Duration::from_secs(10)))
}

async fn open_one(dir: &Path) -> Arc<RaftFacade> {
    let pins = Arc::new(HashMap::new());
    let batcher = BatcherConfig {
        maintenance_every_ms: 0,
        ..BatcherConfig::from_env()
    };
    let f = RaftFacade::open_group_for_test(
        &build_ctx(dir),
        batcher,
        placement_with(0, 1, 0, &pins),
        group_place(0, 1, &pins),
    )
    .expect("open the group");
    let end = Instant::now() + Duration::from_secs(20);
    while !f.cluster_allows(crate::rsm::effect::VERSION_9) {
        assert!(Instant::now() < end, "the group never reached version 9");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Arc::new(f)
}

async fn api(r: &dyn Rsm, method: &str, path: &str, body: Value) -> (u16, Value) {
    let out = r
        .api(
            ctx(),
            ApiReq {
                method: method.into(),
                path: path.into(),
                query: None,
                body: body.to_string().into_bytes(),
            },
        )
        .await
        .unwrap_or_else(|e| panic!("{method} {path}: {e}"));
    (
        out.status,
        serde_json::from_str(&out.body).unwrap_or(Value::Null),
    )
}

async fn push(r: &dyn Rsm, items: Value) {
    let out = r
        .push(
            ctx(),
            PushReq {
                raw: json!({ "items": items }).to_string().into_bytes(),
            },
        )
        .await
        .expect("push");
    let answer: Value = serde_json::from_str(&out.body).expect("push answer");
    for a in answer.as_array().expect("items") {
        assert_eq!(a["status"], "queued", "push: {a}");
    }
}

async fn pop(r: &dyn Rsm, queue: &str, group: Option<&str>) -> Value {
    let out = r
        .pop_wildcard(
            ctx(),
            PopReq {
                queue: queue.into(),
                group: group.map(str::to_string),
                batch: 10,
                auto_ack: false,
                wait: false,
                timeout_ms: 1000,
                options: Default::default(),
            },
        )
        .await
        .expect("pop");
    assert!(!out.empty, "pop {queue}: nothing");
    serde_json::from_str(&out.body).expect("pop answer")
}

/// A real workload in one group: queues in `billing` and in the default
/// namespace, consumer groups, a dead letter, KV rows with an expiry, a lock,
/// a timer.
async fn workload(f: &RaftFacade) {
    let (s, b) = api(
        f,
        "POST",
        "/api/v1/configure",
        json!({"queue": "billing.orders", "namespace": "billing",
               "options": {"retryLimit": 0, "dlqAfterMaxRetries": true}}),
    )
    .await;
    assert!(s < 300, "configure: {s} {b}");
    let (s, b) = api(f, "POST", "/api/v1/configure", json!({"queue": "plain.q"})).await;
    assert!(s < 300, "configure: {s} {b}");
    push(
        f,
        json!([
            {"queue": "billing.orders", "partition": "p0", "payload": {"n": 1}, "transactionId": "b1"},
            {"queue": "billing.orders", "partition": "p0", "payload": {"n": 2}, "transactionId": "b2"},
            {"queue": "billing.orders", "partition": "p1", "payload": {"n": 3}, "transactionId": "b3"},
            {"queue": "plain.q", "partition": "p0", "payload": {"n": 4}, "transactionId": "q1"},
        ]),
    )
    .await;
    let got = pop(f, "billing.orders", None).await;
    let lease = got["leaseId"].clone();
    let pid = got["partitionId"].clone();
    let msgs = got["messages"].as_array().cloned().unwrap_or_default();
    assert!(!msgs.is_empty(), "a batch: {got}");
    let mut acks = Vec::new();
    for (i, m) in msgs.iter().enumerate() {
        acks.push(json!({
            "transactionId": m["transactionId"],
            "partitionId": pid,
            "leaseId": lease,
            "status": if i == 0 { "failed" } else { "completed" },
            "error": "boom",
        }));
    }
    f.ack(
        ctx(),
        AckReq {
            queue: None,
            group: String::new(),
            raw: json!({"consumerGroup": "__QUEUE_MODE__", "acknowledgments": acks})
                .to_string()
                .into_bytes(),
        },
    )
    .await
    .expect("ack");
    pop(f, "plain.q", Some("g1")).await;
    let out = f
        .kv(
            ctx(),
            KvReq {
                ops: vec![
                    json!({"op": "put", "ns": "billing", "key": "k1", "value": {"a": 1}, "ttlSeconds": 3600}),
                    json!({"op": "put", "ns": "other", "key": "k2", "value": {"b": 2}, "forever": true}),
                ],
            },
        )
        .await
        .expect("kv");
    assert_eq!(out.results.len(), 2, "kv: {:?}", out.results);
    f.timers_apply(
        ctx(),
        TimersReq {
            ops: vec![
                json!({"op": "schedule", "queue": "billing.orders", "timerKey": "t1",
                             "delayMs": 600_000, "txn": "tm1", "payload": "e30="}),
            ],
            producer_sub: None,
        },
    )
    .await
    .expect("timer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_row_has_an_owner_and_a_namespaces_walk_finds_exactly_its_own() {
    let dir = scratch("walk");
    let f = open_one(&dir).await;
    workload(&f).await;
    let billing = NsKey::new(TENANT, "billing");
    let (owned, walked, indexes) = f.with_store_for_test(|r| {
        let reads = StoreOwner(r);
        let mut owned: BTreeSet<(u8, Vec<u8>)> = BTreeSet::new();
        let mut indexes: BTreeSet<u8> = BTreeSet::new();
        for ks in Keyspace::ALL {
            let mut bad: Option<String> = None;
            r.scan_raw(
                ks,
                &[],
                &[],
                usize::MAX,
                &mut |k, v| match row_owner(ks, k, v, &reads) {
                    None => {
                        bad = Some(format!("{ks:?} row {k:?} has no owner"));
                        false
                    }
                    Some(o) => {
                        if o.covers(&billing) {
                            match keyspace_role(ks) {
                                KeyspaceRole::Row => {
                                    owned.insert((ks.slot() as u8, k.to_vec()));
                                }
                                KeyspaceRole::Index => {
                                    indexes.insert(ks.slot() as u8);
                                }
                                _ => {}
                            }
                        }
                        true
                    }
                },
            )?;
            assert!(bad.is_none(), "{}", bad.unwrap_or_default());
        }
        let mut walked: BTreeSet<(u8, Vec<u8>)> = BTreeSet::new();
        for_each_row(r, &billing, &[], &mut |ks, k, _v| {
            assert_eq!(keyspace_role(ks), KeyspaceRole::Row, "{ks:?} is not a row");
            assert!(
                walked.insert((ks.slot() as u8, k.to_vec())),
                "{ks:?} row {k:?} walked twice"
            );
            true
        })?;
        Ok((owned, walked, indexes))
    });
    assert!(!owned.is_empty(), "the workload left rows of billing");
    for ks in [
        Keyspace::Queues,
        Keyspace::Partitions,
        Keyspace::Dlq,
        Keyspace::Kv,
        Keyspace::Timers,
    ] {
        assert!(
            owned.iter().any(|(s, _)| *s == ks.slot() as u8),
            "billing has {ks:?} rows"
        );
    }
    for ks in [
        Keyspace::KvExpiry,
        Keyspace::TimersDue,
        Keyspace::QueuePartitions,
        Keyspace::PartitionsByKey,
        Keyspace::DlqByPos,
    ] {
        assert!(
            indexes.contains(&(ks.slot() as u8)),
            "billing has a {ks:?} index row"
        );
    }
    let missed: Vec<_> = owned.difference(&walked).collect();
    assert!(
        missed.is_empty(),
        "rows of billing the walk missed: {missed:?}"
    );
    let foreign: Vec<_> = walked.difference(&owned).collect();
    assert!(
        foreign.is_empty(),
        "rows the walk took that are not billing's: {foreign:?}"
    );
    match Arc::try_unwrap(f) {
        Ok(f) => f.shutdown().await,
        Err(_) => panic!("the group is still shared"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Answers from a fixed table.
struct Fake {
    queues: HashMap<(String, String), Option<String>>,
    pids: HashMap<Pid, (String, String)>,
}

impl OwnerReads for Fake {
    fn queue_label(&self, tenant: &str, queue: &str) -> Option<Option<String>> {
        self.queues
            .get(&(tenant.to_string(), queue.to_string()))
            .cloned()
    }
    fn partition_queue(&self, pid: Pid) -> Option<(String, String)> {
        self.pids.get(&pid).cloned()
    }
}

fn fake() -> Fake {
    let mut queues = HashMap::new();
    queues.insert(
        (TENANT.to_string(), "billing.orders".to_string()),
        Some("billing".to_string()),
    );
    queues.insert((TENANT.to_string(), "plain".to_string()), None);
    let mut pids = HashMap::new();
    pids.insert(7, (TENANT.to_string(), "billing.orders".to_string()));
    Fake { queues, pids }
}

fn owners(e: &Effect) -> Vec<Owner> {
    let mut out = Vec::new();
    effect_owners(e, &fake(), &mut out);
    out
}

fn ns(n: &str) -> Owner {
    Owner::Namespace(NsKey::new(TENANT, n))
}

#[test]
fn an_effect_names_its_owners() {
    // A configure that moves a queue's label touches both namespaces.
    let mut cfg = super::samples::queue_config();
    cfg.namespace = Some("ledger".into());
    let e = Effect::QueueUpsert {
        tenant: TENANT.into(),
        queue: "billing.orders".into(),
        cfg,
    };
    assert_eq!(owners(&e), vec![ns("billing"), ns("ledger")]);
    // One that keeps it names one.
    let mut cfg = super::samples::queue_config();
    cfg.namespace = Some("billing".into());
    let e = Effect::QueueUpsert {
        tenant: TENANT.into(),
        queue: "billing.orders".into(),
        cfg,
    };
    assert_eq!(owners(&e), vec![ns("billing")]);
    // A partition's effects find the queue through the partition.
    assert_eq!(
        owners(&Effect::PartitionDelete { pid: 7 }),
        vec![ns("billing")]
    );
    // A partition already gone is the group's (its delete in chunks).
    assert_eq!(
        owners(&Effect::PartitionDelete { pid: 8 }),
        vec![Owner::Group]
    );
    // A queue with no label, and one that does not exist yet, are the
    // default namespace's.
    for q in ["plain", "made.by.its.first.push"] {
        let e = Effect::QueueDelete {
            tenant: TENANT.into(),
            queue: q.into(),
        };
        assert_eq!(owners(&e), vec![ns("")]);
    }
    // KV: a namespace, its locks, the default's locks, the broker's own.
    let kv = |n: &str| Effect::KvDelete {
        tenant: TENANT.into(),
        ns: n.into(),
        key: "k".into(),
    };
    assert_eq!(owners(&kv("billing")), vec![ns("billing")]);
    assert_eq!(owners(&kv("queen-locks.billing")), vec![ns("billing")]);
    assert_eq!(owners(&kv("queen-locks")), vec![ns("")]);
    assert_eq!(owners(&kv("queen-kafka.billing")), vec![ns("billing")]);
    assert_eq!(owners(&kv("queen-kafka")), vec![ns("")]);
    assert_eq!(owners(&kv("queen-s3.billing")), vec![ns("billing")]);
    assert_eq!(owners(&kv("queen-s3")), vec![ns("")]);
    assert_eq!(owners(&kv(namespaces::CATALOG_KV_NS)), vec![Owner::Group]);
    assert_eq!(owners(&kv(namespaces::CROSS_KV_NS)), vec![Owner::Group]);
    // Ephemeral config rows belong to the namespace named in their options.
    assert_eq!(
        owners(&Effect::EphemeralConfigSet {
            tenant: TENANT.into(),
            queue: "inbox".into(),
            options: br#"{"namespace":"billing","maxBytes":1024}"#.to_vec(),
            updated_at_us: 1,
        }),
        vec![ns("billing")]
    );
    assert_eq!(
        owners(&Effect::EphemeralConfigSet {
            tenant: TENANT.into(),
            queue: "plain-eph".into(),
            options: br#"{"maxBytes":1024}"#.to_vec(),
            updated_at_us: 1,
        }),
        vec![ns("")]
    );
    // A discovery group is the namespace it discovers.
    let meta = GroupMeta {
        id: [0; 16],
        partition_name: String::new(),
        namespace: "billing".into(),
        task: String::new(),
        mode: SubscriptionMode::New,
        subscription_timestamp_us: 0,
        conflation: false,
        seeded: false,
        registered_at_us: 0,
    };
    let e = Effect::GroupUpsert {
        tenant: TENANT.into(),
        queue: String::new(),
        group: "workers".into(),
        meta,
    };
    assert_eq!(owners(&e), vec![ns("billing")]);
    // A tenant purge is every namespace of the tenant.
    let e = Effect::TenantPurge {
        tenant: TENANT.into(),
    };
    assert_eq!(owners(&e), vec![Owner::Tenant(TENANT.into())]);
    assert!(Owner::Tenant(TENANT.into()).covers(&NsKey::new(TENANT, "billing")));
    assert!(!Owner::Group.covers(&NsKey::new(TENANT, "billing")));
}

/// The rows of an import are judged by the queues and partitions it brings
/// before those that are here. A row of a queue that neither has is not the
/// default namespace's: the import that brought it was one of its namespace.
#[test]
fn an_import_is_judged_by_the_rows_it_brings() {
    use crate::rsm::store::{keys, rows};
    let row = |ks: Keyspace, key: Vec<u8>, value: Vec<u8>| ImportedRow {
        ks: ks.slot() as u8,
        key,
        value: Some(value),
    };
    let queue = |name: &str, label: &str| {
        let mut cfg = super::samples::queue_config();
        cfg.namespace = Some(label.into());
        let key = keys::queues(TENANT, name);
        row(Keyspace::Queues, key, rows::queue_encode(&cfg))
    };
    let part = |pid: Pid, queue: &str| {
        let p = rows::PartitionRow {
            uuid: [9; 16],
            tenant: TENANT.into(),
            queue: queue.into(),
            partition: "p0".into(),
            last_offset: 3,
            log_start: 0,
            txns_start: 0,
            last_write_at_us: 1,
            oldest_live_at_us: Some(1),
            created_at_us: 1,
            last_created_at_us: 1,
            rows_start: 0,
            unrowed_bytes: 0,
        };
        let key = keys::pid_key(pid).to_vec();
        row(Keyspace::Partitions, key, rows::partition_encode(&p))
    };
    let group = |queue: &str| row(Keyspace::Groups, keys::groups(TENANT, queue, "g"), vec![1]);
    let cursor = |pid: Pid| row(Keyspace::Cursors, keys::cursors(pid, "g"), vec![1]);
    let judged = |rows: Vec<ImportedRow>| owners(&Effect::ImportRows { rows });
    // Queue `new` is nowhere, and comes as one of `ledger`.
    let whole = vec![
        queue("new", "ledger"),
        group("new"),
        part(9, "new"),
        cursor(9),
    ];
    assert_eq!(judged(whole), vec![ns("ledger")]);
    // Whichever comes first in it.
    let upside_down = vec![
        cursor(9),
        part(9, "new"),
        group("new"),
        queue("new", "ledger"),
    ];
    assert_eq!(judged(upside_down), vec![ns("ledger")]);
    // `plain` and partition 7 are here, as another namespace's.
    let over = vec![
        queue("plain", "ledger"),
        group("plain"),
        part(7, "plain"),
        cursor(7),
    ];
    assert_eq!(judged(over), vec![ns("ledger")]);
    // What is here judges the rows that come alone.
    assert_eq!(judged(vec![group("plain")]), vec![ns("")]);
    assert_eq!(judged(vec![cursor(7)]), vec![ns("billing")]);
    // A queue nobody knows.
    let unknown = vec![group("new"), part(9, "new"), cursor(9)];
    assert_eq!(judged(unknown), vec![Owner::Group]);
}

fn kv_row(version: u64, expires: i64) -> KvRow {
    KvRow {
        value: b"1".to_vec(),
        version,
        expires_at_us: Some(expires),
        created_at_us: 1,
        updated_at_us: 1,
    }
}

/// One write transaction, committed and released.
fn write(
    store: &crate::rsm::store::HeedStore,
    f: impl FnOnce(
        &mut <crate::rsm::store::HeedStore as Store>::Write<'_>,
    ) -> crate::rsm::store::Result<()>,
) {
    let mut w = store.write().expect("write");
    f(&mut w).expect("the write");
    w.commit().expect("commit");
}

fn expiry_entries(t: &TempStore) -> Vec<(i64, u64, Vec<u8>)> {
    let mut out = Vec::new();
    t.store
        .as_ref()
        .expect("store")
        .read(|r| {
            r.scan_kv_expiry(usize::MAX, &mut |at, v, k| {
                out.push((at, v, k.to_vec()));
                true
            })
        })
        .expect("scan");
    out
}

#[test]
fn two_keys_with_one_version_and_one_expiry_keep_their_own_index_entries() {
    let t = TempStore::new();
    let store = t.store.as_ref().expect("store");
    // Key a got version 7 here; key b arrived by a move with the version 7 its
    // old sub-cluster gave it, and the same expiry instant.
    write(store, |w| {
        w.put_kv(TENANT, "billing", "a", &kv_row(7, 5_000))?;
        w.put_kv(TENANT, "billing", "b", &kv_row(7, 5_000))
    });
    let a = crate::rsm::store::keys::kv(TENANT, "billing", "a");
    let b = crate::rsm::store::keys::kv(TENANT, "billing", "b");
    let got = expiry_entries(&t);
    assert_eq!(
        got,
        vec![(5_000, 7, a.clone()), (5_000, 7, b.clone())],
        "both keys keep an index entry"
    );
    // Rewriting b moves only b's entry; deleting a removes only a's.
    write(store, |w| {
        w.put_kv(TENANT, "billing", "b", &kv_row(9, 6_000))
    });
    assert_eq!(
        expiry_entries(&t),
        vec![(5_000, 7, a.clone()), (6_000, 9, b.clone())]
    );
    write(store, |w| w.del_kv(TENANT, "billing", "a").map(|_| ()));
    assert_eq!(expiry_entries(&t), vec![(6_000, 9, b.clone())]);
    // And the long form, when it is the one left, goes with its row.
    write(store, |w| {
        w.put_kv(TENANT, "billing", "a", &kv_row(9, 6_000))
    });
    write(store, |w| {
        w.del_kv(TENANT, "billing", "a")?;
        w.del_kv(TENANT, "billing", "b").map(|_| ())
    });
    assert!(
        expiry_entries(&t).is_empty(),
        "every entry went with its row"
    );
    let n = store.read(|r| r.count(Keyspace::KvExpiry)).expect("count");
    assert_eq!(n, 0);
}

#[test]
fn a_lease_tag_and_a_partition_id_name_every_group_up_to_the_cap() {
    let top = namespaces::MAX_GROUPS - 1;
    for g in [1, 9, 10, 99, 100, 999, 1000, top] {
        let tag = namespaces::tag_lease(g, "abc");
        assert_eq!(namespaces::group_of_lease(&tag), Some(g), "{tag}");
        assert_eq!(namespaces::group_of_pid(namespaces::pid_floor(g)), Some(g));
    }
    let largest = ((namespaces::MAX_GROUPS as u64) << namespaces::PID_GROUP_SHIFT) - 1;
    assert!(largest < (1u64 << 53), "a JavaScript number holds every id");
    assert_eq!(namespaces::CATALOG_GROUP, top);
}
