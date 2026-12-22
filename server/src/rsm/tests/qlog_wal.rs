//! The queue logs as the write-ahead log: what a store commit records about
//! them, and what a boot makes of the record.
//!
//! - **[`a_store_commit_records_how_far_the_queue_logs_go`]** — a store commit
//!   (NO durable point) records `meta::QLOG_DURABLE_INDEX` at the applied entry,
//!   in the LIVE store: Phase C keeps `meta` in RAM and persists it only at a
//!   durable point, so a reopen finds the index the last durable point recorded
//!   while the queue logs are AHEAD of it. That is the benign direction: the
//!   boot replays the rest, and the acknowledged records are readable.
//! - **[`a_boot_refuses_queue_logs_behind_the_recorded_index`]** — the check is
//!   NOT vacuous: a store that records an index ABOVE the queue logs' real tail
//!   (the shape of a lost committed record, the queue logs being the only copy of
//!   the payloads) makes the boot REFUSE, naming NA-QLOG-I1, rather than silently
//!   serve a hole. A cluster node has its own copy of the check:
//!   `raft::raft_refuses_queue_logs_behind_the_recorded_index`.
//!
//! The end-to-end kill test (SIGKILL at `qlog.record_written` /
//! `qlog.record_fsynced`) is the crash matrix (`test/raft/crash`), which drives
//! this same path over HTTP.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use super::apply::{
    cfg, group_meta, hashes, open_at, queue_config, store_opts, tmp_dir, uuid, Build, LogWriter,
    Node, BASE_US, QUEUE, TENANT,
};
use crate::rsm::apply::{Committed, SystemClock};
use crate::rsm::effect::{Effect, Pid};
use crate::rsm::qlog::set::QLogReader;
use crate::rsm::qlog::QLogOptions;
use crate::rsm::replicator::local::{LocalReplicator, NoWaker, OpenConfig};
use crate::rsm::replicator::Replicator;
use crate::rsm::store::{meta, HeedStore, Store, TypedReads, TypedWrites, Writes};

const G: &str = "g1";

/// A fixed three-entry script: setup (entry 1, no Append), then two Appends
/// (entries 2 and 3). Deterministic and clock-free.
fn append_script() -> Vec<Committed> {
    let pid: Pid = 1;
    let bucket = (pid % 8) as u16;
    let (t1, t2, t3) = (BASE_US + 1_000, BASE_US + 2_000, BASE_US + 3_000);

    let e1 = Build::new(t1, 1, 0)
        .cmd(vec![
            Effect::QueueUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                cfg: queue_config(t1),
            },
            Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: G.into(),
                meta: group_meta(0, t1),
            },
            Effect::PartitionCreate {
                pid,
                uuid: uuid(pid),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p0".into(),
                created_at_us: t1,
            },
        ])
        .at(1, 1);

    let e2 = Build::new(t2, 2, 100)
        .cmd(vec![Effect::Append {
            pid,
            bucket,
            base_offset: 0,
            count: 2,
            created_at_us: t2,
            hashes: hashes(0xAB, 2),
            blob: vec![0xAB; 24 * 2],
        }])
        .at(2, 1);

    let e3 = Build::new(t3, 2, 200)
        .cmd(vec![Effect::Append {
            pid,
            bucket,
            base_offset: 2,
            count: 2,
            created_at_us: t3,
            hashes: hashes(0xCD, 2),
            blob: vec![0xCD; 24 * 2],
        }])
        .at(3, 1);

    vec![e1, e2, e3]
}

/// `meta::QLOG_DURABLE_INDEX` as a reader sees it LIVE (Phase C: `meta` is a
/// RAM table, read-uncommitted), from a thread of its own — the caller's thread
/// holds the applier's write transaction, and LMDB allows one per thread.
fn live_qlog_durable_index(store: &HeedStore) -> u64 {
    std::thread::scope(|sc| {
        sc.spawn(|| {
            store
                .read(|r| Ok(r.meta_u64(meta::QLOG_DURABLE_INDEX)?.unwrap_or(0)))
                .expect("read the live qlog durable index")
        })
        .join()
        .expect("reader thread")
    })
}

/// The boot of a node over the data directory `dir`.
fn boot_config(dir: &Path) -> OpenConfig {
    OpenConfig {
        node_id: 1,
        data_dir: dir.to_path_buf(),
        qopts: QLogOptions::testing(8 << 10),
        apply_cfg: cfg(),
        apply_channel_capacity: 64,
        replay_deadline: Duration::from_secs(30),
    }
}

fn open_store(dir: &Path) -> Arc<HeedStore> {
    Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("open store"))
}

#[test]
fn a_store_commit_records_how_far_the_queue_logs_go() {
    let dir = tmp_dir("qlog-wal-commit");
    let script = append_script();

    // Entries 1–2 through a DURABLE point — Phase C's only commit that persists
    // `meta`, `QLOG_DURABLE_INDEX` included — then entry 3 through a
    // NON-DURABLE store commit only.
    {
        let mut node = Node::at(dir.clone());
        node.keep();
        {
            let mut w = LogWriter::open(node.path());
            let (mut a, _) = open_at(&node);
            for c in &script[..2] {
                a.apply(&w.write(c)).expect("apply");
            }
            assert_eq!(a.durable_point().expect("durable point"), 2);
            a.apply(&w.write(&script[2])).expect("apply entry 3");
            a.commit().expect("store commit");
            assert_eq!(
                live_qlog_durable_index(node.store()),
                3,
                "a store commit must record that the queue logs hold entry 3, with no \
                 durable point"
            );
        }
        node.close();
    }

    // Reopen: the store is back EXACTLY at the durable point (entry 2) — the
    // plain commit persisted nothing — and so is its record of the queue logs,
    // which are AHEAD of it. The boot replays entry 3 from them.
    let store = open_store(&dir);
    let at = store
        .read(|r| {
            Ok((
                r.applied_index()?,
                r.meta_u64(meta::QLOG_DURABLE_INDEX)?.unwrap_or(0),
            ))
        })
        .expect("read the reopened recovery point");
    assert_eq!(at, (2, 2), "the plain commit of entry 3 persisted nothing");
    let repl = LocalReplicator::open(
        store,
        boot_config(&dir),
        Arc::new(NoWaker),
        Arc::new(SystemClock),
    )
    .expect("the queue logs' tail (3) is not behind the recorded index (2)");
    assert_eq!(repl.applied_index(), 3, "entry 3 was replayed");
    let reader = repl.qlog_reader();
    let qid = QLogReader::queue_id_of(TENANT, QUEUE);
    for (base, seq) in [(0u64, 2u64), (2, 3)] {
        let r = reader
            .read_owned(qid, 1, base)
            .expect("read")
            .unwrap_or_else(|| panic!("the record of entry {seq} is readable"));
        assert_eq!((r.base_offset, r.count, r.seq), (base, 2, seq));
    }
    drop(reader);
    let (_, store) = repl.shutdown().expect("shutdown");
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still shared"))
        .close();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_boot_refuses_queue_logs_behind_the_recorded_index() {
    let dir = tmp_dir("qlog-wal-behind");
    {
        let mut node = Node::at(dir.clone());
        node.keep();
        {
            let mut w = LogWriter::open(node.path());
            let (mut a, _) = open_at(&node);
            for c in &append_script() {
                a.apply(&w.write(c)).expect("apply");
            }
            assert_eq!(a.durable_point().expect("durable point"), 3);
        }
        // Forge the store's record to CLAIM records the queue logs do not have
        // (well past entry 3): the on-disk shape of lost committed records. Phase
        // C: `meta` is persisted only by a DURABLE commit, so that is what the
        // forgery takes.
        {
            let mut w = node.store().write().expect("write handle");
            w.set_meta_u64(meta::QLOG_DURABLE_INDEX, 103)
                .expect("forge the index");
            w.durable_commit()
                .expect("durable commit of the forged meta");
        }
        node.close();
    }

    let err = LocalReplicator::open(
        open_store(&dir),
        boot_config(&dir),
        Arc::new(NoWaker),
        Arc::new(SystemClock),
    )
    .err()
    .expect("booted on queue logs behind the store's recorded index")
    .to_string();
    assert!(
        err.contains("NA-QLOG-I1") && err.contains("BEHIND"),
        "the refusal names the invariant and the direction: {err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
