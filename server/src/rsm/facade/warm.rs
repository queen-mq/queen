//! Phase 5 (Calvin's lesson): the stored rows a command's planning and apply
//! will read are loaded into the store's cache BEFORE the command reaches the
//! planner, on the request's own thread ([`warm`]). The first push of a quiet
//! partition, a cold KV key or a cold timer then reads LMDB here, not on the
//! planning thread that every other command waits behind, nor on the apply
//! thread.
//!
//! Nothing to do while every cached keyspace is whole in RAM (the default when
//! it fits its budget), and nothing to do for a command whose rows RAM
//! already holds: those are checked first, without leaving RAM.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use tokio::sync::Semaphore;

use crate::rsm::batcher::Command;
use crate::rsm::planner::kv::KvOp;
use crate::rsm::planner::timers::TimerOp;
use crate::rsm::planner::PushCommand;
use crate::rsm::store::heed_store::HeedStore;
use crate::rsm::store::keys::{self, Counter};
use crate::rsm::store::{rows, Keyspace};

/// Set on SIGTERM so queued or in-flight cold-cache warms stop reading LMDB
/// immediately instead of holding the Tokio blocking pool open for minutes.
static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);

pub(crate) fn begin_shutdown() {
    SHUTTING_DOWN.store(true, Ordering::Release);
}

pub(crate) fn is_shutting_down() -> bool {
    SHUTTING_DOWN.load(Ordering::Acquire)
}

/// Concurrent blocking warm tasks allowed at once (`QUEEN_WARM_CONCURRENCY`,
/// default 64): keeps disk queue depth in the NVMe/Hyperdisk sweet spot
/// without flooding Tokio's blocking pool with thousands of stale closures
/// when the disk saturates.
fn warm_sem() -> &'static Arc<Semaphore> {
    static SEM: OnceLock<Arc<Semaphore>> = OnceLock::new();
    SEM.get_or_init(|| {
        let n = crate::config::env_usize("QUEEN_WARM_CONCURRENCY")
            .unwrap_or(64)
            .clamp(1, 512);
        Arc::new(Semaphore::new(n))
    })
}

/// A row a command will read.
enum Want {
    /// A partition by name: its pid, then its row and the counters an append
    /// bumps.
    Partition(String, String, String),
    /// One key.
    Key(Keyspace, Vec<u8>),
}

/// The partition counters apply bumps on every append.
/// Only `RetainedBytes` is partition-scoped (`apply::partition_scoped`);
/// checking non-existent `Pushed`/`LastPushUs` rows would make `all_cached`
/// return false on every push, forcing a blocking LMDB read even for hot
/// cached partitions.
const APPEND_COUNTERS: [Counter; 1] = [Counter::RetainedBytes];

fn wants_of(command: &Command) -> Vec<Want> {
    let mut out = Vec::new();
    let push = |out: &mut Vec<Want>, c: &PushCommand| {
        out.push(Want::Partition(
            c.tenant.clone(),
            c.queue.clone(),
            c.partition.clone(),
        ))
    };
    match command {
        Command::Push(c) => push(&mut out, c),
        Command::MultiPush(m) => {
            for c in &m.pushes {
                push(&mut out, c);
            }
        }
        Command::Transaction(t) => {
            for c in &t.pushes {
                push(&mut out, c);
            }
            kv_wants(&mut out, &t.tenant, &t.kv);
            timer_wants(&mut out, &t.tenant, &t.timers);
        }
        Command::Kv(k) => kv_wants(&mut out, &k.tenant, &k.ops),
        Command::Timers(t) => timer_wants(&mut out, &t.tenant, &t.ops),
        _ => {}
    }
    out
}

fn kv_wants(out: &mut Vec<Want>, tenant: &str, ops: &[KvOp]) {
    for op in ops {
        match op {
            KvOp::Get { ns, key }
            | KvOp::Put { ns, key, .. }
            | KvOp::Delete { ns, key, .. }
            | KvOp::Incr { ns, key, .. }
            | KvOp::Check { ns, key, .. } => {
                out.push(Want::Key(Keyspace::Kv, keys::kv(tenant, ns, key)));
            }
            KvOp::GetMany { ns, keys: ks } => {
                for key in ks {
                    out.push(Want::Key(Keyspace::Kv, keys::kv(tenant, ns, key)));
                }
            }
            // A prefix read is a scan: it reads LMDB wherever it runs.
            _ => {}
        }
    }
}

fn timer_wants(out: &mut Vec<Want>, tenant: &str, ops: &[TimerOp]) {
    for op in ops {
        out.push(Want::Key(
            Keyspace::Timers,
            keys::timers(tenant, op.queue(), op.key()),
        ));
    }
}

/// Whether RAM alone answers every row `wants` names.
fn all_cached(store: &HeedStore, wants: &[Want]) -> bool {
    wants.iter().all(|w| match w {
        Want::Key(ks, k) => store.peek(*ks, k).is_some(),
        Want::Partition(t, q, p) => {
            let k = keys::partitions_by_key(t, q, p);
            match store.peek(Keyspace::PartitionsByKey, &k) {
                None => false,
                // No row, as RAM can tell (an unsaved delete, or a table
                // loaded whole): nothing more to read.
                Some(None) => true,
                Some(Some(v)) => match rows::u64_decode(&v) {
                    Ok(pid) => {
                        store
                            .peek(Keyspace::Partitions, &keys::pid_key(pid))
                            .is_some()
                            && APPEND_COUNTERS.iter().all(|c| {
                                store
                                    .peek(Keyspace::Counters, &keys::counter_partition_key(pid, *c))
                                    .is_some()
                            })
                    }
                    Err(_) => true,
                },
            }
        }
    })
}

/// Read `wants` through the store in ONE short LMDB read transaction, which
/// caches what it reads from LMDB, stopping early on shutdown or `deadline`.
fn read_all(store: &HeedStore, wants: &[Want], deadline: Option<Instant>) {
    let stop = || is_shutting_down() || deadline.is_some_and(|d| Instant::now() >= d);
    if stop() {
        return;
    }
    let read = store.warm_with_session(stop, |touch| {
        for w in wants {
            if is_shutting_down() || deadline.is_some_and(|d| Instant::now() >= d) {
                break;
            }
            match w {
                Want::Key(ks, k) => {
                    touch(*ks, k)?;
                }
                Want::Partition(t, q, p) => {
                    let k = keys::partitions_by_key(t, q, p);
                    if let Some(v) = touch(Keyspace::PartitionsByKey, &k)? {
                        if let Ok(pid) = rows::u64_decode(&v) {
                            touch(Keyspace::Partitions, &keys::pid_key(pid))?;
                            for c in APPEND_COUNTERS {
                                touch(Keyspace::Counters, &keys::counter_partition_key(pid, c))?;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    });
    // A failed warm only means the planner reads the row itself.
    if let Err(e) = read {
        tracing::debug!(target: "rsm", error = %e, "warming a command's rows failed");
    }
}

/// Load the rows `command` will read into the store's cache before it is
/// planned, on a bounded blocking pool, respecting `deadline` and shutdown.
pub(crate) async fn warm(store: &Arc<HeedStore>, command: &Command, deadline: Instant) {
    if store.cache_whole() || is_shutting_down() || Instant::now() >= deadline {
        return;
    }
    let wants = wants_of(command);
    if wants.is_empty() || all_cached(store, &wants) {
        return;
    }
    let Ok(Ok(permit)) = tokio::time::timeout_at(
        tokio::time::Instant::from_std(deadline),
        warm_sem().clone().acquire_owned(),
    )
    .await
    else {
        return;
    };
    if is_shutting_down() || Instant::now() >= deadline {
        drop(permit);
        return;
    }
    let store = store.clone();
    let _ = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read_all(&store, &wants, Some(deadline));
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rsm::store::{Store, StoreOpts, Writes};

    /// A cold partition's rows are read into the cache by the warm, and a warm
    /// command finds them there without leaving RAM.
    #[test]
    fn a_warm_loads_a_cold_partitions_rows_and_then_finds_them_cached() {
        let dir = std::env::temp_dir().join(format!("queen-warm-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let opts = StoreOpts {
            map_bytes: Some(64 << 20),
            cache_bytes: 1,
            ..Default::default()
        };
        let store = Arc::new(HeedStore::open(&dir, &opts).expect("open"));
        {
            let mut w = store.write().expect("write");
            w.put_raw(
                Keyspace::PartitionsByKey,
                &keys::partitions_by_key("t", "q", "p"),
                &rows::u64_encode(7),
            )
            .expect("name");
            w.put_raw(Keyspace::Partitions, &keys::pid_key(7), b"row")
                .expect("row");
            for c in APPEND_COUNTERS {
                w.put_raw(
                    Keyspace::Counters,
                    &keys::counter_partition(7, c),
                    &rows::i64_encode(1),
                )
                .expect("counter");
            }
            w.durable_commit().expect("durable");
        }
        store.trim_cache();
        assert!(!store.cache_whole());
        let wants = vec![Want::Partition("t".into(), "q".into(), "p".into())];
        assert!(!all_cached(&store, &wants), "every row was dropped");
        read_all(&store, &wants, None);
        assert!(all_cached(&store, &wants), "the warm cached them");
        // A partition that does not exist yet: RAM cannot say so once the
        // table is not whole (no row is no proof there is none), so its
        // first push reads LMDB here, on its own request's thread, once.
        let new = vec![Want::Partition("t".into(), "q".into(), "new".into())];
        assert!(!all_cached(&store, &new));
        read_all(&store, &new, None);
        assert!(
            !all_cached(&store, &new),
            "nothing to cache for a row that is not there"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn warm_skips_when_deadline_has_already_elapsed() {
        let dir = std::env::temp_dir().join(format!("queen-warm-dl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let opts = StoreOpts {
            map_bytes: Some(64 << 20),
            cache_bytes: 1,
            ..Default::default()
        };
        let store = Arc::new(HeedStore::open(&dir, &opts).expect("open"));
        {
            let mut w = store.write().expect("write");
            w.put_raw(
                Keyspace::PartitionsByKey,
                &keys::partitions_by_key("t", "q", "p"),
                &rows::u64_encode(9),
            )
            .expect("name");
            w.put_raw(Keyspace::Partitions, &keys::pid_key(9), b"row")
                .expect("row");
            w.durable_commit().expect("durable");
        }
        store.trim_cache();
        let before = store.metrics().cache_misses.load(Ordering::Relaxed);
        let cmd = Command::Push(PushCommand {
            request_id: [0u8; 16],
            tenant: "t".into(),
            queue: "q".into(),
            partition: "p".into(),
            items: Vec::new(),
            create_cfg: crate::rsm::tests::apply::queue_config(0),
            links: Default::default(),
        });
        let past = Instant::now() - std::time::Duration::from_secs(1);
        warm(&store, &cmd, past).await;
        assert_eq!(
            store.metrics().cache_misses.load(Ordering::Relaxed),
            before,
            "an already-expired command must not touch LMDB"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn warm_hits_ram_without_lmdb_misses_when_only_retained_bytes_counter_exists() {
        // Real `Applier` only writes `Counter::RetainedBytes` (and `DlqCount`) at
        // partition scope (`apply::partition_scoped`). Regression: warming
        // nonexistent `Pushed`/`LastPushUs` rows used to make `all_cached` always
        // return false and hit LMDB on every push even for hot cached partitions.
        let dir = std::env::temp_dir().join(format!("queen-warm-hot-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let opts = StoreOpts {
            map_bytes: Some(64 << 20),
            cache_bytes: 1 << 20,
            ..Default::default()
        };
        let store = Arc::new(HeedStore::open(&dir, &opts).expect("open"));
        {
            let mut w = store.write().expect("write");
            w.put_raw(
                Keyspace::PartitionsByKey,
                &keys::partitions_by_key("t", "q", "p"),
                &rows::u64_encode(11),
            )
            .expect("name");
            w.put_raw(Keyspace::Partitions, &keys::pid_key(11), b"row")
                .expect("row");
            w.put_raw(
                Keyspace::Counters,
                &keys::counter_partition(11, Counter::RetainedBytes),
                &rows::i64_encode(128),
            )
            .expect("retained_bytes");
            w.durable_commit().expect("durable");
        }
        store.set_cache_budget(1);
        store.trim_cache();
        store.set_cache_budget(1 << 20);
        assert!(!store.cache_whole());

        let cmd = Command::Push(PushCommand {
            request_id: [0u8; 16],
            tenant: "t".into(),
            queue: "q".into(),
            partition: "p".into(),
            items: Vec::new(),
            create_cfg: crate::rsm::tests::apply::queue_config(0),
            links: Default::default(),
        });
        let dl = Instant::now() + std::time::Duration::from_secs(5);
        warm(&store, &cmd, dl).await;
        let after_first = store.metrics().cache_misses.load(Ordering::Relaxed);
        assert!(after_first >= 3, "first warm loaded cold rows from LMDB");

        warm(&store, &cmd, dl).await;
        assert_eq!(
            store.metrics().cache_misses.load(Ordering::Relaxed),
            after_first,
            "second warm on a cached partition must stay in RAM with zero LMDB misses"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
