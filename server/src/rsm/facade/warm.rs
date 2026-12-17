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

use std::sync::Arc;

use crate::rsm::batcher::Command;
use crate::rsm::planner::kv::KvOp;
use crate::rsm::planner::timers::TimerOp;
use crate::rsm::planner::PushCommand;
use crate::rsm::store::heed_store::HeedStore;
use crate::rsm::store::keys::{self, Counter};
use crate::rsm::store::{rows, Keyspace, Reads, Store, TypedReads};

/// A row a command will read.
enum Want {
    /// A partition by name: its pid, then its row and the counters an append
    /// bumps.
    Partition(String, String, String),
    /// One key.
    Key(Keyspace, Vec<u8>),
}

/// The partition counters apply bumps on every append.
const APPEND_COUNTERS: [Counter; 3] =
    [Counter::Pushed, Counter::RetainedBytes, Counter::LastPushUs];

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
                                    .peek(Keyspace::Counters, &keys::counter_partition(pid, *c))
                                    .is_some()
                            })
                    }
                    Err(_) => true,
                },
            }
        }
    })
}

/// Read `wants` through the store, which caches what it reads from LMDB.
fn read_all(store: &HeedStore, wants: &[Want]) {
    let read = store.read(|r| {
        let touch = |ks: Keyspace, k: &[u8]| r.get_with(ks, k, &mut |_| {}).map(|_| ());
        for w in wants {
            match w {
                Want::Key(ks, k) => touch(*ks, k)?,
                Want::Partition(t, q, p) => {
                    if let Some(pid) = r.pid_of(t, q, p)? {
                        touch(Keyspace::Partitions, &keys::pid_key(pid))?;
                        for c in APPEND_COUNTERS {
                            touch(Keyspace::Counters, &keys::counter_partition(pid, c))?;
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
/// planned, on a blocking thread of this request's (the module header).
pub(crate) async fn warm(store: &Arc<HeedStore>, command: &Command) {
    if store.cache_whole() {
        return;
    }
    let wants = wants_of(command);
    if wants.is_empty() || all_cached(store, &wants) {
        return;
    }
    let store = store.clone();
    let _ = tokio::task::spawn_blocking(move || read_all(&store, &wants)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rsm::store::{StoreOpts, Writes};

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
        read_all(&store, &wants);
        assert!(all_cached(&store, &wants), "the warm cached them");
        // A partition that does not exist yet: RAM cannot say so once the
        // table is not whole (no row is no proof there is none), so its
        // first push reads LMDB here, on its own request's thread, once.
        let new = vec![Want::Partition("t".into(), "q".into(), "new".into())];
        assert!(!all_cached(&store, &new));
        read_all(&store, &new);
        assert!(
            !all_cached(&store, &new),
            "nothing to cache for a row that is not there"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
