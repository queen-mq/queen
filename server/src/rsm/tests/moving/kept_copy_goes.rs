//! The copy a move leaves behind goes while the planner reads it: one step of
//! the cleanup marks its partitions, the maintenance pass deletes the marked
//! ones in chunks, and the next step looks at what is left. The apply thread
//! deletes beside those reads, and a read of a table shows what is in it at
//! that moment.

use std::cell::RefCell;

use super::*;
use crate::namespaces::{namespace_key, CATALOG_KV_NS};
use crate::rsm::apply::{Applier, Committed as Applied, NoNotify};
use crate::rsm::dedup::DedupFront;
use crate::rsm::effect::{Effect, GarbageScope, QueueConfig};
use crate::rsm::entry::{Entry, Outcome};
use crate::rsm::moving::{OwnerRow, OwnerState};
use crate::rsm::planner::{Overlay, Plan, PlanConfig, Planner};
use crate::rsm::state::Committed;
use crate::rsm::store::{self, keys, meta, rows};
use crate::rsm::store::{Keyspace, Reads, Store, TypedReads, TypedWrites, Writes};
use crate::rsm::tests::planner_harness as h;

const ORDERS: &str = "billing.orders";
const PARTITIONS: u64 = 3;

/// The store as the planner reads it, with one entry applied between two of
/// its reads: `entry` runs at the first look at a partition's mark, once the
/// partitions were listed.
struct AppliedBetween<'a, R: Reads + ?Sized> {
    r: &'a R,
    entry: RefCell<Option<Box<dyn FnOnce() + 'a>>>,
}

impl<R: Reads + ?Sized> Reads for AppliedBetween<'_, R> {
    fn get_raw(&self, ks: Keyspace, key: &[u8]) -> store::Result<Option<&[u8]>> {
        self.r.get_raw(ks, key)
    }

    fn get_with(&self, ks: Keyspace, key: &[u8], f: &mut dyn FnMut(&[u8])) -> store::Result<bool> {
        if ks == Keyspace::Garbage {
            let entry = self.entry.borrow_mut().take();
            if let Some(apply) = entry {
                apply();
            }
        }
        self.r.get_with(ks, key, f)
    }

    fn max_key_len(&self) -> usize {
        self.r.max_key_len()
    }

    fn scan_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> store::Result<usize> {
        self.r.scan_raw(ks, from, prefix, limit, cb)
    }

    fn scan_rev_raw(
        &self,
        ks: Keyspace,
        from: &[u8],
        prefix: &[u8],
        limit: usize,
        cb: &mut dyn FnMut(&[u8], &[u8]) -> bool,
    ) -> store::Result<usize> {
        self.r.scan_rev_raw(ks, from, prefix, limit, cb)
    }
}

/// Apply `effects` as the next entry, by the real apply code.
fn apply(cell: &h::Cell, effects: Vec<Effect>) {
    let store = cell.node.store();
    let (at, last, pid, kv) = store
        .read(|r| {
            let last = r.last_now_us()?;
            Ok((
                r.applied_index()?,
                last,
                r.next_pid()?,
                r.kv_version_next()?,
            ))
        })
        .expect("read");
    let mut entry = Entry::new(cell.now().max(last), pid, kv);
    entry
        .add_command(h::rid(1_000 + at), Outcome::Empty, effects)
        .expect("a command");
    let config = crate::rsm::tests::apply::cfg();
    let (mut a, _) = Applier::open(store, cell.node.path(), config, Arc::new(NoNotify))
        .expect("open the applier");
    a.apply(&Applied {
        index: at + 1,
        term: 1,
        entry: entry.into(),
    })
    .expect("apply");
    a.durable_point().expect("a durable point");
}

/// The next step of the cleanup, planned over `r`.
fn cleanup<R: Reads + ?Sized>(cell: &h::Cell, r: &R) -> store::Result<Vec<Effect>> {
    let front = DedupFront::disabled();
    let p = Planner::new(
        Committed::new(r),
        cell.now(),
        PlanConfig::default(),
        &front,
        None,
    );
    let mut ov = Overlay::new(r.next_pid()?, r.kv_version_next()?);
    let step = MoveOp::Cleanup {
        spec: MoveSpec {
            tenant: h::TENANT.into(),
            version: 2,
            ..spec("m-kept", "billing", 0, 1)
        },
        limit: 1_000,
    };
    match p.plan_move(&mut ov, h::TENANT, &step) {
        Ok(Plan::Logged { effects, .. }) => Ok(effects),
        other => panic!("a step of the cleanup, not {other:?}"),
    }
}

/// The partitions `effects` mark for the delete in chunks.
fn marked(effects: &[Effect]) -> Vec<u64> {
    effects
        .iter()
        .flat_map(|e| match e {
            Effect::GarbageAdd { pids, .. } => pids.clone(),
            _ => Vec::new(),
        })
        .collect()
}

fn count(cell: &h::Cell, ks: Keyspace) -> usize {
    cell.node
        .store()
        .read(|r| r.scan_raw(ks, &[], &[], usize::MAX, &mut |_, _| true))
        .expect("count")
}

/// Group 0 with the copy of namespace `billing` that a move to group 1 left
/// there: one queue, [`PARTITIONS`] partitions with a message each.
fn left_behind(tag: &str) -> h::Cell {
    let mut cell = h::Cell::new(tag);
    let version = u32::from(crate::rsm::effect::VERSION_10);
    {
        let mut w = cell.node.store().write().expect("write");
        w.set_meta_u32(meta::CLUSTER_VERSION, version)
            .expect("cluster version");
        w.commit().expect("commit");
    }
    let orders = QueueConfig {
        namespace: Some("billing".into()),
        ..h::qcfg()
    };
    for n in 0..PARTITIONS {
        let name = format!("p{n}");
        cell.one(h::push_cfg(n + 1, ORDERS, &name, &["m"], orders.clone()))
            .expect("a push");
    }
    let given_away = OwnerRow {
        state: Some(OwnerState::Moved),
        move_id: Some("m-kept".into()),
        ..OwnerRow::active(1, 2)
    };
    let row = rows::KvRow {
        value: serde_json::to_vec(&given_away.to_json()).expect("json"),
        version: 1,
        expires_at_us: None,
        created_at_us: 1,
        updated_at_us: 1,
    };
    {
        let mut w = cell.node.store().write().expect("write");
        w.put_kv(h::TENANT, CATALOG_KV_NS, &namespace_key("billing"), &row)
            .expect("the owner row");
        w.set_meta_u64(meta::KV_VERSION_NEXT, 2).expect("kv next");
        w.commit().expect("commit");
    }
    cell
}

/// A partition whose delete ends between two reads of one step gets no second
/// mark. Until 2026-12-25 it did. The mark stayed without its partition, up to
/// one pass (5 s): a namespace that came back meanwhile, with the partition
/// ids it left with, lost the partition and its messages to that pass (Jepsen
/// `mv-logtxn-clock-c2`, 9 messages).
#[test]
fn a_partition_that_goes_while_the_copy_is_read_is_not_marked_again() {
    let cell = left_behind("kept-copy-goes");
    let store = cell.node.store();
    let first = store.read(|r| cleanup(&cell, r)).expect("the first step");
    let mut pids = marked(&first);
    pids.sort_unstable();
    assert_eq!(
        pids.len() as u64,
        PARTITIONS,
        "it marks them all: {first:?}"
    );
    apply(&cell, first);
    assert_eq!(count(&cell, Keyspace::Garbage) as u64, PARTITIONS);

    let last_chunk = Effect::DeleteChunk {
        pids: pids.clone(),
        scope: GarbageScope::Queue,
        resume: Vec::new(),
        limit: 1_000,
    };
    let next = store
        .read(|r| {
            // Apply has a thread of its own, as in the broker.
            let delete = || {
                std::thread::scope(|s| {
                    let gone = s.spawn(|| apply(&cell, vec![last_chunk.clone()]));
                    gone.join().expect("applied");
                });
            };
            let between = AppliedBetween {
                r,
                entry: RefCell::new(Some(Box::new(delete))),
            };
            let next = cleanup(&cell, &between)?;
            assert!(
                between.entry.borrow().is_none(),
                "the delete ended while the step was planned"
            );
            Ok(next)
        })
        .expect("the next step");
    assert_eq!(count(&cell, Keyspace::Partitions), 0, "they are gone");
    assert_eq!(marked(&next), Vec::<u64>::new(), "and not marked again");

    apply(&cell, next);
    assert_eq!(
        count(&cell, Keyspace::Garbage),
        0,
        "no mark waits for a partition that comes back"
    );
    let queue = store
        .read(|r| {
            r.get_with(
                Keyspace::Queues,
                &keys::queues(h::TENANT, ORDERS),
                &mut |_| {},
            )
        })
        .expect("read");
    assert!(!queue, "the step took the queue: nothing else was left");
}
