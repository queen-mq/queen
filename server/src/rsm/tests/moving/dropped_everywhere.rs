//! What a called-off move leaves of its copy goes on every node of the group,
//! not only on the leader that plans the drop.

use super::super::apply::{
    cfg as apply_cfg, choices_of_commits, group_meta, node_after, Node, Tells,
};
use super::super::planner_harness as h;
use super::*;
use crate::namespaces::GroupPlace;
use crate::rsm::apply::{Applier, Committed};
use crate::rsm::batcher::{plan_cycle_blocking, Command, KeepCfg, PlannerState};
use crate::rsm::consume::Engine;
use crate::rsm::dedup::DedupFront;
use crate::rsm::effect::{Effect, QueueConfig, VERSION_10};
use crate::rsm::maintenance;
use crate::rsm::moving::{ImportAppend, OwnerRow, OwnerState, WireRow};
use crate::rsm::planner::catalog::{CatalogCommand, CatalogOp};
use crate::rsm::planner::PlanConfig;
use crate::rsm::store::keys::Counter;
use crate::rsm::store::{keys, meta, rows, Keyspace, Store, TypedReads, TypedWrites, Writes};

const NS: &str = "jns2";
const QUEUE: &str = "jepsen-1";

fn owner_key() -> String {
    crate::namespaces::namespace_key(NS)
}

/// Group 0 is the tenant's default group, and the namespace lives in group 1.
fn seed(node: &Node) {
    let mut w = node.store().write().expect("write");
    w.set_meta_u32(meta::CLUSTER_VERSION, u32::from(VERSION_10))
        .expect("version");
    let row = rows::KvRow {
        value: serde_json::to_vec(&OwnerRow::active(1, 2).to_json()).expect("json"),
        version: 1,
        expires_at_us: None,
        created_at_us: 1,
        updated_at_us: 1,
    };
    w.put_kv(TENANT, crate::namespaces::CATALOG_KV_NS, &owner_key(), &row)
        .expect("the namespace's row");
    w.set_meta_u64(meta::KV_VERSION_NEXT, 2).expect("kv next");
    w.commit().expect("commit");
}

/// The rows of the namespace that `node` holds.
fn held(node: &Node) -> Vec<Keyspace> {
    let read = node.store().read(|r| {
        let mut held = Vec::new();
        for_each_row(r, &NsKey::new(TENANT, NS), &[], &mut |ks, _k, _v| {
            held.push(ks);
            true
        })?;
        Ok(held)
    });
    read.expect("read")
}

/// The leader: it plans over what it has committed, and commits each entry.
struct Leader {
    /// It shares the node's store, which the node closes: it goes first.
    engine: Arc<Engine>,
    node: Node,
    state: PlannerState,
    entries: Vec<Committed>,
}

impl Leader {
    /// One cycle: `op`, and the deletes in chunks of `chunk` rows that a
    /// leader goes on with beside. Whether it logged anything.
    fn cycle(&mut self, op: MoveOp, chunk: usize) -> bool {
        let index = self.entries.len() as u64 + 1;
        let out = plan_cycle_blocking(
            self.node.store_arc(),
            &Arc::new(DedupFront::disabled()),
            &mut self.state,
            KeepCfg {
                epoch: 1,
                verify: true,
                reset_every: 0,
            },
            1,
            None,
            Vec::new(),
            vec![Command::Catalog(CatalogCommand {
                request_id: h::rid(index),
                tenant: TENANT.into(),
                op: CatalogOp::Move(op),
            })],
            PlanConfig {
                place: GroupPlace {
                    group: 0,
                    tenant_groups: 1,
                    pins: Arc::new(HashMap::new()),
                },
                owners: self.engine.owners().clone(),
                cycle_cluster_version: Some(u32::from(VERSION_10)),
                ..PlanConfig::default()
            },
            1_000_000 + index as i64,
            None,
            None,
            None,
            Some(maintenance::Config {
                row_limit: chunk,
                partition_walk: false,
                ..maintenance::Config::default()
            }),
            None,
        )
        .expect("cycle");
        let Some(entry) = out.entry else { return false };
        let entry = Committed {
            index,
            term: 1,
            entry,
        };
        let (mut a, _) = Applier::open(
            self.node.store(),
            self.node.path(),
            apply_cfg(),
            Arc::new(Tells(self.engine.clone())),
        )
        .expect("open applier");
        a.apply(&entry).expect("it applies");
        a.durable_point().expect("durable point");
        self.entries.push(entry);
        true
    }

    fn owner(&self) -> OwnerRow {
        let row = self
            .node
            .store()
            .read(|r| r.kv(TENANT, crate::namespaces::CATALOG_KV_NS, &owner_key()))
            .expect("read")
            .expect("a row");
        OwnerRow::from_json(&serde_json::from_slice(&row.value).expect("json")).expect("an owner")
    }
}

/// A push of two messages, as the source holds it.
fn pushed() -> ImportAppend {
    let src = h::Cell::new("dropped-src");
    let entry = src
        .plan_entry(&[h::push(1, QUEUE, "o0", &["m1", "m2"])], None)
        .expect("a push");
    let append = entry.effects.into_iter().find_map(|e| match e {
        Effect::Append {
            count,
            created_at_us,
            hashes,
            blob,
            ..
        } => Some(ImportAppend {
            pid: (1u64 << 40) | 7,
            bucket: crate::rsm::planner::bucket_of(TENANT, QUEUE, "o0"),
            base_offset: 0,
            count,
            created_at_us,
            hashes,
            blob,
        }),
        _ => None,
    });
    append.expect("an append")
}

/// A move copied a queue with a group and two messages, `counted` with the
/// group's counter, and was called off. The entries of the leader that drops
/// the copy in steps of `limit` rows.
fn called_off(limit: u32, counted: bool) -> Leader {
    let spec = MoveSpec {
        version: 3,
        ..spec("m-off", NS, 1, 0)
    };
    let append = pushed();
    let row = |ks: Keyspace, key: Vec<u8>, value: Vec<u8>| WireRow {
        ks: ks.slot() as u8,
        key,
        value: Some(serde_bytes::ByteBuf::from(value)),
    };
    let queue = QueueConfig {
        namespace: Some(NS.into()),
        ..h::qcfg()
    };
    let group = rows::GroupRow {
        meta: group_meta(1, 100),
        reg_index: 1,
        reg_effect: 0,
    };
    let part = rows::PartitionRow {
        tenant: TENANT.into(),
        queue: QUEUE.into(),
        partition: "o0".into(),
        last_offset: -1,
        log_start: 0,
        txns_start: 0,
        rows_start: 0,
        unrowed_bytes: 0,
        uuid: [3; 16],
        created_at_us: 100,
        last_created_at_us: 99,
        last_write_at_us: 100,
        oldest_live_at_us: None,
    };
    let mut copied = vec![
        row(
            Keyspace::Queues,
            keys::queues(TENANT, QUEUE),
            rows::queue_encode(&queue),
        ),
        row(
            Keyspace::Groups,
            keys::groups(TENANT, QUEUE, "g"),
            rows::group_encode(&group),
        ),
        row(
            Keyspace::Partitions,
            keys::pid_key(append.pid).to_vec(),
            rows::partition_encode(&part),
        ),
    ];
    if counted {
        copied.push(row(
            Keyspace::Counters,
            keys::counter_group(TENANT, QUEUE, "g", Counter::Pending),
            rows::i64_encode(2).to_vec(),
        ));
    }
    let node = Node::new("drop-leader");
    seed(&node);
    let mut l = Leader {
        engine: Engine::new(node.store_arc().clone()),
        node,
        state: PlannerState::default(),
        entries: Vec::new(),
    };
    assert!(l.cycle(
        MoveOp::Arrive {
            spec: spec.clone(),
            aliases: Vec::new(),
        },
        1_000,
    ));
    assert!(l.cycle(
        MoveOp::Import {
            spec: spec.clone(),
            rows: copied,
            appends: vec![append],
        },
        1_000,
    ));
    assert_eq!(l.owner().state, Some(OwnerState::Arriving));
    assert!(held(&l.node).contains(&Keyspace::Partitions));
    for _ in 0..30 {
        let drop = MoveOp::DropArrived {
            spec: spec.clone(),
            limit,
        };
        l.cycle(drop, limit as usize);
        if l.owner() == OwnerRow::active(1, 2) {
            return l;
        }
    }
    panic!("the drop ends: {:?}", l.owner());
}

/// The first step of a drop takes what a group had to read off the group's
/// counter. That waits in RAM until the node commits, and each node commits
/// when it likes. A node that did so right before the last step, the one that
/// takes the queue's row, met the counter's row then and kept the queue. The
/// leader had met it a step before, and was done: until 2026-12-25 nothing
/// deleted those rows any more. Once that node led, the namespace could never
/// come to the group again (`namespace_has_data`, Jepsen 2026-12-24: four
/// moves refused, all by the one node that had come back from a power cut and
/// was applying what it had missed).
#[test]
fn a_called_off_copy_goes_from_every_node_whenever_it_commits() {
    for limit in [1, 3, 1_000] {
        for counted in [false, true] {
            let leader = called_off(limit, counted);
            assert_eq!(held(&leader.node), Vec::new());
            let want = leader.node.digest();
            for commits in choices_of_commits(leader.entries.len()) {
                let node = node_after(&seed, &leader.entries, commits);
                let of = format!("steps of {limit}, counted {counted}, commits {commits:b}");
                assert_eq!(held(&node), Vec::new(), "{of}");
                assert_eq!(node.digest(), want, "{of}");
            }
        }
    }
}
