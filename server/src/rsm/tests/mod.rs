//! The tests of `rsm/`. WP-1.1 brings the codec ones; later WPs add their own
//! files here and one line below.
//!
//! - [`samples`] the canonical value of every effect kind and one whole entry.
//!   Everything else is measured against these, so there is one place to look
//!   when a shape changes.
//! - [`roundtrip`] encode → decode → equal, and the layout rules of §5.1.
//! - [`golden`] the fixture bytes under `golden/`: a test that fails on any
//!   byte change (a change there is a FORMAT change and needs a kind version
//!   bump, §5.3).
//! - [`fuzz`] random and mutated bytes into the decoders: they must error,
//!   never panic and never allocate on a length prefix they have not checked.
//! - [`gates`] what the bytes MEAN: the catalogue-version gate over effects
//!   and outcomes alike (I16, D20), the checksum boundary that decides whether
//!   a failure is a torn tail or a committed entry this node cannot apply
//!   (I11), the counters of I18, the distinct request ids of §5.4, and the
//!   values the encoder refuses to write.
//! - [`store`] the store against a real LMDB environment (WP-1.2): CRUD and
//!   range scans per keyspace, read isolation, the four pins of D9, the dedup
//!   index of D10 and the derived indexes of §6.3.
//! - [`apply`] the apply thread against a real store (WP-1.4): the gates on an
//!   entry (I16, I18, I5, the log's own order), the message path, the counters
//!   of §6.4 recomputed from the rows, I2's determinism property, the
//!   idempotence §11.5's repair rests on, and the durable point that did not
//!   happen.
//! - [`apply_crash`] `kill -9` of a child process mid-apply, then re-apply
//!   from the durable index and compare the digest with an uninterrupted run:
//!   the crash half of the idempotence above.
//! - [`apply_shards`] sharded apply (`QUEEN_RAFT_APPLY_SHARDS`) against the
//!   one-thread path: the same entries at several shard counts leave the same
//!   rows, notifications, counts and refusal reports.
//! - [`qlog_read`] what a queue log gives back is what the entries carried.
//! - [`qlog_wal`] the queue logs as the write-ahead log: what a store commit
//!   records about them, and what a boot makes of it.
//! - [`store_crash`] `kill -9` of a child process while it commits, and inside
//!   an uncommitted transaction, then a reopen: the check G0 made WP-1.2 owe
//!   for D9 — minus its durability leg, which only dropped unflushed writes on
//!   the VM can decide (the file says so at its head).
//! - [`store_sigbus`] a store file cut short, opened in a child process: one
//!   FATAL line naming the file and exit 1, not a bare bus error.
//! - [`store_scrub`] the scheduled scrub: it finds a damaged row under a
//!   running store, completes passes over a healthy one, and ends with it.
//! - [`cluster_version`] the cluster version (§12.8, D20) on running clusters:
//!   it rises by itself to what every member reads, and never falls.
//! - [`leader_lease`] a leader cut off from its quorum stops leading (what the
//!   Kafka facade answers as the leader) once openraft's leader lease runs
//!   out, while openraft still calls it leader, and a node leads again with a
//!   quorum.
//! - [`txn_reserved`] a transaction whose cursor another transaction or a
//!   checkpoint holds waits on the leader until its deadline, and commits
//!   once the hold ends; held to the deadline, it is refused `reserved`
//!   with nothing written; sent to a follower, it waits the same way.
//! - [`effect_kinds`] a change type added later is met everywhere: every size
//!   counts what it holds, and a `match` that tells types apart names them all.
//! - [`traces`] traces on disk (`PLAN_TRACES_ON_DISK.md`): apply into the
//!   trace environment, exactly once across a crash replay, bounded trims,
//!   the tenant purge, two nodes to one digest, a snapshot's catch-up, the
//!   legacy RAM rows beside them, every read route through the facade, and
//!   the catalogue-version gate in a mixed cluster.
//! - [`link`] the cluster link (`rsm/link`): a standby proposed the source's
//!   entries through the mirror holds the source's state.
//! - [`read_own_writes`] a read finds what its node has already answered,
//!   applied there or not.
//! - [`incomplete`] a list made of every sub-cluster's part says what it lacks,
//!   and ends in time.
//! - [`parts`] a sub-cluster that answers as a test says.
//! - [`ports`] the ports of the tests' nodes: none that the system or another
//!   test takes before the node binds it.
//! - [`retry`] a call to a cluster, sent again while the cluster cannot take
//!   it.

pub(crate) mod apply;
mod apply_crash;
mod apply_held;
mod apply_shards;
mod batcher;
#[cfg(feature = "kafka")]
mod body_router;
mod cluster_version;
mod connector_status;
mod cross_sim;
mod dedup_txns;
mod delete_facade;
mod delete_race;
mod dlq_caps;
mod edge;
mod effect_kinds;
mod facade;
mod facade_kv;
mod facade_locks;
mod feed;
mod fetch_offsets;
mod fuzz;
mod gates;
mod golden;
mod health_score;
mod home_sim;
mod incomplete;
mod kafka_groups;
mod keep_overlay;
mod kv;
mod kv_crash;
mod leader_lease;
mod link;
mod link_cluster;
mod moves_sim;
mod moving;
mod multipush;
mod namespaces;
mod namespaces_nodes;
mod owner;
mod partitions_changed;
pub(crate) mod parts;
mod pin_cache_races;
pub(super) mod planner_harness;
mod planner_indexes;
mod planner_overlay;
mod planner_push;
mod planner_txn;
pub(crate) mod ports;
mod positions;
mod push_runs;
mod qlog_read;
mod qlog_wal;
mod raft;
mod raft_apply_ahead;
mod raft_cluster;
mod read_own_writes;
mod replicator;
mod replicator_crash;
mod retention_due;
mod retention_per_file;
mod retention_scan;
mod retry;
mod roundtrip;
mod routing;
mod rowless;
pub(super) mod samples;
#[cfg(feature = "server")]
mod scope;
mod segment_retention;
mod stale_leader;
pub(super) mod store;
mod store_crash;
mod store_integrity;
mod store_scrub;
mod store_sigbus;
mod streams_json;
mod sub_clusters;
mod timers;
mod timers_crash;
mod traces;
mod txn_reads;
mod txn_reserved;
mod txns_refill;
mod warm_followers;
mod write_gate;
