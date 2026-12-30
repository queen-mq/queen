//! The engine against a real store: a tiny harness that writes what apply
//! would (queues, partitions, `txns` rows, the tails) and applies the engine's
//! checkpoints back to the store, so a second engine over the same store is
//! a new leader loading committed state. The parity cases of the planner's
//! pop/ack/positions tests live in `tests_pop.rs` and `tests_ack.rs`; this
//! file holds the harness and the engine's own properties (checkpoints,
//! durability of answers, loading, leadership, transactions, long polls).

#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::rsm::batcher::{Command, Reply};
use crate::rsm::dedup::IndexMode;
use crate::rsm::effect::{CursorRow, Effect, Pid, QueueConfig};
use crate::rsm::entry::{AckOutcome, AckResult, Outcome, PopClaim, PopOutcome, RenewOutcome};
use crate::rsm::planner::keycheck::planned_bytes;
use crate::rsm::planner::txn::TxnCommand;
use crate::rsm::planner::{
    AckCommand, AckItem, AckPositionalCommand, AckStatus, AckTarget, DlqSnapshot, NackCommand,
    PopCommand, RenewCommand, SubIntent,
};
use crate::rsm::store::rows::{DlqRow, GroupRow, PartitionRow};
use crate::rsm::store::{HeedStore, Store, StoreOpts, TypedReads, TypedWrites, Writes};

use super::{wall_us, Engine, Knobs, Served};

pub(super) const T: &str = "t1";

static SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) fn knobs() -> Knobs {
    Knobs {
        lanes: 4,
        ckpt_ms: 5,
        fast: false,
        eager: true,
        lease_ms: 400,
        skew_us: 500_000,
        margin_us: 50_000,
        rows_per_cmd: 2,
        bytes_per_cmd: 48 << 20,
        txn_ttl_us: 30_000_000,
        // Off unless a run asks for it: `QUEEN_TEST_IDLE_UNLOAD_US=1` runs the
        // whole engine suite with every idle part dropped at once, which must
        // change no answer ([`super::unload`]).
        idle_unload_us: std::env::var("QUEEN_TEST_IDLE_UNLOAD_US")
            .ok()
            .and_then(|v| v.trim().parse::<i64>().ok())
            .unwrap_or(0),
        // The production default ([`super::dlq_budget`]).
        dlq_max_bytes: 512 << 20,
        dlq_max_rows_per_queue: 100_000,
        loads_max: 2,
        load_reserve_bytes: 64 << 20,
    }
}

/// `QUEEN_TEST_IDLE_UNLOAD_US` set: the suite runs with every part that
/// could go dropped before each command ([`H::serve`]).
pub(super) fn aggressive_unload() -> bool {
    std::env::var("QUEEN_TEST_IDLE_UNLOAD_US").is_ok()
}

pub(super) fn qcfg() -> QueueConfig {
    QueueConfig {
        id: {
            let mut u = [0u8; 16];
            u[0] = 0xC0;
            u
        },
        namespace: None,
        task: None,
        priority: 0,
        lease_time: 30,
        retry_limit: 3,
        retry_delay: 0,
        ttl: 0,
        dead_letter_queue: true,
        dlq_after_max_retries: true,
        delayed_processing: 0,
        window_buffer: 0,
        retention_seconds: 0,
        completed_retention_seconds: 0,
        retention_enabled: false,
        encryption_enabled: false,
        max_wait_time_seconds: 0,
        max_queue_size: 0,
        min_pop_wait_time: 0,
        dedup_window_seconds: 0,
        retention_sink_hold: String::new(),
        retention_sink_hold_max_seconds: 0,
        created_at_us: 0,
        route: None,
    }
}

pub(super) fn mode(m: &str) -> SubIntent {
    SubIntent {
        mode: m.to_string(),
        from_us: None,
        now: false,
    }
}

pub(super) fn hash(txn: &str) -> [u8; 16] {
    crate::util::txn_hash128(txn)
}

/// One node's store and engine, plus a clock the commands are stamped with.
pub(super) struct H {
    pub dir: PathBuf,
    pub store: Arc<HeedStore>,
    pub e: Arc<Engine>,
    pub now: i64,
    next_pid: u64,
    rid: u64,
    /// Every effect a checkpoint or a transaction logged, in apply order.
    pub logged: Vec<Effect>,
}

impl Drop for H {
    fn drop(&mut self) {
        self.e.on_step_down();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl H {
    pub fn new(tag: &str) -> H {
        H::with(tag, knobs())
    }

    pub fn with(tag: &str, k: Knobs) -> H {
        let dir = std::env::temp_dir().join(format!(
            "queen-consume-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(
            HeedStore::open(
                &dir.join("store"),
                &StoreOpts {
                    map_bytes: Some(64 << 20),
                    ..Default::default()
                },
            )
            .expect("open store"),
        );
        // Idle parts go by their own timers at the commands' clock (every
        // command ticks it, [`H::serve`]) when the knobs give a window;
        // `knobs()` gives none ([`super::unload`]).
        let e = Engine::with_knobs(store.clone(), k);
        e.set_mode(IndexMode::Txns);
        e.on_leader(1, u64::MAX);
        e.serve_after_us.store(0, Ordering::Release);
        H {
            dir,
            store,
            e,
            now: wall_us(),
            next_pid: 1,
            rid: 0,
            logged: Vec::new(),
        }
    }

    /// A new leader over the same committed state (the old one steps down).
    pub fn failover(&mut self) {
        self.failover_with(knobs());
    }

    pub fn failover_with(&mut self, k: Knobs) {
        self.failover_at(k, u64::MAX);
    }

    /// A new leader that begins at log index `last_index`: an entry applied
    /// past it is this term's ([`H::apply_at`]).
    pub fn failover_at(&mut self, k: Knobs, last_index: u64) {
        self.e.on_step_down();
        let e = Engine::with_knobs(self.store.clone(), k);
        e.set_mode(IndexMode::Txns);
        e.on_leader(2, last_index);
        e.serve_after_us.store(0, Ordering::Release);
        self.e = e;
    }

    pub fn advance(&mut self, us: i64) {
        self.now += us;
    }

    /// A row of the tenant's catalog places namespace `ns` in this group.
    pub fn place(&mut self, ns: &str) {
        let row = crate::rsm::store::rows::KvRow {
            value: br#"{"group":0,"version":1}"#.to_vec(),
            version: 1,
            expires_at_us: None,
            created_at_us: self.now,
            updated_at_us: self.now,
        };
        let key = crate::namespaces::namespace_key(ns);
        let mut w = self.store.write().expect("write");
        w.put_kv(T, crate::namespaces::CATALOG_KV_NS, &key, &row)
            .expect("placement");
        w.commit().expect("commit");
    }

    /// Namespace `ns` is not active here any more (apply, at its flag): how
    /// many groups the engine forgot.
    pub fn forget(&self, ns: &str) -> usize {
        let k = crate::rsm::owner::NsKey::new(T, ns);
        let gone = self.store.read(|r| self.e.forget_namespace(r, &k));
        gone.expect("read")
    }

    /// Hand the next partition ids out `n` later: the ids of the partitions a
    /// busy queue created and deleted meanwhile (ids are never reused).
    pub fn skip_pids(&mut self, n: u64) {
        self.next_pid += n;
    }

    pub fn rid(&mut self) -> [u8; 16] {
        self.rid += 1;
        let mut id = [0u8; 16];
        id[0..8].copy_from_slice(&self.rid.to_be_bytes());
        id[8] = 0xE7;
        id
    }

    pub fn queue(&mut self, q: &str, cfg: QueueConfig) {
        let mut w = self.store.write().expect("write");
        w.put_queue(T, q, &cfg).expect("queue");
        w.commit().expect("commit");
        drop(w);
        self.e.on_effect(
            &Effect::QueueUpsert {
                tenant: T.to_string(),
                queue: q.to_string(),
                cfg,
            },
            0,
        );
    }

    /// Append `txns` to `(q, part)` stamped `created`: what apply writes for
    /// an `Append` (the queue and the partition created on first use), then
    /// the hook apply calls.
    pub fn push_at(&mut self, q: &str, part: &str, txns: &[&str], created: i64) -> Pid {
        let (pid, new, end) = self.write_append(q, part, txns, created);
        if new {
            self.e.on_effect(
                &Effect::PartitionCreate {
                    pid,
                    uuid: [pid as u8; 16],
                    tenant: T.to_string(),
                    queue: q.to_string(),
                    partition: part.to_string(),
                    created_at_us: created,
                },
                0,
            );
        }
        self.e.on_append(pid, end);
        pid
    }

    /// What [`H::push_at`] writes, without the hooks apply calls after it:
    /// `(pid, whether the partition is new, its last offset)`. A test runs
    /// the hooks itself, to put something between the write and them.
    pub fn write_append(
        &mut self,
        q: &str,
        part: &str,
        txns: &[&str],
        created: i64,
    ) -> (Pid, bool, i64) {
        let mut w = self.store.write().expect("write");
        if w.queue(T, q).expect("read").is_none() {
            w.put_queue(T, q, &qcfg()).expect("queue");
        }
        let (pid, new) = match w.pid_of(T, q, part).expect("read") {
            Some(p) => (p, false),
            None => {
                let pid = self.next_pid;
                self.next_pid += 1;
                let row = PartitionRow::new([pid as u8; 16], T, q, part, created);
                w.create_partition(pid, &row).expect("create");
                (pid, true)
            }
        };
        let mut row = w.partition(pid).expect("read").expect("row");
        let base = (row.last_offset + 1) as u64;
        let end = base + txns.len() as u64 - 1;
        let accepted: Vec<([u8; 16], u64)> = txns
            .iter()
            .enumerate()
            .map(|(i, t)| (hash(t), base + i as u64))
            .collect();
        crate::rsm::dedup::record_txns(&mut w, pid, base, end, &accepted, created).expect("txns");
        row.last_offset = end as i64;
        row.last_created_at_us = created;
        row.last_write_at_us = created;
        w.put_partition(pid, &row).expect("tail");
        w.commit().expect("commit");
        (pid, new, end as i64)
    }

    /// An empty partition: what apply writes for its `PartitionCreate`, then
    /// the hook.
    pub fn create_partition(&mut self, q: &str, part: &str) -> Pid {
        let created = self.now;
        let mut w = self.store.write().expect("write");
        if w.queue(T, q).expect("read").is_none() {
            w.put_queue(T, q, &qcfg()).expect("queue");
        }
        assert!(
            w.pid_of(T, q, part).expect("read").is_none(),
            "{part} exists"
        );
        let pid = self.next_pid;
        self.next_pid += 1;
        let row = PartitionRow::new([pid as u8; 16], T, q, part, created);
        w.create_partition(pid, &row).expect("create");
        w.commit().expect("commit");
        drop(w);
        self.e.on_effect(
            &Effect::PartitionCreate {
                pid,
                uuid: [pid as u8; 16],
                tenant: T.to_string(),
                queue: q.to_string(),
                partition: part.to_string(),
                created_at_us: created,
            },
            0,
        );
        pid
    }

    pub fn push(&mut self, q: &str, part: &str, txns: &[&str]) -> Pid {
        let at = self.now;
        self.now += 1;
        self.push_at(q, part, txns, at)
    }

    /// Move a partition's log start (retention).
    pub fn watermark(&mut self, pid: Pid, log_start: u64) {
        let mut w = self.store.write().expect("write");
        let mut row = w.partition(pid).expect("read").expect("row");
        row.log_start = log_start;
        w.put_partition(pid, &row).expect("put");
        w.commit().expect("commit");
        drop(w);
        self.e.on_effect(
            &Effect::Watermark {
                pid,
                log_start,
                txns_start: 0,
                rows: None,
            },
            0,
        );
    }

    /// Retention took the messages below `to`, and their ids are forgotten.
    pub fn forget_ids(&mut self, pid: Pid, to: u64) {
        let mut w = self.store.write().expect("write");
        let mut row = w.partition(pid).expect("read").expect("row");
        (row.log_start, row.txns_start) = (to, to);
        w.put_partition(pid, &row).expect("put");
        w.commit().expect("commit");
        drop(w);
        self.e.on_effect(
            &Effect::Watermark {
                pid,
                log_start: to,
                txns_start: to,
                rows: None,
            },
            0,
        );
    }

    /// Apply one effect to the store as apply would (the rows the tests read).
    fn apply_effect(w: &mut <HeedStore as Store>::Write<'_>, e: &Effect) {
        match e {
            Effect::CursorSet { pid, group, row } => {
                w.put_cursor(*pid, group, row).expect("cursor")
            }
            Effect::CursorDelete { pid, group } => {
                w.del_cursor(*pid, group).expect("del cursor");
            }
            Effect::DlqInsert {
                dlq_id,
                tenant,
                queue,
                pid,
                group,
                offset,
                message_id,
                txn,
                payload,
                error,
                retry_count,
                failed_at_us,
                headers,
            } => {
                w.put_dlq(
                    tenant,
                    queue,
                    dlq_id,
                    &DlqRow {
                        pid: *pid,
                        group: group.clone(),
                        offset: *offset,
                        message_id: *message_id,
                        txn: txn.clone(),
                        payload: payload.clone(),
                        error: error.clone(),
                        retry_count: *retry_count,
                        failed_at_us: *failed_at_us,
                        headers: headers.clone(),
                    },
                )
                .expect("dlq");
                // The queue's `DlqCount`, as apply keeps it: the dead-letter
                // ceiling reads it (`dlq_budget`).
                w.add_counter(
                    &crate::rsm::store::keys::counter_queue(
                        tenant,
                        queue,
                        crate::rsm::store::keys::Counter::DlqCount,
                    ),
                    1,
                )
                .expect("dlq count");
            }
            Effect::GroupUpsert {
                tenant,
                queue,
                group,
                meta,
            } => w
                .put_group(
                    tenant,
                    queue,
                    group,
                    &GroupRow {
                        meta: meta.clone(),
                        reg_index: 0,
                        reg_effect: 0,
                    },
                )
                .expect("group"),
            Effect::QueueUpsert { tenant, queue, cfg } => {
                w.put_queue(tenant, queue, cfg).expect("queue")
            }
            // A step's rows (`tests_steps`): its pins, its finished mark.
            Effect::KvPut {
                tenant,
                ns,
                key,
                value,
                version,
                expires_at_us,
                created_at_us,
                updated_at_us,
            } => w
                .put_kv(
                    tenant,
                    ns,
                    key,
                    &crate::rsm::store::rows::KvRow {
                        value: value.clone(),
                        version: *version,
                        expires_at_us: *expires_at_us,
                        created_at_us: *created_at_us,
                        updated_at_us: *updated_at_us,
                    },
                )
                .expect("kv"),
            Effect::KvDelete { tenant, ns, key } => {
                w.del_kv(tenant, ns, key).expect("kv delete");
            }
            other => panic!("the engine logged an unexpected effect: {other:?}"),
        }
    }

    /// Apply a list of effects (a checkpoint's, a transaction's) and report
    /// them to the engine as apply does.
    pub fn apply(&mut self, effects: &[Effect]) {
        self.apply_at(effects, 0);
    }

    /// [`H::apply`] of an entry at log index `index`: past the index a leader
    /// began at, its cursor rows are that leader's own term's.
    pub fn apply_at(&mut self, effects: &[Effect], index: u64) {
        let mut w = self.store.write().expect("write");
        for e in effects {
            H::apply_effect(&mut w, e);
        }
        w.commit().expect("commit");
        drop(w);
        for e in effects {
            self.e.on_effect(e, index);
        }
        self.logged.extend_from_slice(effects);
    }

    /// The cluster version moves to `v` (D20): what apply writes for a
    /// `ClusterVersionSet`, then what the batcher tells the engine once its
    /// planning reads it — or, when the version goes DOWN (a test's forced
    /// one, never a cluster's), a new leader reading it.
    pub fn set_cluster_version(&mut self, v: u32) {
        let mut w = self.store.write().expect("write");
        w.set_meta_u32(crate::rsm::store::meta::CLUSTER_VERSION, v)
            .expect("meta");
        w.commit().expect("commit");
        drop(w);
        self.e.note_cluster_version(v);
        if self.e.cluster.load(Ordering::Acquire) != v {
            self.failover();
        }
    }

    /// Take a checkpoint and commit it: the number of effects it carried.
    pub fn checkpoint(&mut self) -> usize {
        let Some(c) = self.e.take_checkpoint(self.now) else {
            return 0;
        };
        let effects: Vec<Effect> = c.commands.iter().flat_map(|c| c.effects.clone()).collect();
        self.apply(&effects);
        self.e.checkpoint_resolved(c.ticket, true);
        effects.len()
    }

    /// Take a checkpoint and REFUSE it (nothing applied).
    pub fn checkpoint_refused(&mut self) -> usize {
        let Some(c) = self.e.take_checkpoint(self.now) else {
            return 0;
        };
        let n = c.commands.iter().map(|c| c.effects.len()).sum();
        self.e.checkpoint_resolved(c.ticket, false);
        n
    }

    /// Serve a command to its answer, committing checkpoints as they come.
    pub fn serve(&mut self, cmd: Command) -> Reply {
        // Every group's whole-queue flag says what its state says.
        self.e.assert_whole_flags();
        // The clock work at the commands' clock (lease expiries, holds).
        self.e.tick(self.now);
        // `QUEEN_TEST_IDLE_UNLOAD_US`: every part that could go goes first,
        // so the command finds it gone ([`super::unload`]).
        if aggressive_unload() {
            self.e.unload_now(self.now);
        }
        match self.e.serve(&cmd, self.now) {
            Served::Now(r) => r,
            Served::NotMine => panic!("not the engine's: {cmd:?}"),
            Served::Later(mut rx) => {
                self.e.wait_loads();
                for _ in 0..2000 {
                    self.checkpoint();
                    match rx.try_recv() {
                        Ok(r) => return r,
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                            std::thread::sleep(std::time::Duration::from_millis(1))
                        }
                        Err(e) => panic!("the answer was dropped: {e}"),
                    }
                }
                panic!("no answer for {cmd:?}")
            }
        }
    }

    /// Serve expecting a held answer (the group loaded first if it had to).
    pub fn later(&mut self, cmd: Command) -> tokio::sync::oneshot::Receiver<Reply> {
        self.e.assert_whole_flags();
        self.e.tick(self.now);
        if aggressive_unload() {
            self.e.unload_now(self.now);
        }
        match self.e.serve(&cmd, self.now) {
            Served::Later(rx) => {
                self.e.wait_loads();
                rx
            }
            Served::Now(r) => panic!("answered at once: {r:?}"),
            Served::NotMine => panic!("not mine"),
        }
    }

    /// Serve and expect an outcome.
    pub fn outcome(&mut self, cmd: Command) -> Outcome {
        match self.serve(cmd) {
            Reply::Done { outcome, .. } => outcome,
            other => panic!("expected an outcome, got {other:?}"),
        }
    }

    pub fn pop_cmd(&mut self, queue: &str, group: &str, worker: &str) -> PopCommand {
        PopCommand {
            wait: false,
            request_id: self.rid(),
            tenant: T.to_string(),
            queue: queue.to_string(),
            partition: None,
            group: group.to_string(),
            worker: worker.to_string(),
            budget: 100,
            max_parts: 10,
            lease_seconds: 60,
            auto_ack: false,
            conflate: false,
            sub: mode("all"),
            skip_window_debounce: false,
            namespace: String::new(),
            task: String::new(),
            create_cfg: Some(qcfg()),
            deadline_us: 0,
            wait_us: None,
            wait_until_us: None,
        }
    }

    pub fn wildcard(&mut self, q: &str, g: &str, w: &str) -> Vec<PopClaim> {
        self.wildcard_with(q, g, w, |_| {})
    }

    pub fn wildcard_with(
        &mut self,
        q: &str,
        g: &str,
        w: &str,
        f: impl FnOnce(&mut PopCommand),
    ) -> Vec<PopClaim> {
        let mut c = self.pop_cmd(q, g, w);
        f(&mut c);
        claims(&self.outcome(Command::PopWildcard(c)))
    }

    pub fn pinned(&mut self, q: &str, part: &str, g: &str, w: &str) -> Vec<PopClaim> {
        self.pinned_with(q, part, g, w, |_| {})
    }

    pub fn pinned_with(
        &mut self,
        q: &str,
        part: &str,
        g: &str,
        w: &str,
        f: impl FnOnce(&mut PopCommand),
    ) -> Vec<PopClaim> {
        let mut c = self.pop_cmd(q, g, w);
        c.partition = Some(part.to_string());
        f(&mut c);
        claims(&self.outcome(Command::PopPinned(c)))
    }

    pub fn ack_target(
        &self,
        pid: Pid,
        q: &str,
        g: &str,
        w: &str,
        items: &[(&str, AckStatus)],
    ) -> AckTarget {
        AckTarget {
            pid,
            tenant: T.to_string(),
            queue: q.to_string(),
            group: g.to_string(),
            worker: w.to_string(),
            items: items
                .iter()
                .map(|(t, s)| AckItem {
                    hash: hash(t),
                    status: *s,
                    error: None,
                    snapshot: matches!(s, AckStatus::Failed | AckStatus::Dlq).then(|| {
                        DlqSnapshot {
                            message_id: None,
                            txn: t.to_string(),
                            payload: format!("{{\"t\":\"{t}\"}}").into_bytes(),
                            headers: Vec::new(),
                        }
                    }),
                })
                .collect(),
        }
    }

    pub fn ack(
        &mut self,
        pid: Pid,
        q: &str,
        g: &str,
        w: &str,
        items: &[(&str, AckStatus)],
    ) -> AckResult {
        let t = self.ack_target(pid, q, g, w, items);
        let c = AckCommand {
            request_id: self.rid(),
            targets: vec![t],
        };
        one_ack(&self.outcome(Command::Ack(c)))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn ack_pos(
        &mut self,
        pid: Pid,
        q: &str,
        g: &str,
        w: &str,
        upto: Option<i64>,
        ok: bool,
        release: bool,
        acked_count: i32,
    ) -> Reply {
        let c = AckPositionalCommand {
            request_id: self.rid(),
            pid,
            tenant: T.to_string(),
            queue: q.to_string(),
            group: g.to_string(),
            worker: w.to_string(),
            upto,
            ok,
            release_lease: release,
            acked_count,
        };
        self.serve(Command::AckPositional(c))
    }

    pub fn nack(&mut self, pid: Pid, q: &str, g: &str, w: &str) -> Reply {
        let c = NackCommand {
            request_id: self.rid(),
            pid,
            tenant: T.to_string(),
            queue: q.to_string(),
            group: g.to_string(),
            worker: w.to_string(),
        };
        self.serve(Command::Nack(c))
    }

    pub fn renew(&mut self, w: &str, seconds: i32) -> RenewOutcome {
        let c = RenewCommand {
            request_id: self.rid(),
            tenant: None,
            worker: w.to_string(),
            seconds,
        };
        match self.outcome(Command::Renew(c)) {
            Outcome::Renew(r) => r,
            o => panic!("not a renew: {o:?}"),
        }
    }

    pub fn pid_of(&self, q: &str, part: &str) -> Pid {
        self.store
            .read(|r| r.pid_of(T, q, part))
            .expect("read")
            .expect("partition")
    }

    pub fn cursor(&self, pid: Pid, g: &str) -> Option<CursorRow> {
        self.store.read(|r| r.cursor(pid, g)).expect("read")
    }

    pub fn group_exists(&self, q: &str, g: &str) -> bool {
        self.store
            .read(|r| Ok(r.group(T, q, g)?.is_some()))
            .expect("read")
    }

    pub fn dlq_rows(&self) -> Vec<DlqRow> {
        use crate::rsm::store::{Keyspace, Reads};
        self.store
            .read(|r| {
                let mut out = Vec::new();
                r.scan_raw(Keyspace::Dlq, &[], &[], usize::MAX, &mut |_k, v| {
                    if let Ok(row) = crate::rsm::store::rows::dlq_decode(v) {
                        out.push(row);
                    }
                    true
                })?;
                Ok(out)
            })
            .expect("read")
    }

    pub fn txn(&self, id: [u8; 16]) -> TxnCommand {
        TxnCommand {
            request_id: id,
            tenant: T.to_string(),
            pushes: Vec::new(),
            acks: Vec::new(),
            positional_acks: Vec::new(),
            kv: Vec::new(),
            timers: Vec::new(),
            extra_effects: Vec::new(),
            allow_duplicate: false,
            positions: Vec::new(),
            engine_acks: AckOutcome::default(),
        }
    }
}

pub(super) fn claims(o: &Outcome) -> Vec<PopClaim> {
    match o {
        Outcome::Pop(PopOutcome { claims, .. }) => claims.clone(),
        other => panic!("not a pop outcome: {other:?}"),
    }
}

pub(super) fn only(v: Vec<PopClaim>) -> PopClaim {
    assert_eq!(v.len(), 1, "expected exactly one claim: {v:?}");
    v.into_iter().next().unwrap()
}

pub(super) fn one_ack(o: &Outcome) -> AckResult {
    match o {
        Outcome::Ack(a) => {
            assert_eq!(a.results.len(), 1, "one target: {a:?}");
            a.results[0].clone()
        }
        other => panic!("not an ack outcome: {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Checkpoints and durable answers
// ---------------------------------------------------------------------------

#[test]
fn a_claim_is_answered_only_once_its_checkpoint_committed() {
    let mut h = H::new("durable-claim");
    h.push("q", "p0", &["a", "b"]);
    let c = h.pop_cmd("q", "g", "w1");
    let mut rx = h.later(Command::PopWildcard(c));
    assert!(rx.try_recv().is_err(), "nothing before the checkpoint");
    // A refused checkpoint does not release it; the next one does.
    assert!(h.checkpoint_refused() > 0);
    assert!(
        rx.try_recv().is_err(),
        "a refused checkpoint releases nothing"
    );
    assert!(h.checkpoint() > 0);
    match rx.try_recv() {
        Ok(Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        }) => assert_eq!(p.claims.len(), 1),
        other => panic!("{other:?}"),
    }
    let pid = h.pid_of("q", "p0");
    let row = h.cursor(pid, "g").expect("the lease row was written");
    assert_eq!(row.batch_end, Some(1));
    assert_eq!(row.worker.as_deref(), Some("w1"));
    assert!(
        row.delivered.is_empty(),
        "checkpoints carry no delivered set"
    );
    assert!(
        h.group_exists("q", "g"),
        "the registration was checkpointed"
    );
}

/// Whether the checkpoint ticker's second clock has fired
/// ([`Engine::checkpoint_wanted`]); the wake-up is taken.
fn ticker_woken(h: &H) -> bool {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("a runtime");
    rt.block_on(async {
        tokio::time::timeout(std::time::Duration::from_millis(1), h.e.checkpoint_wanted())
            .await
            .is_ok()
    })
}

/// `QUEEN_CONSUME_CHECKPOINT_EAGER`: an answer that begins to wait on a row
/// wakes the ticker at once when no checkpoint is in flight; when one is, the
/// ticker is woken as that one commits. The answer itself still waits for its
/// row: only the moment of the checkpoint moves.
#[test]
fn a_waiting_answer_asks_for_its_checkpoint_at_once() {
    let mut h = H::new("eager-checkpoint");
    h.push("q", "p0", &["a"]);
    h.push("q", "p1", &["b"]);
    assert!(!ticker_woken(&h), "nothing waits yet");

    let mut c = h.pop_cmd("q", "g", "w1");
    c.partition = Some("p0".to_string());
    let mut rx0 = h.later(Command::PopPinned(c));
    assert!(rx0.try_recv().is_err(), "the claim waits for its row");
    assert!(ticker_woken(&h), "no checkpoint in flight: taken now");

    // The first checkpoint is in flight when a second claim begins to wait.
    let first = h.e.take_checkpoint(h.now).expect("the first claim's row");
    let mut c = h.pop_cmd("q", "g", "w2");
    c.partition = Some("p1".to_string());
    let mut rx1 = h.later(Command::PopPinned(c));
    assert!(rx1.try_recv().is_err());
    assert!(
        !ticker_woken(&h),
        "a checkpoint is in flight: the next one waits for it"
    );

    // It commits: the first claim is answered and the ticker is woken for the
    // second.
    let effects: Vec<Effect> = first
        .commands
        .iter()
        .flat_map(|c| c.effects.clone())
        .collect();
    h.apply(&effects);
    h.e.checkpoint_resolved(first.ticket, true);
    assert!(rx0.try_recv().is_ok(), "the first claim's row is durable");
    assert!(rx1.try_recv().is_err(), "the second claim's row is not");
    assert!(ticker_woken(&h), "the last checkpoint in flight resolved");
    assert!(h.checkpoint() > 0);
    assert!(rx1.try_recv().is_ok());
    assert!(!ticker_woken(&h), "nothing waits any more");

    // Off: the tick alone.
    let mut h = H::with(
        "eager-checkpoint-off",
        Knobs {
            eager: false,
            ..knobs()
        },
    );
    h.push("q", "p0", &["a"]);
    let c = h.pop_cmd("q", "g", "w1");
    let mut rx = h.later(Command::PopWildcard(c));
    assert!(rx.try_recv().is_err());
    assert!(!ticker_woken(&h), "off: the answer waits for the tick");
    assert!(h.checkpoint() > 0);
    assert!(rx.try_recv().is_ok());
}

/// The batcher answers a checkpoint when its entry COMMITS, so the leader
/// applies the checkpoint's own cursor rows after the engine answered and
/// moved on. A row of this term (an entry past the log's end at election) is
/// the engine's own and never rolls it back — adopting it here would hand the
/// acked batch's lease back to its first worker.
#[test]
fn a_cursor_row_of_this_term_applied_after_its_answer_does_not_roll_back() {
    let mut h = H::new("own-term");
    h.e.on_leader(1, 100);
    h.e.serve_after_us.store(0, Ordering::Release);
    h.push("q", "p0", &["a", "b"]);
    let pid = h.pid_of("q", "p0");
    // The claim, answered once its checkpoint committed — not yet applied.
    let c = h.pop_cmd("q", "g", "w1");
    let mut rx = h.later(Command::PopWildcard(c));
    let lease = h.e.take_checkpoint(h.now).expect("the lease checkpoint");
    h.e.checkpoint_resolved(lease.ticket, true);
    match rx.try_recv() {
        Ok(Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        }) => assert_eq!(p.claims.len(), 1),
        other => panic!("{other:?}"),
    }
    // The batch is acked (its own checkpoint commits and applies).
    let r = h.ack(
        pid,
        "q",
        "g",
        "w1",
        &[("a", AckStatus::Ok), ("b", AckStatus::Ok)],
    );
    assert_eq!((r.committed, r.acked), (1, 2), "{r:?}");
    // Now the lease checkpoint's entry (this term's, index 101) applies.
    let rows: Vec<Effect> = lease
        .commands
        .iter()
        .flat_map(|c| c.effects.clone())
        .collect();
    assert!(rows.iter().any(|e| matches!(e, Effect::CursorSet { .. })));
    for e in &rows {
        h.e.on_effect(e, 101);
    }
    // Nothing rolled back: the next message goes to another worker at once,
    // and the acked ones are not delivered again.
    h.push("q", "p0", &["c"]);
    let again = h.wildcard("q", "g", "w2");
    assert_eq!(again.len(), 1, "the partition is not leased to w1 again");
    assert_eq!(again[0].start_offset, 2, "a and b stay acked");
}

/// Apply never waits for the engine: an append to a partition whose shard
/// is busy is queued, and the serve thread arms it. (Taking the lock here
/// while the test holds it would deadlock the test.)
#[test]
fn an_append_to_a_busy_shard_is_queued_not_waited_for() {
    let mut h = H::new("busy-append");
    h.push("q", "p0", &["a"]);
    let pid = h.pid_of("q", "p0");
    assert_eq!(h.wildcard("q", "g", "w1").len(), 1);
    let r = h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]);
    assert_eq!(r.committed, 0, "{r:?}");
    {
        let e = h.e.clone();
        let _busy = e.shards[super::state::shard_of(pid)].lock().expect("shard");
        h.push("q", "p0", &["b"]);
    }
    h.e.drain_appends();
    let c = h.wildcard("q", "g", "w2");
    assert_eq!(c.len(), 1, "the queued append was armed");
    assert_eq!((c[0].start_offset, c[0].end_offset), (1, 1));
}

/// A push has applied, but its append met a busy shard and waits for the serve
/// thread, which has other groups to serve. A pop finds the message all the
/// same, whichever way it asks, and an idle claim does not call its partition
/// idle. The parked pops of the other groups there are still woken, though the
/// serve thread finds the append taken in. (Until 2026-12-23 only that thread
/// took it in, and those pops found nothing.)
#[test]
fn a_pop_right_behind_a_push_to_a_busy_shard_finds_it() {
    use super::idle::{IdleClaim, IdleClaimCommand};
    use super::state::{lock, read, shard_of};
    let mut k = knobs();
    k.fast = true;
    let mut h = H::with("behind-a-push", k);
    let mut cfg = qcfg();
    cfg.namespace = Some("ns".into());
    h.queue("q", cfg);
    h.create_partition("other", "p0");
    let parts = ["wildcard", "pinned", "discover", "idle"];
    for p in parts {
        h.push("q", p, &["a"]);
    }
    for g in ["g", "waits"] {
        while !h.wildcard("q", g, "w").is_empty() {}
        for p in parts {
            let pid = h.pid_of("q", p);
            h.ack(pid, "q", g, "w", &[("a", AckStatus::Ok)]);
        }
    }
    let mut parked = Vec::new();
    for (q, g) in [("q", "waits"), ("other", "slow")] {
        let mut c = h.pop_cmd(q, g, "parked");
        c.wait = true;
        c.deadline_us = h.now + 60_000_000;
        parked.push(h.later(Command::PopWildcard(c)));
    }

    // The serve thread is done with what the loads above woke it for. (Still
    // at `slow` when the lock below is taken, it never took the push's wake,
    // and the test waited for that for good.)
    let e = h.e.clone();
    serve_thread_rests(&e);

    // The serve thread is at work on group `slow` until this lets go.
    let slow = {
        let reg = read(&e.reg);
        let g = reg.by_id.values().find(|g| g.name == "slow");
        g.expect("the group").clone()
    };
    let at_work = lock(&slow.st);
    h.push("other", "p0", &["a"]);
    while !lock(&e.waking.q).gids.is_empty() {
        std::thread::yield_now();
    }
    std::thread::sleep(std::time::Duration::from_millis(100));

    for p in parts {
        let pid = h.pid_of("q", p);
        let busy = lock(&e.shards[shard_of(pid)]);
        h.push("q", p, &["b"]);
        drop(busy);
        if p == "idle" {
            let c = IdleClaimCommand {
                tenant: T.into(),
                queue: "q".into(),
                group: "g".into(),
                pids: vec![pid],
                worker: "w".into(),
                lease_seconds: 60,
            };
            let (said, _) = e.claim_idle(&c, h.now).expect("an answer");
            assert_eq!(said, [IdleClaim::Backlog { pid }]);
            continue;
        }
        let mut c = h.pop_cmd("q", "g", "w");
        let pop = match p {
            "wildcard" => Command::PopWildcard(c),
            "pinned" => {
                c.partition = Some(p.into());
                Command::PopPinned(c)
            }
            _ => {
                c.queue = String::new();
                c.namespace = "ns".into();
                Command::PopDiscover(c)
            }
        };
        let Served::Now(Reply::Done { outcome, .. }) = e.serve(&pop, h.now) else {
            panic!("{p}: fast mode answers now");
        };
        let got = claims(&outcome);
        let got: Vec<_> = got.iter().map(|c| (c.pid, c.start_offset)).collect();
        assert_eq!(got, [(pid, 1)], "{p}");
    }
    drop(at_work);
    for mut rx in parked {
        let got = claims_within(&mut h, &mut rx, 10_000);
        assert!(got.is_some_and(|c| !c.is_empty()), "a parked pop is woken");
    }
}

#[test]
fn fast_mode_answers_at_once_and_still_checkpoints() {
    let mut k = knobs();
    k.fast = true;
    let mut h = H::with("fast", k);
    h.queue("q", qcfg());
    // First contact (the group's load) answers through the load.
    assert!(h.wildcard("q", "g", "w1").is_empty());
    let pid = h.push("q", "p0", &["a"]);
    let c = h.pop_cmd("q", "g", "w1");
    match h.e.serve(&Command::PopWildcard(c), h.now) {
        Served::Now(Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        }) => assert_eq!(p.claims.len(), 1),
        _ => panic!("fast mode answers now"),
    }
    assert!(h.cursor(pid, "g").is_none());
    h.checkpoint();
    assert_eq!(h.cursor(pid, "g").unwrap().batch_end, Some(0));
}

#[test]
fn a_checkpoint_is_one_command_per_tenant_and_lane_with_whole_rows() {
    let mut h = H::new("ckpt-shape");
    let mut pids = Vec::new();
    for i in 0..6 {
        pids.push(h.push("q", &format!("p{i}"), &["x"]));
    }
    // Claim all six (one pop) without committing the checkpoint yet.
    let c = h.pop_cmd("q", "g", "w1");
    let _rx = h.later(Command::PopWildcard(c));
    let ck = h.e.take_checkpoint(h.now).expect("a checkpoint");
    let lanes = knobs().lanes;
    for cmd in &ck.commands {
        assert_eq!(cmd.tenant, T);
        let rows: Vec<Pid> = cmd
            .effects
            .iter()
            .filter_map(|e| match e {
                Effect::CursorSet { pid, row, .. } => {
                    assert!(row.worker.is_some() && row.lease_expires_at_us.is_some());
                    assert!(row.delivered.is_empty());
                    Some(*pid)
                }
                _ => None,
            })
            .collect();
        assert!(rows.len() <= knobs().rows_per_cmd, "chunked: {rows:?}");
        if let Some(first) = rows.first() {
            assert!(
                rows.iter().all(|p| p % lanes == first % lanes),
                "one lane per command: {rows:?}"
            );
        }
    }
    let rows: usize = ck
        .commands
        .iter()
        .flat_map(|c| &c.effects)
        .filter(|e| matches!(e, Effect::CursorSet { .. }))
        .count();
    assert_eq!(rows, 6);
    // A second take while it is in flight re-sends nothing.
    assert!(h.e.take_checkpoint(h.now).is_none());
    h.e.checkpoint_resolved(ck.ticket, true);
}

/// A checkpoint's command is cut by its size too, before it is too long for an
/// entry: the planner would refuse it at every checkpoint, and its acks would
/// never be answered. A partition's row and its dead letters stay together,
/// alone when they pass the size by themselves. The planner may still encrypt
/// the dead letters: at twice the size, which is an entry's, they fit.
#[test]
fn a_checkpoint_is_cut_by_its_size() {
    // On a broker: half of what its planner takes.
    let planner = crate::rsm::batcher::BatcherConfig::from_env().plan;
    assert_eq!(Knobs::from_env().bytes_per_cmd, planner.entry_max_bytes / 2);

    let k = Knobs {
        lanes: 1,
        rows_per_cmd: 100,
        bytes_per_cmd: 2_500,
        ..knobs()
    };
    let mut h = H::with("ckpt-bytes", k.clone());
    // Bodies of a byte grow the most when they are encrypted. The one of 5,000
    // passes the size alone, and the last partitions file nothing.
    let mut bodies: Vec<Option<usize>> = vec![Some(5_000)];
    bodies.extend([Some(1); 12]);
    bodies.extend([Some(600); 6]);
    bodies.extend([None; 20]);
    let pids: Vec<Pid> = (0..bodies.len())
        .map(|i| h.push("q", &format!("p{i}"), &["m"]))
        .collect();
    let leased = h.wildcard_with("q", "g", "w1", |c| c.max_parts = 100);
    assert_eq!(leased.len(), pids.len());
    let targets = pids.iter().zip(&bodies).map(|(pid, body)| {
        let status = match body {
            Some(_) => AckStatus::Dlq,
            None => AckStatus::Ok,
        };
        let mut t = h.ack_target(*pid, "q", "g", "w1", &[("m", status)]);
        if let (Some(n), Some(s)) = (body, &mut t.items[0].snapshot) {
            s.message_id = Some([7; 16]);
            s.payload = vec![b'x'; *n];
        }
        t
    });
    let targets = targets.collect();
    let ack = AckCommand {
        request_id: h.rid(),
        targets,
    };
    let mut rx = h.later(Command::Ack(ack));

    let ck = h.e.take_checkpoint(h.now).expect("a checkpoint");
    // The size of each partition in a command: its row, then its dead letters.
    let sizes = |effects: &[Effect]| {
        let mut parts: Vec<(Pid, usize)> = Vec::new();
        for e in effects {
            let size = planned_bytes(std::slice::from_ref(e));
            match (e, parts.last_mut()) {
                (Effect::CursorSet { pid, .. }, _) => parts.push((*pid, size)),
                (Effect::DlqInsert { pid, .. }, Some(part)) if part.0 == *pid => part.1 += size,
                (e, part) => panic!("{e:?} after {part:?}"),
            }
        }
        parts.iter().map(|(_, size)| *size).collect::<Vec<_>>()
    };
    let key = crate::encryption::Encryption::for_test([7; 32]);
    let mut before = usize::MAX / 2;
    for cmd in &ck.commands {
        let mut encrypted = cmd.effects.clone();
        for e in &mut encrypted {
            if let Effect::DlqInsert { payload, .. } = e {
                *payload = key.encrypt_once(std::mem::take(payload));
            }
        }
        let (parts, encrypted) = (sizes(&cmd.effects), sizes(&encrypted));
        let size = parts.iter().sum::<usize>();
        assert!(parts.len() == 1 || size <= k.bytes_per_cmd, "{parts:?}");
        let encrypted_size = encrypted.iter().sum::<usize>();
        assert!(
            parts.len() == 1 || encrypted_size <= 2 * k.bytes_per_cmd,
            "{encrypted:?}"
        );
        assert!(before + parts[0] > k.bytes_per_cmd, "cut too early");
        before = size;
    }

    // They are one checkpoint: the ack waits for all of them.
    assert!(rx.try_recv().is_err(), "answered before it is durable");
    let effects: Vec<Effect> = ck.commands.into_iter().flat_map(|c| c.effects).collect();
    h.apply(&effects);
    h.e.checkpoint_resolved(ck.ticket, true);
    assert!(matches!(rx.try_recv(), Ok(Reply::Done { .. })));
    assert_eq!(h.dlq_rows().len(), bodies.iter().flatten().count());
}

#[test]
fn a_refused_checkpoint_rewrites_the_current_state_not_the_old_rows() {
    let mut h = H::new("ckpt-refused");
    let pid = h.push("q", "p0", &["a", "b"]);
    let c = h.pop_cmd("q", "g", "w1");
    let _rx = h.later(Command::PopWildcard(c));
    let first = h.e.take_checkpoint(h.now).expect("ckpt");
    // While it is in flight the lease is acked (the answer waits).
    let t = h.ack_target(
        pid,
        "q",
        "g",
        "w1",
        &[("a", AckStatus::Ok), ("b", AckStatus::Ok)],
    );
    let ack = AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    let mut rx = h.later(Command::Ack(ack));
    // The first is refused: the next checkpoint carries the ACKED row.
    h.e.checkpoint_resolved(first.ticket, false);
    let second = h.e.take_checkpoint(h.now).expect("ckpt");
    let row = second
        .commands
        .iter()
        .flat_map(|c| &c.effects)
        .find_map(|e| match e {
            Effect::CursorSet { row, .. } => Some(row.clone()),
            _ => None,
        })
        .expect("the row");
    assert_eq!(row.committed, 1, "the current state");
    assert!(row.worker.is_none());
    let effects: Vec<Effect> = second
        .commands
        .iter()
        .flat_map(|c| c.effects.clone())
        .collect();
    h.apply(&effects);
    h.e.checkpoint_resolved(second.ticket, true);
    assert!(
        matches!(rx.try_recv(), Ok(Reply::Done { .. })),
        "the ack is answered"
    );
    assert_eq!(h.cursor(pid, "g").unwrap().committed, 1);
}

// ---------------------------------------------------------------------------
// Loading committed state (a new leader)
// ---------------------------------------------------------------------------

#[test]
fn a_new_leader_loads_cursors_and_keeps_live_leases() {
    let mut h = H::new("load-leases");
    let p0 = h.push("q", "p0", &["a", "b"]);
    let p1 = h.push("q", "p1", &["x"]);
    // w1 leases p0 only (budget 2), acked nothing yet.
    let got = h.wildcard_with("q", "g", "w1", |c| {
        c.budget = 2;
        c.max_parts = 1;
    });
    let leased = only(got).pid;
    h.failover();
    // The lease is LIVE on the new leader: another worker gets only the rest.
    let got = h.wildcard("q", "g", "w2");
    assert_eq!(got.len(), 1, "{got:?}");
    assert_ne!(got[0].pid, leased, "the leased partition stays leased");
    assert!(got[0].pid == p0 || got[0].pid == p1);
    // The original worker's full ack lands on the rebuilt delivered set.
    let hs: &[(&str, AckStatus)] = if leased == p0 {
        &[("a", AckStatus::Ok), ("b", AckStatus::Ok)]
    } else {
        &[("x", AckStatus::Ok)]
    };
    let r = h.ack(leased, "q", "g", "w1", hs);
    assert!(r.lease_released, "{r:?}");
    assert!(r.stale_hashes.is_empty(), "{r:?}");
}

#[test]
fn a_foreign_lease_is_held_for_the_skew_grace_then_redelivered() {
    let mut h = H::new("load-grace");
    h.push("q", "p0", &["m1"]);
    let first = only(h.wildcard_with("q", "g", "wa", |c| c.lease_seconds = 1));
    assert_eq!(first.worker, "wa");
    h.failover();
    // 1.2 s later the lease ran out by the clock, but another node timed it.
    h.advance(1_200_000);
    assert!(
        h.wildcard("q", "g", "wb").is_empty(),
        "held inside the grace"
    );
    h.advance(400_000);
    let late = only(h.wildcard("q", "g", "wb"));
    assert_eq!(late.worker, "wb");
    assert_eq!(late.delivery_attempt, 2, "the redelivery counts up");
}

#[test]
fn a_lease_this_term_granted_ends_on_time() {
    let mut h = H::new("own-lease");
    h.push("q", "p0", &["m1"]);
    only(h.wildcard_with("q", "g", "wa", |c| c.lease_seconds = 1));
    h.advance(1_200_000);
    assert_eq!(only(h.wildcard("q", "g", "wb")).worker, "wb");
}

#[test]
fn a_new_leader_resumes_from_the_committed_cursor() {
    let mut h = H::new("load-cursor");
    let pid = h.push("q", "p0", &["a", "b", "c"]);
    let c = only(h.wildcard_with("q", "g", "w1", |c| c.budget = 2));
    assert_eq!((c.start_offset, c.end_offset), (0, 1));
    h.ack(
        pid,
        "q",
        "g",
        "w1",
        &[("a", AckStatus::Ok), ("b", AckStatus::Ok)],
    );
    h.failover();
    let c = only(h.wildcard("q", "g", "w2"));
    assert_eq!((c.start_offset, c.end_offset), (2, 2));
}

// ---------------------------------------------------------------------------
// Leadership
// ---------------------------------------------------------------------------

#[test]
fn a_step_down_answers_every_held_reply_retry() {
    let mut h = H::new("step-down");
    h.push("q", "p0", &["a"]);
    let c = h.pop_cmd("q", "g", "w1");
    let mut claim_rx = h.later(Command::PopWildcard(c));
    // A long poll of another (empty) queue is parked.
    h.queue("q3", qcfg());
    let mut c = h.pop_cmd("q3", "g3", "w3");
    c.wait = true;
    c.deadline_us = wall_us() + 30_000_000;
    let mut park_rx = h.later(Command::PopWildcard(c));
    h.e.on_step_down();
    assert!(matches!(claim_rx.try_recv(), Ok(Reply::Retry { .. })));
    assert!(matches!(park_rx.try_recv(), Ok(Reply::Retry { .. })));
    // Not the leader any more: every consumption command is Retry.
    let c = h.pop_cmd("q", "g", "w1");
    assert!(matches!(
        h.e.serve(&Command::PopWildcard(c), h.now),
        Served::Now(Reply::Retry { .. })
    ));
}

/// A namespace that stops being active here (a move froze it) takes its
/// groups out of the engine, and every answer still waiting on a checkpoint
/// ends as on a change of leader: retry, or in doubt once a checkpoint
/// carrying its change was sent; never the answer it prepared. Until
/// 2026-12-21 they were released: a claim and an ack whose checkpoint the
/// freeze refused were answered done, so an acked message came back from the
/// sub-cluster the namespace went to, and two workers held one message
/// (Jepsen mv-queue-step, mv-queue-move, 2026-12-20).
#[test]
fn a_namespace_that_leaves_ends_its_waiting_answers_unanswered() {
    use crate::rsm::planner::{AckCommand, AckStatus};
    let mut h = H::new("leaves-waiting");
    let in_ns = |ns: &str| QueueConfig {
        namespace: Some(ns.to_string()),
        ..qcfg()
    };
    // A claim no checkpoint made durable yet.
    h.queue("q1", in_ns("jns1"));
    h.push("q1", "p0", &["a"]);
    let c = h.pop_cmd("q1", "g", "w1");
    let mut claim_rx = h.later(Command::PopWildcard(c));
    assert!(
        claim_rx.try_recv().is_err(),
        "nothing before the checkpoint"
    );
    h.forget("jns1");
    match claim_rx.try_recv() {
        Ok(Reply::Retry { .. }) => {}
        other => panic!("a claim no checkpoint made durable answers retry: {other:?}"),
    }
    // An ack whose checkpoint was sent and refused (as the freeze refuses
    // it): its change is not durable, and may not be called done.
    h.queue("q2", in_ns("jns2"));
    let pid = h.push("q2", "p0", &["b"]);
    assert_eq!(
        h.wildcard("q2", "g", "w2").len(),
        1,
        "the claim, checkpointed"
    );
    let t = h.ack_target(pid, "q2", "g", "w2", &[("b", AckStatus::Ok)]);
    let ack = AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    let mut ack_rx = h.later(Command::Ack(ack));
    assert!(
        h.checkpoint_refused() > 0,
        "its checkpoint was sent and refused"
    );
    assert!(
        ack_rx.try_recv().is_err(),
        "a refused checkpoint answers nothing"
    );
    h.forget("jns2");
    match ack_rx.try_recv() {
        Ok(Reply::Refused(r)) => assert_eq!(r.code, super::IN_DOUBT, "{r:?}"),
        other => panic!("an ack a checkpoint carried answers in doubt: {other:?}"),
    }
}

/// The same for a command that runs while its namespace leaves: its change is
/// made, its answer does not wait on it yet. The namespace's flag waits for it,
/// so the answer ends with the others. Until 2026-12-23 it did not: the answer
/// found its parts gone, took their change for durable and said done, and a
/// message acked at the freeze came back from the sub-cluster the namespace
/// went to (seed 403 of `home_sim`).
#[test]
fn a_command_that_runs_while_its_namespace_leaves_is_not_answered_done() {
    use crate::rsm::planner::{AckCommand, AckStatus};
    let mut h = H::new("leaves-under");
    h.queue(
        "q",
        QueueConfig {
            namespace: Some("jns1".to_string()),
            ..qcfg()
        },
    );
    // The group is loaded: a command runs on this thread from here on.
    assert!(h.wildcard("q", "g", "w0").is_empty());
    let pid = h.push("q", "p0", &["a"]);
    for what in ["claim", "ack"] {
        let cmd = match what {
            "claim" => Command::PopWildcard(h.pop_cmd("q", "g", "w1")),
            _ => {
                assert_eq!(h.wildcard("q", "g", "w1").len(), 1, "the claim, durable");
                Command::Ack(AckCommand {
                    request_id: h.rid(),
                    targets: vec![h.ack_target(pid, "q", "g", "w1", &[("a", AckStatus::Ok)])],
                })
            }
        };
        // The namespace leaves on apply's thread, between this thread's change
        // and the registration of its answer.
        let leaves = Arc::new(std::sync::Mutex::new(None));
        let (slot, me) = (leaves.clone(), std::thread::current().id());
        let (e, store) = (h.e.clone(), h.store.clone());
        let armed = crate::rsm::faults::arm_test_point("consume.answer.before_wait", move || {
            let mut slot = slot.lock().unwrap();
            if std::thread::current().id() == me && slot.is_none() {
                let (e, store) = (e.clone(), store.clone());
                let (gone, wait) = std::sync::mpsc::channel();
                *slot = Some(std::thread::spawn(move || {
                    let k = crate::rsm::owner::NsKey::new(T, "jns1");
                    let n = store.read(|r| e.forget_namespace(r, &k));
                    let _ = gone.send(());
                    n.expect("read")
                }));
                let _ = wait.recv_timeout(std::time::Duration::from_millis(300));
            }
            None
        });
        let mut rx = h.later(cmd);
        drop(armed);
        let gone = leaves.lock().unwrap().take().expect("the hook ran");
        assert_eq!(gone.join().unwrap(), 1, "{what}: its group left");
        match rx.try_recv() {
            Ok(Reply::Retry { .. }) => {}
            other => panic!("the {what}'s change never reached the log: {other:?}"),
        }
    }
}

/// A tenant's home that leaves takes the groups of every namespace no row
/// places with it, and leaves those of a placed one. Until 2026-12-22 it took
/// those of its own queues alone: an ack of a queue whose label a first push
/// had made was answered done after the freeze refused its checkpoint.
#[test]
fn a_home_that_leaves_takes_the_namespaces_no_row_places() {
    let mut h = H::new("home-leaves");
    let in_ns = |ns: &str| QueueConfig {
        namespace: Some(ns.to_string()),
        ..qcfg()
    };
    h.queue("plain", qcfg());
    h.queue("orders", in_ns("orders"));
    h.queue("placed", in_ns("billing"));
    h.place("billing");
    let mut claims = Vec::new();
    for q in ["plain", "orders", "placed"] {
        h.push(q, "p0", &["a"]);
        let c = h.pop_cmd(q, "g", "w1");
        claims.push((q, h.later(Command::PopWildcard(c))));
    }
    assert_eq!(h.forget(""), 2);
    for (q, rx) in &mut claims {
        match (*q, rx.try_recv()) {
            ("placed", Err(_)) => {}
            ("plain" | "orders", Ok(Reply::Retry { .. })) => {}
            (q, other) => panic!("the claim of {q}: {other:?}"),
        }
    }
}

#[test]
fn a_stale_leader_lease_answers_retry() {
    let mut h = H::new("lease-probe");
    h.push("q", "p0", &["a"]);
    h.e.set_leader_lease(Arc::new(|| Some(std::time::Duration::from_secs(5))));
    let c = h.pop_cmd("q", "g", "w1");
    assert!(matches!(
        h.e.serve(&Command::PopWildcard(c), h.now),
        Served::Now(Reply::Retry { .. })
    ));
    h.e.set_leader_lease(Arc::new(|| Some(std::time::Duration::ZERO)));
    assert_eq!(h.wildcard("q", "g", "w1").len(), 1);
}

#[test]
fn a_new_leader_pauses_then_serves_what_it_held() {
    let mut h = H::new("pause");
    h.push("q", "p0", &["a"]);
    h.e.on_step_down();
    h.e.on_leader(3, u64::MAX);
    let c = h.pop_cmd("q", "g", "w1");
    let mut rx = match h.e.serve(&Command::PopWildcard(c), wall_us()) {
        Served::Later(rx) => rx,
        Served::Now(r) => panic!("served inside the pause: {r:?}"),
        _ => panic!(),
    };
    for _ in 0..3000 {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            match r {
                Reply::Done {
                    outcome: Outcome::Pop(p),
                    ..
                } => {
                    assert_eq!(p.claims.len(), 1);
                    return;
                }
                other => panic!("{other:?}"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("the held pop was never served");
}

#[test]
fn followers_hold_nothing() {
    let h = H::new("follower");
    h.e.on_step_down();
    // Apply hooks on a follower are no-ops.
    h.e.on_append(1, 10);
    assert!(h.e.take_checkpoint(h.now).is_none());
    assert!(h.e.ready_count(T, "q", "g").is_none());
}

// ---------------------------------------------------------------------------
// Long polls
// ---------------------------------------------------------------------------

#[test]
fn a_parked_pop_is_answered_when_data_arrives() {
    let mut h = H::new("park-data");
    h.queue("q", qcfg());
    // Register the group first (answered empty once durable).
    assert!(h.wildcard("q", "g", "w1").is_empty());
    let mut c = h.pop_cmd("q", "g", "w1");
    c.wait = true;
    c.deadline_us = wall_us() + 10_000_000;
    h.now = wall_us();
    let mut rx = h.later(Command::PopWildcard(c));
    assert!(rx.try_recv().is_err());
    h.now = wall_us();
    h.push("q", "p0", &["a"]);
    for _ in 0..3000 {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            match r {
                Reply::Done {
                    outcome: Outcome::Pop(p),
                    ..
                } => {
                    assert_eq!(p.claims.len(), 1, "the parked pop got the new message");
                    return;
                }
                other => panic!("{other:?}"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("the parked pop never woke");
}

#[test]
fn a_parked_pop_is_answered_empty_at_its_deadline() {
    let mut h = H::new("park-deadline");
    h.queue("q", qcfg());
    assert!(h.wildcard("q", "g", "w1").is_empty());
    let mut c = h.pop_cmd("q", "g", "w1");
    c.wait = true;
    c.deadline_us = wall_us() + 120_000; // 120 ms, margin 50 ms
    let start = std::time::Instant::now();
    h.now = wall_us();
    let mut rx = h.later(Command::PopWildcard(c));
    loop {
        if let Ok(r) = rx.try_recv() {
            match r {
                Reply::Done {
                    outcome: Outcome::Pop(p),
                    ..
                } => assert!(p.claims.is_empty()),
                other => panic!("{other:?}"),
            }
            let took = start.elapsed();
            assert!(took >= std::time::Duration::from_millis(60), "{took:?}");
            assert!(took < std::time::Duration::from_millis(1000), "{took:?}");
            return;
        }
        assert!(
            start.elapsed() < std::time::Duration::from_secs(3),
            "never answered"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

/// A pop stops waiting at its own time, long before the deadline its answer
/// has, and is claimed for all the same when it comes ([`Deadline::for_pop`]).
///
/// [`Deadline::for_pop`]: crate::rsm::facade::Deadline::for_pop
#[test]
fn a_parked_pop_is_answered_empty_when_its_wait_ends() {
    let mut h = H::new("park-wait");
    h.queue("q", qcfg());
    assert!(h.wildcard("q", "g", "w1").is_empty());
    let mut c = h.pop_cmd("q", "g", "w1");
    c.wait = true;
    c.deadline_us = wall_us() + 30_000_000;
    c.wait_until_us = Some(wall_us() + 80_000);
    let start = std::time::Instant::now();
    h.now = wall_us();
    let rx = h.later(Command::PopWildcard(c));
    match rx.blocking_recv().expect("answered") {
        Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        } => assert!(p.claims.is_empty()),
        other => panic!("{other:?}"),
    }
    let took = start.elapsed();
    assert!(took >= std::time::Duration::from_millis(80), "{took:?}");
    assert!(took < std::time::Duration::from_secs(10), "{took:?}");
}

/// A look in whose very microsecond a wait ends answers it: that look uses up
/// the pop's due entry, and no other comes for it. Up to 2.12.3 such a pop
/// stayed parked, and its caller's deadline answered it `timeout`.
#[test]
fn a_wait_that_ends_in_the_microsecond_of_a_look_is_answered() {
    let mut h = H::new("park-exact");
    h.queue("q", qcfg());
    assert!(h.wildcard("q", "g", "w1").is_empty());
    let mut c = h.pop_cmd("q", "g", "w1");
    c.wait = true;
    // Far off: only this test's looks get there, never the engine's thread.
    c.deadline_us = wall_us() + 60_000_000;
    let end = c.deadline_us - h.e.k.margin_us;
    h.now = wall_us();
    let mut rx = h.later(Command::PopWildcard(c));
    serve_thread_rests(&h.e);
    h.e.tick(end - 1);
    assert!(rx.try_recv().is_err(), "its wait is not over");
    h.e.tick(end);
    match rx.try_recv() {
        Ok(Reply::Done {
            outcome: Outcome::Pop(p),
            ..
        }) => assert!(p.claims.is_empty()),
        other => panic!("its wait is over: {other:?}"),
    }
}

/// Two threads look for the pops whose wait is over. One look can come while
/// the other has the pop out of its line, to see once more whether there is
/// something for it: that look uses up the pop's due entry and does not find
/// the pop. It is answered all the same, by the next one.
#[test]
fn a_wait_that_ends_while_the_pop_is_out_of_its_line_is_answered() {
    let mut h = H::new("park-out");
    h.queue("q", qcfg());
    assert!(h.wildcard("q", "g", "w1").is_empty());
    let mut c = h.pop_cmd("q", "g", "w1");
    c.wait = true;
    c.deadline_us = wall_us() + 60_000_000;
    c.wait_until_us = Some(wall_us() + 300_000);
    h.now = wall_us();
    let mut rx = h.later(Command::PopWildcard(c));
    serve_thread_rests(&h.e);
    let g = super::state::read(&h.e.reg).get(T, "q", "g");
    let g = g.expect("the group");
    // No look gets past its first step until this goes.
    let fence = super::state::write(&h.e.serving);
    let look = std::thread::spawn({
        let (e, g) = (h.e.clone(), g.clone());
        move || e.serve_group(&g)
    });
    let until = |what: &str, done: &dyn Fn() -> bool| {
        let start = std::time::Instant::now();
        while !done() {
            assert!(start.elapsed().as_secs() < 20, "{what}");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    };
    until("the look takes the pop out", &|| g.parked() == 0);
    until("the engine's own thread looks when the wait ends", &|| {
        super::state::lock(&h.e.waking.q).due.is_empty()
    });
    assert!(rx.try_recv().is_err(), "nobody had it to answer it");
    drop(fence);
    look.join().expect("the look");
    let got = claims_within(&mut h, &mut rx, 5_000);
    assert_eq!(got.expect("its wait is over: answered").len(), 0);
}

/// Every answer that found nothing says whether its group conflates: what is
/// stored, not what the pop asks. A follower that sent the pop on answers from
/// it alone, however far behind it is.
#[test]
fn an_answer_that_found_nothing_says_whether_its_group_conflates() {
    fn said(r: Reply) -> Option<bool> {
        match r {
            Reply::Done {
                outcome: Outcome::Pop(p),
                ..
            } if p.claims.is_empty() => p.conflation,
            other => panic!("it found nothing: {other:?}"),
        }
    }
    let mut h = H::new("says-conflation");
    h.queue("q", qcfg());
    h.create_partition("q", "p0");
    for (group, on) in [("each", false), ("latest", true)] {
        for asks in [on, true, false] {
            let case = format!("{group}, asked {asks}");
            let cmd = |h: &mut H, wait: bool, ends: i64| {
                let mut c = h.pop_cmd("q", group, "w1");
                c.conflate = asks;
                c.wait = wait;
                c.deadline_us = ends;
                c
            };
            let now = wall_us();
            let far = now + 60_000_000;
            h.now = now;
            // At once: the first of these registers the group.
            let c = cmd(&mut h, false, far);
            assert_eq!(said(h.serve(Command::PopWildcard(c))), Some(on), "{case}");
            // By a partition's name, one that is there and one that is not.
            for name in ["p0", "nowhere"] {
                let mut c = cmd(&mut h, false, far);
                c.partition = Some(name.into());
                let r = h.serve(Command::PopPinned(c));
                assert_eq!(said(r), Some(on), "{case}, {name}");
            }
            // Too late to look at all.
            let c = cmd(&mut h, false, now);
            assert_eq!(said(h.serve(Command::PopWildcard(c))), Some(on), "{case}");
            // After a wait.
            let mut c = cmd(&mut h, true, far);
            c.wait_until_us = Some(now + 20_000);
            let rx = h.later(Command::PopWildcard(c));
            let r = rx.blocking_recv().expect("answered");
            assert_eq!(said(r), Some(on), "{case}");
        }
    }
    // The group goes while a pop waits, and what it had stored with it.
    let mut c = h.pop_cmd("q", "latest", "w1");
    c.wait = true;
    c.deadline_us = wall_us() + 60_000_000;
    h.now = wall_us();
    let rx = h.later(Command::PopWildcard(c));
    h.e.on_effect(
        &Effect::GroupDelete {
            tenant: T.into(),
            queue: "q".into(),
            group: "latest".into(),
        },
        0,
    );
    let r = rx.blocking_recv().expect("answered");
    assert_eq!(said(r), Some(false), "as the pop asked");
}

/// Returns once the serve thread is done with what it was woken for: once it
/// has seen the nudge it is past the groups it took before.
fn serve_thread_rests(e: &Engine) {
    while !super::state::lock(&e.waking.q).gids.is_empty() {
        std::thread::yield_now();
    }
    e.nudge();
    while super::state::lock(&e.waking.q).nudged {
        std::thread::yield_now();
    }
}

/// What `rx` answers within `ms`, checkpoints committing meanwhile.
fn claims_within(
    h: &mut H,
    rx: &mut tokio::sync::oneshot::Receiver<Reply>,
    ms: u64,
) -> Option<Vec<PopClaim>> {
    let start = std::time::Instant::now();
    while start.elapsed() < std::time::Duration::from_millis(ms) {
        h.checkpoint();
        match rx.try_recv() {
            Ok(Reply::Done {
                outcome: Outcome::Pop(p),
                ..
            }) => return Some(p.claims),
            Ok(other) => panic!("{other:?}"),
            Err(_) => std::thread::sleep(std::time::Duration::from_millis(1)),
        }
    }
    None
}

/// A pop whose wait ends while its group still loads is not told that the
/// queue is empty: it gets what the load finds, and is answered empty when the
/// load found nothing. Only its answer's deadline ends it sooner.
#[test]
fn a_wait_that_ends_during_the_load_gets_what_the_load_finds() {
    for (tag, holds, answer_ms) in [
        ("park-load", true, 30_000),
        ("park-load-empty", false, 30_000),
        ("park-load-late", true, 400),
    ] {
        let mut h = H::new(tag);
        h.queue("q", qcfg());
        if holds {
            h.push("q", "p0", &["a"]);
        }
        h.failover();
        // Every load's place is taken: the group's waits its turn.
        let max = h.e.k.loads_max;
        h.e.loading.fetch_add(max, Ordering::AcqRel);
        let mut c = h.pop_cmd("q", "g", "w1");
        c.wait = true;
        c.deadline_us = wall_us() + answer_ms * 1000;
        c.wait_until_us = Some(wall_us() + 1_000);
        let Served::Later(mut rx) = h.e.serve(&Command::PopWildcard(c), wall_us()) else {
            panic!("{tag}: answered at once");
        };
        assert_eq!(
            claims_within(&mut h, &mut rx, 200),
            None,
            "{tag}: not loaded"
        );
        if answer_ms < 1000 {
            let got = claims_within(&mut h, &mut rx, 5_000).expect("its deadline came");
            assert!(got.is_empty(), "{tag}");
        }
        h.e.loading.fetch_sub(max, Ordering::AcqRel);
        let g = super::state::lock(&h.e.load_wait).pop_front();
        h.e.spawn_load(g.expect("the load that waits"));
        if answer_ms >= 1000 {
            let got = claims_within(&mut h, &mut rx, 5_000).expect("loaded: answered");
            assert_eq!(got.len(), usize::from(holds), "{tag}");
        }
        h.e.wait_loads();
    }
}

/// A pop of one partition by name that finds nothing goes on waiting, and holds
/// up none of its group's other pops: each gets what comes for it, whoever
/// parked first.
#[test]
fn a_pinned_pop_that_waits_holds_up_no_other() {
    let mut h = H::new("pinned-ahead");
    let mut pids = Vec::new();
    for part in ["p0", "p1", "p2"] {
        let pid = h.push("q", part, &["a"]);
        only(h.pinned("q", part, "g", "w"));
        h.ack(pid, "q", "g", "w", &[("a", AckStatus::Ok)]);
        pids.push(pid);
    }
    h.now = wall_us();
    let mut polls = Vec::new();
    for part in [Some("p0"), Some("p1"), None] {
        let mut c = h.pop_cmd("q", "g", part.unwrap_or("any"));
        c.partition = part.map(str::to_string);
        c.wait = true;
        c.deadline_us = wall_us() + 60_000_000;
        polls.push(h.later(match part {
            Some(_) => Command::PopPinned(c),
            None => Command::PopWildcard(c),
        }));
    }
    // The last to park gets its message first, then the one before it.
    for (n, part) in [(2, "p2"), (1, "p1"), (0, "p0")] {
        h.push("q", part, &["b"]);
        let got = claims_within(&mut h, &mut polls[n], 2_000);
        let got = got.unwrap_or_else(|| panic!("{part}: its message is there, its pop waits"));
        assert_eq!(only(got).pid, pids[n], "{part}");
    }
    let g = super::state::read(&h.e.reg)
        .get(T, "q", "g")
        .expect("the group");
    assert_eq!(g.parked(), 0, "nobody waits any more");
}

/// A message that comes after a pop looked and before it parked is handed to
/// it: by whoever queued the message, or by the pop's own second look. Else it
/// waited for the next message, or for the end of the poll.
#[test]
fn a_message_that_comes_while_a_pop_parks_is_not_missed() {
    for part in [None, Some("p0")] {
        let mut h = H::new("park-race");
        let pid = h.push("q", "p0", &["a"]);
        only(h.wildcard("q", "g", "w0"));
        h.ack(pid, "q", "g", "w0", &[("a", AckStatus::Ok)]);
        h.now = wall_us();
        let mut c = h.pop_cmd("q", "g", "w1");
        c.partition = part.map(str::to_string);
        c.wait = true;
        c.deadline_us = wall_us() + 60_000_000;
        let cmd = match part {
            Some(_) => Command::PopPinned(c),
            None => Command::PopWildcard(c),
        };
        let (looked, has_looked) = std::sync::mpsc::channel();
        let (go, may_go) = std::sync::mpsc::channel::<()>();
        *super::state::lock(&h.e.at_park) = Some(Box::new(move || {
            looked.send(()).expect("the test waits");
            may_go.recv().expect("the test goes on");
        }));
        let (e, now) = (h.e.clone(), h.now);
        let pop = std::thread::spawn(move || match e.serve(&cmd, now) {
            Served::Later(rx) => rx,
            _ => panic!("answered at once"),
        });
        has_looked.recv().expect("it found nothing");
        h.push("q", "p0", &["b"]);
        go.send(()).expect("it parks");
        let mut rx = pop.join().expect("parked");
        let got = claims_within(&mut h, &mut rx, 2_000);
        let got = got.unwrap_or_else(|| panic!("by name {part:?}: the message waits, so does it"));
        assert_eq!(only(got).start_offset, 1, "by name: {part:?}");
    }
}

#[test]
fn a_claim_nobody_receives_is_released() {
    let mut h = H::new("dropped-answer");
    let pid = h.push("q", "p0", &["a"]);
    let c = h.pop_cmd("q", "g", "w1");
    drop(h.later(Command::PopWildcard(c))); // the caller left
    h.checkpoint(); // the claim's answer fails to send: the lease goes
    h.checkpoint();
    assert!(h.cursor(pid, "g").unwrap().worker.is_none(), "released");
    let again = only(h.wildcard("q", "g", "w2"));
    assert_eq!(again.worker, "w2");
}

// ---------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------

#[test]
fn a_transaction_ack_is_reserved_until_it_resolves() {
    let mut h = H::new("txn-ack");
    let pid = h.push("q", "p0", &["a", "b"]);
    only(h.wildcard("q", "g", "w1"));
    let id = h.rid();
    let mut txn = h.txn(id);
    txn.acks.push(h.ack_target(
        pid,
        "q",
        "g",
        "w1",
        &[("a", AckStatus::Ok), ("b", AckStatus::Ok)],
    ));
    let part =
        h.e.txn_prepare(&txn, h.now)
            .expect("prepare")
            .expect("a part");
    assert_eq!(part.acks.results.len(), 1);
    assert_eq!(part.acks.results[0].committed, 1);
    // Idempotent per request id.
    let again =
        h.e.txn_prepare(&txn, h.now)
            .expect("prepare")
            .expect("a part");
    assert_eq!(again, part);
    // Reserved: a plain ack of it is refused (retryable) meanwhile.
    let t = h.ack_target(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]);
    let c = AckCommand {
        request_id: h.rid(),
        targets: vec![t],
    };
    assert!(matches!(
        h.serve(Command::Ack(c)),
        Reply::Refused(r) if r.retryable
    ));
    // The entry carries the rows; it commits.
    let rows: Vec<&Effect> = part
        .effects
        .iter()
        .filter(|e| matches!(e, Effect::CursorSet { .. }))
        .collect();
    assert_eq!(rows.len(), 1);
    h.apply(&part.effects);
    h.e.txn_resolve(id, true);
    assert_eq!(h.cursor(pid, "g").unwrap().committed, 1);
    // Nothing left to checkpoint for it, and the partition is free again.
    h.checkpoint();
    h.push("q", "p0", &["c"]);
    let c = only(h.wildcard("q", "g", "w2"));
    assert_eq!((c.start_offset, c.end_offset), (2, 2));
}

#[test]
fn a_transaction_with_a_stale_ack_rolls_back_whole() {
    let mut h = H::new("txn-stale");
    let pid = h.push("q", "p0", &["a"]);
    only(h.wildcard("q", "g", "w1"));
    let id = h.rid();
    let mut txn = h.txn(id);
    txn.acks
        .push(h.ack_target(pid, "q", "g", "wrong", &[("a", AckStatus::Ok)]));
    match h.e.txn_prepare(&txn, h.now) {
        Err(r) => {
            assert_eq!(r.code, "rejected_ack");
            assert!(r.message.starts_with("QTXN"));
        }
        other => panic!("{other:?}"),
    }
    // Nothing reserved: the right worker acks normally.
    let r = h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]);
    assert!(r.lease_released);
}

#[test]
fn a_refused_transaction_changes_nothing() {
    let mut h = H::new("txn-refused");
    let pid = h.push("q", "p0", &["a"]);
    only(h.wildcard("q", "g", "w1"));
    let id = h.rid();
    let mut txn = h.txn(id);
    txn.acks
        .push(h.ack_target(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]));
    h.e.txn_prepare(&txn, h.now).unwrap().unwrap();
    h.e.txn_resolve(id, false);
    // A second resolve is a no-op.
    h.e.txn_resolve(id, false);
    let r = h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]);
    assert!(r.lease_released, "the lease was still there: {r:?}");
}

#[test]
fn positions_set_move_and_forget_a_cursor() {
    use crate::rsm::planner::positions::PositionOp;
    let mut h = H::new("positions");
    let pid = h.push("q", "0", &["a", "b", "c", "d", "e"]);
    let op = |offset: Option<u64>, meta: &str| PositionOp {
        queue: "q".into(),
        partition: "0".into(),
        group: "billing".into(),
        offset,
        metadata: meta.into(),
        sub: mode("all"),
    };
    let id = h.rid();
    let mut txn = h.txn(id);
    txn.positions.push(op(Some(3), "batch-3"));
    txn.positions.push(PositionOp {
        partition: "missing".into(),
        ..op(Some(0), "")
    });
    let part = h.e.txn_prepare(&txn, h.now).unwrap().unwrap();
    assert!(part
        .effects
        .iter()
        .any(|e| matches!(e, Effect::GroupUpsert { group, .. } if group == "billing")));
    // The partition that does not exist is the planner's to create.
    assert_eq!(part.planner_positions.len(), 1);
    assert_eq!(part.planner_positions[0].partition, "missing");
    h.apply(&part.effects);
    h.e.txn_resolve(id, true);
    let row = h.cursor(pid, "billing").unwrap();
    assert_eq!((row.committed, row.metadata.as_str()), (2, "batch-3"));
    // A native consumer of the group resumes there.
    let c = only(h.wildcard("q", "billing", "w1"));
    assert_eq!(c.start_offset, 3);
    // A position set to where it is writes nothing.
    let id2 = h.rid();
    let mut same = h.txn(id2);
    same.positions.push(op(Some(3), "batch-3"));
    let p2 = h.e.txn_prepare(&same, h.now).unwrap().unwrap();
    // (The lease the pop took is released by a set: so it does write.)
    h.apply(&p2.effects);
    h.e.txn_resolve(id2, true);
    let id3 = h.rid();
    let mut again = h.txn(id3);
    again.positions.push(op(Some(3), "batch-3"));
    let p3 = h.e.txn_prepare(&again, h.now).unwrap().unwrap();
    assert!(p3.effects.is_empty(), "{:?}", p3.effects);
    h.e.txn_resolve(id3, true);
    // Forget.
    let id4 = h.rid();
    let mut forget = h.txn(id4);
    forget.positions.push(op(None, ""));
    let p4 = h.e.txn_prepare(&forget, h.now).unwrap().unwrap();
    assert!(p4
        .effects
        .iter()
        .any(|e| matches!(e, Effect::CursorDelete { .. })));
    h.apply(&p4.effects);
    h.e.txn_resolve(id4, true);
    assert!(h.cursor(pid, "billing").is_none());
    // A queue that does not exist refuses the bundle.
    let bid = h.rid();
    let mut bad = h.txn(bid);
    bad.positions.push(PositionOp {
        queue: "nope".into(),
        ..op(Some(1), "")
    });
    assert_eq!(
        h.e.txn_prepare(&bad, h.now).unwrap_err().code,
        "queue_not_found"
    );
}

// ---------------------------------------------------------------------------
// Apply hooks
// ---------------------------------------------------------------------------

#[test]
fn a_deleted_partition_leaves_the_engine() {
    let mut h = H::new("delete");
    let pid = h.push("q", "p0", &["a"]);
    only(h.wildcard("q", "g", "w1"));
    h.e.on_effect(&Effect::PartitionDelete { pid }, 0);
    assert_eq!(h.e.ready_count(T, "q", "g"), Some(0));
    // A group delete drops the group.
    h.e.on_effect(
        &Effect::GroupDelete {
            tenant: T.into(),
            queue: "q".into(),
            group: "g".into(),
        },
        0,
    );
    assert!(h.e.ready_count(T, "q", "g").is_none());
}

#[test]
fn a_seek_is_taken_over_and_checkpointed() {
    let mut h = H::new("seek");
    let pid = h.push("q", "p0", &["a", "b", "c"]);
    only(h.wildcard("q", "g", "w1"));
    let mut row = h.cursor(pid, "g").unwrap();
    row.committed = 1;
    row.worker = None;
    row.batch_end = None;
    row.lease_expires_at_us = None;
    row.lease_acquired_at_us = None;
    let cmd = Command::Effects(crate::rsm::planner::EffectsCommand {
        request_id: h.rid(),
        tenant: T.into(),
        effects: vec![Effect::CursorSet {
            pid,
            group: "g".into(),
            row,
        }],
    });
    assert!(matches!(h.serve(cmd), Reply::Done { .. }));
    assert_eq!(h.cursor(pid, "g").unwrap().committed, 1);
    let c = only(h.wildcard("q", "g", "w2"));
    assert_eq!((c.start_offset, c.end_offset), (2, 2), "after the seek");
}

#[test]
fn a_foreign_cursor_row_is_adopted() {
    let mut h = H::new("adopt");
    let pid = h.push("q", "p0", &["a", "b", "c"]);
    let c = only(h.wildcard_with("q", "g", "w1", |c| c.budget = 1));
    assert_eq!(c.end_offset, 0);
    let mut row = h.cursor(pid, "g").unwrap();
    row.committed = 1;
    row.worker = None;
    row.batch_end = None;
    row.lease_expires_at_us = None;
    h.apply(&[Effect::CursorSet {
        pid,
        group: "g".into(),
        row,
    }]);
    let c = only(h.wildcard("q", "g", "w2"));
    assert_eq!((c.start_offset, c.end_offset), (2, 2));
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

/// Four consumers pop and ack while one "apply" thread appends and commits
/// checkpoints: every message is delivered exactly once, nothing deadlocks.
#[test]
fn concurrent_consumers_get_every_message_exactly_once() {
    use std::collections::HashSet;
    use std::sync::Mutex;
    let mut h = H::new("stress");
    const PARTS: usize = 16;
    const PER: usize = 40;
    for p in 0..PARTS {
        h.push("q", &format!("p{p}"), &[&format!("seed-{p}")]);
    }
    let total = PARTS * (PER + 1);
    let e = h.e.clone();
    let seen: Arc<Mutex<HashSet<(Pid, u64)>>> = Arc::new(Mutex::new(HashSet::new()));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut consumers = Vec::new();
    for w in 0..4 {
        let e = e.clone();
        let seen = seen.clone();
        let done = done.clone();
        consumers.push(std::thread::spawn(move || {
            let mut n = 0u64;
            while !done.load(Ordering::Acquire) {
                n += 1;
                let worker = format!("w{w}-{n}");
                let c = PopCommand {
                    wait: false,
                    request_id: crate::util::uuidv7_bytes(),
                    tenant: T.to_string(),
                    queue: "q".into(),
                    partition: None,
                    group: "g".into(),
                    worker: worker.clone(),
                    budget: 7,
                    max_parts: 3,
                    lease_seconds: 60,
                    auto_ack: false,
                    conflate: false,
                    sub: mode("all"),
                    skip_window_debounce: false,
                    namespace: String::new(),
                    task: String::new(),
                    create_cfg: None,
                    deadline_us: 0,
                    wait_us: None,
                    wait_until_us: None,
                };
                let reply = match e.serve(&Command::PopWildcard(c), wall_us()) {
                    Served::Now(r) => r,
                    Served::Later(rx) => match rx.blocking_recv() {
                        Ok(r) => r,
                        Err(_) => continue,
                    },
                    Served::NotMine => panic!(),
                };
                let claims = match reply {
                    Reply::Done {
                        outcome: Outcome::Pop(p),
                        ..
                    } => p.claims,
                    Reply::Retry { .. } => continue,
                    other => panic!("{other:?}"),
                };
                for cl in claims {
                    {
                        let mut s = seen.lock().unwrap();
                        for off in cl.start_offset..=cl.end_offset {
                            assert!(s.insert((cl.pid, off)), "delivered twice: {cl:?}");
                        }
                    }
                    let a = AckPositionalCommand {
                        request_id: crate::util::uuidv7_bytes(),
                        pid: cl.pid,
                        tenant: T.to_string(),
                        queue: "q".into(),
                        group: "g".into(),
                        worker: worker.clone(),
                        upto: Some(cl.end_offset as i64),
                        ok: true,
                        release_lease: true,
                        acked_count: (cl.end_offset - cl.start_offset + 1) as i32,
                    };
                    let r = match e.serve(&Command::AckPositional(a), wall_us()) {
                        Served::Now(r) => r,
                        Served::Later(rx) => rx.blocking_recv().expect("ack answer"),
                        Served::NotMine => panic!(),
                    };
                    assert!(matches!(r, Reply::Done { .. }), "{r:?}");
                }
            }
        }));
    }
    // The apply thread: appends interleaved with checkpoints.
    let start = std::time::Instant::now();
    for i in 0..PER {
        for p in 0..PARTS {
            h.now = wall_us();
            h.push("q", &format!("p{p}"), &[&format!("m-{p}-{i}")]);
        }
        h.checkpoint();
    }
    loop {
        h.checkpoint();
        if seen.lock().unwrap().len() >= total {
            break;
        }
        assert!(
            start.elapsed() < std::time::Duration::from_secs(60),
            "stuck at {} of {total}",
            seen.lock().unwrap().len()
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    done.store(true, Ordering::Release);
    // Drain: consumers may be waiting on answers the checkpoints release.
    let drain_until = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while consumers.iter().any(|c| !c.is_finished()) && std::time::Instant::now() < drain_until {
        h.checkpoint();
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    for c in consumers {
        c.join().expect("consumer");
    }
    assert_eq!(seen.lock().unwrap().len(), total);
    // Every cursor is at its tail once the last checkpoint landed.
    h.checkpoint();
    for p in 0..PARTS {
        let pid = h.pid_of("q", &format!("p{p}"));
        assert_eq!(h.cursor(pid, "g").unwrap().committed, PER as i64, "p{p}");
    }
}

#[test]
fn a_committed_bundle_retried_under_its_id_gets_the_same_part() {
    let mut h = H::new("txn-retry");
    let pid = h.push("q", "p0", &["a"]);
    only(h.wildcard("q", "g", "w1"));
    let id = h.rid();
    let mut txn = h.txn(id);
    txn.acks
        .push(h.ack_target(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]));
    let part = h.e.txn_prepare(&txn, h.now).unwrap().unwrap();
    h.apply(&part.effects);
    h.e.txn_resolve(id, true);
    // The retry (the batcher answers it from its record): same part, and the
    // resolve(false) that follows changes nothing.
    let again = h.e.txn_prepare(&txn, h.now).unwrap().unwrap();
    assert_eq!(again, part);
    h.e.txn_resolve(id, false);
    assert_eq!(h.cursor(pid, "g").unwrap().committed, 0);
    // A different id acking the same message again is stale.
    let id2 = h.rid();
    let mut t2 = h.txn(id2);
    t2.acks
        .push(h.ack_target(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]));
    assert_eq!(
        h.e.txn_prepare(&t2, h.now).unwrap_err().code,
        "rejected_ack"
    );
}

#[test]
fn a_single_voter_serves_without_the_failover_pause() {
    let mut h = H::new("single-voter");
    h.push("q", "p0", &["a"]);
    h.e.on_step_down();
    h.e.set_leader_lease(Arc::new(|| Some(std::time::Duration::ZERO)));
    h.e.on_leader(5, u64::MAX);
    let c = h.pop_cmd("q", "g", "w1");
    // Answered through its checkpoint, not held for ~half a second.
    let start = std::time::Instant::now();
    let got = claims(&h.outcome(Command::PopWildcard(c)));
    assert_eq!(got.len(), 1);
    assert!(start.elapsed() < std::time::Duration::from_millis(400));
}

/// The engine times leases on its own clock: it only moves forward, and a new
/// term anchors it at or above the log's clock — a wall clock that jumps (or
/// strobes, as Jepsen's clock nemesis does) cannot expire a lease early.
#[test]
fn the_engine_clock_only_moves_forward_and_anchors_at_or_above_the_log() {
    let h = H::new("clock");
    let a = h.e.now_us();
    assert!(h.e.now_us() >= a);
    // The log's clock is a minute ahead of this wall clock: the clock follows.
    h.e.anchor_clock(a + 60_000_000);
    let b = h.e.now_us();
    assert!(b >= a + 60_000_000, "{b} vs {a}");
    // A later anchor with the wall clock behind never pulls it back.
    h.e.anchor_clock(0);
    assert!(h.e.now_us() >= b);
}

// ---------------------------------------------------------------------------
// Retry delay
// ---------------------------------------------------------------------------

/// A queue with `retry_delay` `ms` and `retry_limit` `limit`, and `txns`
/// pushed to its `p0` and leased to `w1` by group `g`.
fn leased_with_retry_delay(h: &mut H, ms: i32, limit: i32, txns: &[&str]) -> Pid {
    let mut cfg = qcfg();
    cfg.retry_delay = ms;
    cfg.retry_limit = limit;
    h.queue("q", cfg);
    let pid = h.push("q", "p0", txns);
    only(h.wildcard("q", "g", "w1"));
    pid
}

/// A `failed` ack that leaves retries holds its partition for the queue's
/// `retryDelay`, for that group: no pop takes it before the delay ends, a pop
/// that names the partition included, and then the failed message comes back
/// first. Up to 2.5.0 the option was stored and the message came back at once.
#[test]
fn a_failed_ack_holds_its_partition_for_the_retry_delay() {
    let mut h = H::new("retry-delay");
    let pid = leased_with_retry_delay(&mut h, 2_000, 3, &["a", "b"]);
    let r = h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Failed)]);
    assert!(r.lease_released);
    assert_eq!(r.batch_retry_count, 1);
    h.advance(1_999_000);
    assert!(h.wildcard("q", "g", "w2").is_empty(), "a pop of the queue");
    assert!(
        h.pinned("q", "p0", "g", "w2").is_empty(),
        "a pop of the partition"
    );
    // Another group reading the partition does not wait.
    let other = only(h.wildcard("q", "g2", "w3"));
    assert_eq!((other.start_offset, other.end_offset), (0, 1));
    h.advance(1_000);
    let c = only(h.wildcard("q", "g", "w2"));
    assert_eq!(
        (c.start_offset, c.end_offset),
        (0, 1),
        "the failed message first"
    );
}

#[test]
fn a_retry_delay_of_zero_redelivers_at_once() {
    let mut h = H::new("retry-delay-zero");
    let pid = leased_with_retry_delay(&mut h, 0, 3, &["a"]);
    h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Failed)]);
    only(h.pinned("q", "p0", "g", "w2"));
}

/// Only a `failed` ack that leaves retries waits: a `retry` ack redelivers at
/// once, and a `failed` that spends the budget dead-letters the message and
/// lets the rest of the partition go on at once.
#[test]
fn a_retry_ack_and_a_dead_letter_do_not_wait() {
    let mut h = H::new("retry-delay-retry");
    let pid = leased_with_retry_delay(&mut h, 60_000, 3, &["a"]);
    h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Retry)]);
    only(h.wildcard("q", "g", "w2"));

    let mut h = H::new("retry-delay-dlq");
    let pid = leased_with_retry_delay(&mut h, 60_000, 0, &["a", "b"]);
    let r = h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Failed)]);
    assert_eq!(r.dlq, 1);
    let c = only(h.wildcard("q", "g", "w2"));
    assert_eq!(
        (c.start_offset, c.end_offset),
        (1, 1),
        "the message after it"
    );
}

/// A `failed` ack inside a transaction holds the partition from the commit.
#[test]
fn a_failed_ack_in_a_transaction_holds_its_partition_too() {
    let mut h = H::new("retry-delay-txn");
    let pid = leased_with_retry_delay(&mut h, 2_000, 3, &["a"]);
    let id = h.rid();
    let mut txn = h.txn(id);
    txn.acks
        .push(h.ack_target(pid, "q", "g", "w1", &[("a", AckStatus::Failed)]));
    let part =
        h.e.txn_prepare(&txn, h.now)
            .expect("prepare")
            .expect("a part");
    h.apply(&part.effects);
    h.e.txn_resolve(id, true);
    assert!(h.wildcard("q", "g", "w2").is_empty());
    assert!(h.pinned("q", "p0", "g", "w2").is_empty());
    h.advance(2_000_000);
    only(h.wildcard("q", "g", "w2"));
}

/// A pop parked on a held partition is answered when the hold ends, with no
/// push or other pop to wake it.
#[test]
fn a_parked_pop_is_answered_when_the_retry_delay_ends() {
    let mut h = H::new("retry-delay-park");
    h.now = wall_us();
    let pid = leased_with_retry_delay(&mut h, 300, 3, &["a"]);
    h.now = wall_us();
    h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Failed)]);
    let start = std::time::Instant::now();
    let mut c = h.pop_cmd("q", "g", "w2");
    c.wait = true;
    c.deadline_us = wall_us() + 10_000_000;
    h.now = wall_us();
    let mut rx = h.later(Command::PopWildcard(c));
    for _ in 0..5000 {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            let took = start.elapsed();
            match r {
                Reply::Done {
                    outcome: Outcome::Pop(p),
                    ..
                } => assert_eq!(p.claims.len(), 1, "the failed message"),
                other => panic!("{other:?}"),
            }
            assert!(
                took >= std::time::Duration::from_millis(250),
                "answered after {took:?}, inside the delay"
            );
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("the parked pop never woke");
}

/// The hold lives in the leader's memory: a new leader redelivers at once.
#[test]
fn a_new_leader_redelivers_a_held_message_at_once() {
    let mut h = H::new("retry-delay-failover");
    let pid = leased_with_retry_delay(&mut h, 60_000, 3, &["a"]);
    h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Failed)]);
    assert!(h.wildcard("q", "g", "w2").is_empty());
    h.failover();
    only(h.wildcard("q", "g", "w2"));
}

/// Serve `c` as a long poll (parked: nothing is claimable yet), run `then`
/// (a push, say), and wait on the wall clock for its answer: the claims and
/// how long after `then` they came, `None` when nothing came in `wait_ms`.
fn parked_answer(
    h: &mut H,
    mut c: PopCommand,
    wait_ms: u64,
    then: impl FnOnce(&mut H),
) -> Option<(Vec<PopClaim>, std::time::Duration)> {
    c.wait = true;
    c.deadline_us = wall_us() + 10_000_000;
    h.now = wall_us();
    let cmd = if c.partition.is_some() {
        Command::PopPinned(c)
    } else {
        Command::PopWildcard(c)
    };
    let mut rx = h.later(cmd);
    let start = std::time::Instant::now();
    then(h);
    while start.elapsed() < std::time::Duration::from_millis(wait_ms) {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            match r {
                Reply::Done {
                    outcome: Outcome::Pop(p),
                    ..
                } => return Some((p.claims, start.elapsed())),
                other => panic!("{other:?}"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    None
}

/// The book's case (2026-10-23, 2.6.0): two messages popped in one batch BY
/// PARTITION NAME, the first acked `completed` and the second `failed` in one
/// ack, then a long poll of the partition by name made while the hold runs.
/// It is answered with the failed message when the retryDelay ends, not at
/// its deadline. A pinned claim leaves the part in the group's ready list
/// (only a wildcard walk takes it out), and the timer that ends the hold
/// found it "already ready" and woke nobody. Every pairing of a pinned or
/// wildcard first pop with a pinned or wildcard long poll.
#[test]
fn a_parked_pop_is_answered_when_the_retry_delay_ends_after_a_pinned_claim() {
    for (first_pinned, wait_pinned) in [(true, true), (true, false), (false, true), (false, false)]
    {
        let case = format!("first pinned={first_pinned}, long poll pinned={wait_pinned}");
        let mut h = H::new("retry-delay-park-pinned");
        let mut cfg = qcfg();
        cfg.retry_delay = 300;
        cfg.retry_limit = 3;
        h.queue("q", cfg);
        h.now = wall_us();
        let pid = h.push("q", "p0", &["a", "b"]);
        let first = if first_pinned {
            h.pinned("q", "p0", "g", "w1")
        } else {
            h.wildcard("q", "g", "w1")
        };
        let first = only(first);
        assert_eq!((first.start_offset, first.end_offset), (0, 1), "{case}");
        h.now = wall_us();
        let r = h.ack(
            pid,
            "q",
            "g",
            "w1",
            &[("a", AckStatus::Ok), ("b", AckStatus::Failed)],
        );
        assert!(r.lease_released, "{case}");
        let mut c = h.pop_cmd("q", "g", "w2");
        if wait_pinned {
            c.partition = Some("p0".to_string());
        }
        let Some((claims, took)) = parked_answer(&mut h, c, 3_000, |_| {}) else {
            panic!("{case}: the parked pop was not answered when the delay ended");
        };
        let c = only(claims);
        assert_eq!(
            (c.start_offset, c.end_offset),
            (1, 1),
            "{case}: the failed message"
        );
        assert!(
            took >= std::time::Duration::from_millis(250),
            "{case}: answered after {took:?}, inside the delay"
        );
    }
}

/// A control for the case above, without a hold: after a pinned claim and
/// its ack, a pinned long poll is answered by the next push.
#[test]
fn a_parked_pinned_pop_is_answered_by_a_push_after_a_pinned_claim() {
    let mut h = H::new("pinned-park-push");
    let pid = h.push("q", "p0", &["a"]);
    only(h.pinned("q", "p0", "g", "w1"));
    h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]);
    let mut c = h.pop_cmd("q", "g", "w2");
    c.partition = Some("p0".to_string());
    c.wait = true;
    c.deadline_us = wall_us() + 10_000_000;
    h.now = wall_us();
    let mut rx = h.later(Command::PopPinned(c));
    h.push("q", "p0", &["b"]);
    for _ in 0..3000 {
        h.checkpoint();
        if let Ok(r) = rx.try_recv() {
            match r {
                Reply::Done {
                    outcome: Outcome::Pop(p),
                    ..
                } => {
                    let c = only(p.claims);
                    assert_eq!((c.start_offset, c.end_offset), (1, 1));
                    return;
                }
                other => panic!("{other:?}"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("the push did not wake the parked pinned pop");
}

/// `delayedProcessing` and `windowBuffer` hold a partition just written the
/// same way (a timer, then [`super::pop::arm`]): a long poll parked before the
/// push is answered when the hold ends, after a claim of the partition by
/// name too (the part then still sits in the ready list).
#[test]
fn a_parked_pop_is_answered_when_a_delay_or_a_window_ends() {
    for (delay, window) in [(1, 0), (0, 1)] {
        for (first_pinned, wait_pinned) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            let case = format!(
                "delay {delay} s, window {window} s, first pinned={first_pinned}, long poll pinned={wait_pinned}"
            );
            let mut h = H::new("hold-park");
            let mut cfg = qcfg();
            cfg.delayed_processing = delay;
            cfg.window_buffer = window;
            h.queue("q", cfg);
            // An old message, consumed: the partition exists and is caught up.
            h.now = wall_us();
            let pid = h.push_at("q", "p0", &["a"], wall_us() - 5_000_000);
            if first_pinned {
                only(h.pinned("q", "p0", "g", "w1"));
            } else {
                only(h.wildcard("q", "g", "w1"));
            }
            h.ack(pid, "q", "g", "w1", &[("a", AckStatus::Ok)]);
            let mut c = h.pop_cmd("q", "g", "w2");
            if wait_pinned {
                c.partition = Some("p0".to_string());
            }
            let answer = parked_answer(&mut h, c, 4_000, |h| {
                h.now = wall_us();
                h.push("q", "p0", &["b"]);
            });
            let Some((claims, took)) = answer else {
                panic!("{case}: the parked pop was not answered when the hold ended");
            };
            let c = only(claims);
            assert_eq!((c.start_offset, c.end_offset), (1, 1), "{case}");
            assert!(
                took >= std::time::Duration::from_millis(900),
                "{case}: answered after {took:?}, inside the hold"
            );
        }
    }
}
