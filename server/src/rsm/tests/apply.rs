//! The apply thread against a real store (WP-1.4). The entries go straight to
//! apply, with their payloads still in them: the log writer in front of it, and
//! the payloads' way back out of the queue logs, are `qlog_wal`'s, `qlog_read`'s
//! and `replicator`'s.
//!
//! Everything here opens a throwaway data directory under the system temp
//! directory and removes it on the way out ([`Node`]). Nothing writes into the
//! repository, every file the tests make is a few kilobytes, and no test
//! leaves a process behind.
//!
//! The three properties the work package owes are:
//!
//! - **I2** — [`two_nodes_with_different_hash_seeds_reach_the_same_digest`]:
//!   the same entries against two fresh states give byte-equal digests of
//!   every replicated keyspace, in key order.
//! - **idempotence** — [`re_applying_from_the_durable_index_changes_nothing`]:
//!   the in-process half of §11.5's repair path (the `kill -9` half is
//!   `apply_crash.rs`).
//! - **counters** — [`counters_equal_a_recount`]: every counter §6.4 maintains
//!   is recomputed from the rows and compared.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::rsm::apply::{
    state_digest, Applied, Applier, ApplyConfig, ApplyError, Committed, Notify, StateDigest,
};
use crate::rsm::consume::Engine;
use crate::rsm::dedup;
use crate::rsm::effect::{
    CursorRow, Effect, GarbageScope, GroupMeta, Pid, QueueConfig, SubscriptionMode,
};
use crate::rsm::entry::{CommandRecord, Entry, Outcome, RequestId};
use crate::rsm::qlog::record::retained_len;
use crate::rsm::qlog::set::{EntryLayout, QLogSet};
use crate::rsm::qlog::QLogOptions;
use crate::rsm::replicator::local::{ElideGate, GroupBody, GroupItem, QlogWrite};
use crate::rsm::store::keys::{self, Counter};
use crate::rsm::store::{HeedStore, Keyspace, Reads, Store, StoreOpts, TypedReads, Writes};

// ---------------------------------------------------------------------------
// A throwaway node
// ---------------------------------------------------------------------------

static SEQ: AtomicU64 = AtomicU64::new(0);

/// A data directory that removes itself, in the §11.1 shape (`store/`, …).
pub struct Node {
    dir: PathBuf,
    store: Option<std::sync::Arc<HeedStore>>,
    /// Set by [`Node::keep`]: the directory outlives this handle, because
    /// another one is going to reopen it.
    keep: bool,
}

impl Node {
    pub fn new(tag: &str) -> Node {
        let dir = std::env::temp_dir().join(format!(
            "queen-rsm-apply-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Node::at(dir)
    }

    /// Open (or reopen) a node at a given path: what recovery does (§11.5).
    pub fn at(dir: PathBuf) -> Node {
        let store = HeedStore::open(&dir.join("store"), &store_opts()).expect("open store");
        Node {
            dir,
            store: Some(std::sync::Arc::new(store)),
            keep: false,
        }
    }

    /// Do not remove the directory when this handle goes: the test reopens it.
    pub fn keep(&mut self) {
        self.keep = true;
    }

    pub fn store(&self) -> &HeedStore {
        self.store.as_deref().expect("store is open")
    }

    /// The store as the batcher's planning step takes it.
    pub fn store_arc(&self) -> &std::sync::Arc<HeedStore> {
        self.store.as_ref().expect("store is open")
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// Close the environment without deleting the directory, so the same path
    /// can be reopened in this process (heed refuses a second open).
    pub fn close(&mut self) {
        if let Some(s) = self.store.take() {
            std::sync::Arc::try_unwrap(s)
                .unwrap_or_else(|_| panic!("the store is still shared at close"))
                .close();
        }
    }

    pub fn digest(&self) -> StateDigest {
        self.store()
            .read(|r| Ok(state_digest(r).expect("digest")))
            .expect("read")
    }
}

/// A throwaway directory path that survives `Node::close`, for the tests that
/// reopen one.
pub fn tmp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-apply-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// The applier of a node, with this file's options.
pub fn open_at(node: &Node) -> (Applier<'_, HeedStore>, crate::rsm::apply::Recovered) {
    Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open")
}

/// The log writer in front of a node's applier, as a replicator runs the two:
/// an entry's payloads and its entry record go to the queue logs, and apply
/// gets the entry without its payloads.
pub struct LogWriter(QlogWrite);

impl LogWriter {
    /// Open the queue logs of the node at `dir`, with files of 8 KiB.
    pub fn open(dir: &Path) -> LogWriter {
        let mut set = QLogSet::new(dir.join("qlog"), QLogOptions::testing(8 << 10));
        set.reopen_all().expect("open the queue logs");
        LogWriter(QlogWrite {
            set,
            pid_qid: HashMap::new(),
            lookup: Arc::new(|_| Ok(None)),
            layout: EntryLayout::Copies,
            elide: ElideGate::never(),
            warm: crate::rsm::replicator::local::QlogWarm::none(),
        })
    }

    /// Write one entry. What comes back is what apply takes.
    pub fn write(&mut self, c: &Committed) -> Committed {
        let mut group = [GroupItem {
            seq: c.index,
            term: c.term,
            body: GroupBody::Entry {
                entry: c.entry.clone(),
                pre: Vec::new(),
                z: None,
                pf: None,
            },
        }];
        self.0.write_group(&mut group).expect("write the group");
        let [GroupItem {
            body: GroupBody::Entry { entry, .. },
            ..
        }] = group
        else {
            unreachable!("the group holds the entry it was given")
        };
        Committed {
            index: c.index,
            term: c.term,
            entry,
        }
    }

    pub fn set(&self) -> &QLogSet {
        &self.0.set
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.close();
        if !self.keep {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

pub fn store_opts() -> StoreOpts {
    StoreOpts {
        // A small map keeps the sparse file small on a laptop.
        map_bytes: Some(256 << 20),
        ..Default::default()
    }
}

pub fn cfg() -> ApplyConfig {
    ApplyConfig {
        store_commit_ms: 4,
        store_commit_entries: 256,
        durable_every_ms: 1000,
        durable_phase_ms: None,
        idle_tick_ms: 2,
        // One shard (the one-thread path) unless `QUEEN_TEST_APPLY_SHARDS`
        // asks for more — then every entry, however small, runs its pid-keyed
        // effects on the shards, so the whole suite checks the sharded path.
        apply_shards: test_shards(),
        apply_shard_min: 1,
        apply_warm_threads: 0,
        traces: crate::rsm::traces::TraceOpts::default(),
    }
}

/// The shard count the shared test config runs at: `QUEEN_TEST_APPLY_SHARDS`,
/// 1 when unset. A crash test's child inherits it with the environment.
pub fn test_shards() -> usize {
    std::env::var("QUEEN_TEST_APPLY_SHARDS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1)
}

// ---------------------------------------------------------------------------
// A notifier that records
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct Recorder {
    pub applied: Mutex<Vec<(u64, u64, usize)>>,
    pub wakes: Mutex<Vec<(String, String, Option<String>)>>,
    pub durable: Mutex<Vec<u64>>,
}

impl Notify for Recorder {
    fn applied(&self, index: u64, term: u64, commands: &[crate::rsm::entry::CommandRecord]) {
        self.applied
            .lock()
            .expect("recorder")
            .push((index, term, commands.len()));
    }

    fn wake(&self, tenant: &str, queue: &str, group: Option<&str>) {
        self.wakes.lock().expect("recorder").push((
            tenant.to_string(),
            queue.to_string(),
            group.map(str::to_string),
        ));
    }

    fn durable(&self, index: u64) {
        self.durable.lock().expect("recorder").push(index);
    }
}

// ---------------------------------------------------------------------------
// Building entries
// ---------------------------------------------------------------------------

pub const TENANT: &str = "t1";
pub const QUEUE: &str = "orders";

pub fn request_id(n: u64) -> RequestId {
    let mut id = [0u8; 16];
    id[0..8].copy_from_slice(&n.to_be_bytes());
    id[8] = 0xA5;
    id
}

pub fn uuid(n: u64) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[0..8].copy_from_slice(&n.to_le_bytes());
    id[15] = 7;
    id
}

pub fn queue_config(created_at_us: i64) -> QueueConfig {
    QueueConfig {
        id: uuid(1),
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
        dedup_window_seconds: 3600,
        retention_sink_hold: String::new(),
        retention_sink_hold_max_seconds: 0,
        created_at_us,
        route: None,
    }
}

pub fn group_meta(n: u64, created_at_us: i64) -> GroupMeta {
    GroupMeta {
        id: uuid(100 + n),
        partition_name: String::new(),
        namespace: String::new(),
        task: String::new(),
        mode: SubscriptionMode::New,
        subscription_timestamp_us: 0,
        conflation: false,
        seeded: false,
        registered_at_us: created_at_us,
    }
}

pub fn hashes(seed: u64, count: u32) -> Vec<u8> {
    let mut v = Vec::with_capacity(count as usize * 16);
    for i in 0..count as u64 {
        let h = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(i);
        v.extend_from_slice(&h.to_le_bytes());
        v.extend_from_slice(&(!h).to_le_bytes());
    }
    v
}

pub fn hash_at(seed: u64, i: u64) -> [u8; 16] {
    let h = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(i);
    let mut out = [0u8; 16];
    out[0..8].copy_from_slice(&h.to_le_bytes());
    out[8..16].copy_from_slice(&(!h).to_le_bytes());
    out
}

pub fn fresh_cursor(committed: i64, created_at_us: i64) -> CursorRow {
    CursorRow {
        committed,
        batch_end: None,
        worker: None,
        lease_expires_at_us: None,
        lease_acquired_at_us: None,
        batch_retry_count: 0,
        attempt_offset: None,
        attempt_count: 0,
        total_consumed: 0,
        lease_conflated: false,
        delivered: Vec::new(),
        created_at_us,
        metadata: String::new(),
        released: None,
    }
}

/// One entry per call, with its request ids drawn from a counter.
pub struct Build {
    pub now_us: i64,
    pub pid_base: u64,
    pub kv_base: u64,
    ids: u64,
    entry: Entry,
}

impl Build {
    pub fn new(now_us: i64, pid_base: u64, ids_from: u64) -> Build {
        Build {
            now_us,
            pid_base,
            kv_base: 1,
            ids: ids_from,
            entry: Entry::new(now_us, pid_base, 1),
        }
    }

    pub fn cmd(mut self, effects: Vec<Effect>) -> Build {
        self.ids += 1;
        let id = request_id(self.ids);
        self.entry
            .add_command(id, Outcome::Empty, effects)
            .expect("add command");
        self
    }

    pub fn at(self, index: u64, term: u64) -> Committed {
        Committed {
            index,
            term,
            entry: self.entry.into(),
        }
    }
}

/// Gives apply the consumption engine, as a running node does. With it comes
/// the group's list of namespaces that are not active: apply judges each effect
/// by it, and knows by it the messages that a move brings.
pub struct Tells(pub Arc<Engine>);

impl Notify for Tells {
    fn applied(&self, _: u64, _: u64, _: &[CommandRecord]) {}
    fn wake(&self, _: &str, _: &str, _: Option<&str>) {}
    fn durable(&self, _: u64) {}
    fn engine(&self) -> Option<Arc<Engine>> {
        Some(self.0.clone())
    }
}

/// A new node, set up by `seed`, that has applied `entries`. When a node
/// commits is its own affair: this one does after entry `i` where bit `i` of
/// `commits` is set, and after the last.
pub fn node_after(seed: &dyn Fn(&Node), entries: &[Committed], commits: u64) -> Node {
    let node = Node::new("commits");
    seed(&node);
    {
        let tells = Arc::new(Tells(Engine::new(node.store_arc().clone())));
        let (mut a, _) = Applier::open(node.store(), node.path(), cfg(), tells).expect("open");
        for (i, entry) in entries.iter().enumerate() {
            a.apply(entry).expect("apply");
            if commits >> i & 1 == 1 {
                a.commit().expect("commit");
            }
        }
        a.commit().expect("commit");
    }
    node
}

/// Commits for [`node_after`]: after no entry of `n` but the last, after one
/// alone, after each but one, and after each.
pub fn choices_of_commits(n: usize) -> impl Iterator<Item = u64> {
    let one = (0..n).flat_map(|i| [1 << i, !(1 << i)]);
    [0, !0].into_iter().chain(one)
}

// ---------------------------------------------------------------------------
// A reproducible workload (shared with apply_crash.rs)
// ---------------------------------------------------------------------------

/// The entry generator both the in-process tests and the crash test use.
///
/// It is a plain LCG over a state it keeps itself, so the SAME seed gives the
/// same entries in a parent and in a child process. Nothing here reads a
/// clock: entry `n` is stamped `BASE_US + n × 1000`, which is what makes two
/// runs comparable at all.
pub struct Workload {
    rng: u64,
    ids: u64,
    n: u64,
    next_pid: u64,
    dlq_seq: u64,
    parts: Vec<Part>,
    groups: Vec<String>,
    seeded: bool,
}

#[derive(Clone, Debug)]
struct Part {
    pid: Pid,
    bucket: u16,
    last_offset: i64,
    log_start: u64,
    txns_start: u64,
    committed: BTreeMap<String, i64>,
    dlq: Vec<[u8; 16]>,
}

pub const BASE_US: i64 = 1_800_000_000_000_000;

impl Workload {
    pub fn new(seed: u64) -> Workload {
        Workload {
            rng: seed | 1,
            ids: 0,
            n: 0,
            next_pid: 1,
            dlq_seq: 0,
            parts: Vec::new(),
            groups: vec!["g1".to_string(), "g2".to_string()],
            seeded: false,
        }
    }

    fn roll(&mut self) -> u64 {
        self.rng = self
            .rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.rng >> 17
    }

    /// The next entry, at index `n + 1`.
    pub fn next(&mut self) -> Committed {
        self.n += 1;
        let now_us = BASE_US + self.n as i64 * 1_000;
        let index = self.n;
        let mut b = Build::new(now_us, self.next_pid, self.ids);
        if !self.seeded {
            self.seeded = true;
            let mut effects = vec![Effect::QueueUpsert {
                tenant: TENANT.to_string(),
                queue: QUEUE.to_string(),
                cfg: queue_config(now_us),
            }];
            for (i, g) in self.groups.clone().iter().enumerate() {
                effects.push(Effect::GroupUpsert {
                    tenant: TENANT.to_string(),
                    queue: QUEUE.to_string(),
                    group: g.clone(),
                    meta: group_meta(i as u64, now_us),
                });
            }
            for i in 0..4u64 {
                let pid = self.next_pid + i;
                effects.push(Effect::PartitionCreate {
                    pid,
                    uuid: uuid(pid),
                    tenant: TENANT.to_string(),
                    queue: QUEUE.to_string(),
                    partition: format!("p{i}"),
                    created_at_us: now_us,
                });
                self.parts.push(Part {
                    pid,
                    bucket: (pid % 8) as u16,
                    last_offset: -1,
                    log_start: 0,
                    txns_start: 0,
                    committed: BTreeMap::new(),
                    dlq: Vec::new(),
                });
            }
            self.next_pid += 4;
            b = b.cmd(effects);
            self.ids = b.ids;
            return b.at(index, 1);
        }

        let commands = 1 + (self.roll() % 3) as usize;
        for _ in 0..commands {
            let which = self.roll() % 10;
            let pi = (self.roll() % self.parts.len() as u64) as usize;
            let effects = match which {
                0..=5 => self.an_append(pi, now_us),
                6 | 7 => self.a_cursor(pi, now_us),
                8 => self.a_dead_letter(pi, now_us),
                _ => self.a_watermark(pi),
            };
            if !effects.is_empty() {
                b = b.cmd(effects);
            }
        }
        if b.entry.commands.is_empty() {
            b = b.cmd(vec![Effect::Noop]);
        }
        self.ids = b.ids;
        b.at(index, 1)
    }

    fn an_append(&mut self, pi: usize, now_us: i64) -> Vec<Effect> {
        let count = 1 + (self.roll() % 4) as u32;
        let seed = self.roll();
        let p = &mut self.parts[pi];
        let base = (p.last_offset + 1) as u64;
        p.last_offset += count as i64;
        Vec::from([Effect::Append {
            pid: p.pid,
            bucket: p.bucket,
            base_offset: base,
            count,
            created_at_us: now_us,
            hashes: hashes(seed, count),
            blob: vec![0xAB; 24 * count as usize],
        }])
    }

    fn a_cursor(&mut self, pi: usize, now_us: i64) -> Vec<Effect> {
        let gi = (self.roll() % self.groups.len() as u64) as usize;
        let group = self.groups[gi].clone();
        let leased = self.roll().is_multiple_of(2);
        let step = 1 + (self.roll() % 3) as i64;
        let p = &mut self.parts[pi];
        if p.last_offset < 0 {
            return Vec::new();
        }
        let cur = *p.committed.get(&group).unwrap_or(&-1);
        let next = (cur + step).min(p.last_offset);
        p.committed.insert(group.clone(), next);
        let mut row = fresh_cursor(next, now_us);
        if leased {
            row.worker = Some(format!("w{gi}"));
            row.lease_expires_at_us = Some(now_us + 30_000_000);
            row.lease_acquired_at_us = Some(now_us);
            row.batch_end = Some(p.last_offset as u64);
        }
        row.total_consumed = (next + 1).max(0) as u64;
        Vec::from([Effect::CursorSet {
            pid: p.pid,
            group,
            row,
        }])
    }

    fn a_dead_letter(&mut self, pi: usize, now_us: i64) -> Vec<Effect> {
        let r = self.roll();
        self.dlq_seq += 1;
        // A dead letter's id is minted once per dead letter, and the row is
        // keyed by it: two of them sharing an id is a planner bug, not a case
        // to generate.
        let seq = self.dlq_seq;
        let p = &mut self.parts[pi];
        if p.last_offset < 0 {
            return Vec::new();
        }
        if !p.dlq.is_empty() && r.is_multiple_of(3) {
            let id = p.dlq.remove(0);
            return Vec::from([Effect::DlqDelete {
                dlq_id: id,
                tenant: TENANT.to_string(),
                queue: QUEUE.to_string(),
            }]);
        }
        let id = uuid(9_000_000 + seq);
        p.dlq.push(id);
        let offset = r as i64 % (p.last_offset + 1);
        Vec::from([Effect::DlqInsert {
            dlq_id: id,
            tenant: TENANT.to_string(),
            queue: QUEUE.to_string(),
            pid: p.pid,
            group: "g1".to_string(),
            offset,
            message_id: Some(uuid(r)),
            txn: format!("txn-{r}"),
            payload: b"{\"x\":1}".to_vec(),
            error: "boom".to_string(),
            retry_count: 3,
            failed_at_us: now_us,
            headers: Vec::new(),
        }])
    }

    fn a_watermark(&mut self, pi: usize) -> Vec<Effect> {
        let step = 1 + (self.roll() % 3);
        let p = &mut self.parts[pi];
        if p.last_offset < 0 {
            return Vec::new();
        }
        let ceiling = (p.last_offset + 1) as u64;
        let log_start = (p.log_start + step).min(ceiling);
        let txns_start = (p.txns_start + step / 2).min(log_start);
        if log_start == p.log_start && txns_start == p.txns_start {
            return Vec::new();
        }
        p.log_start = log_start;
        p.txns_start = txns_start;
        Vec::from([Effect::Watermark {
            pid: p.pid,
            log_start,
            txns_start,
            rows: None,
        }])
    }
}

/// Apply `count` entries of a workload to a node, with a durable point every
/// `durable_every` entries, and return the digest of its replicated state.
pub fn run_workload(node: &Node, seed: u64, count: u64, durable_every: u64) -> StateDigest {
    let mut w = Workload::new(seed);
    {
        let (mut a, _rec) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        for n in 1..=count {
            let c = w.next();
            a.apply(&c).expect("apply");
            if durable_every > 0 && n % durable_every == 0 {
                a.durable_point().expect("durable point");
            }
        }
        settle(&mut a);
    }
    node.digest()
}

/// The bytes the appends of `pid` at or above offset `from` retain, summed from
/// the length each one's `txns` row carries (B07).
fn retained_from<R: Reads + ?Sized>(
    r: &R,
    pid: Pid,
    from: u64,
) -> Result<i64, crate::rsm::store::StoreError> {
    let mut sum = 0i64;
    r.scan_raw(
        Keyspace::Txns,
        &keys::txns(pid, from),
        &keys::txns_prefix(pid),
        usize::MAX,
        &mut |_k, v| {
            sum += dedup::TxnsRow::retained_len_of(v).expect("a row with its length") as i64;
            true
        },
    )?;
    Ok(sum)
}

/// Bring a node to rest: everything applied is durable.
pub fn settle<S: Store>(a: &mut Applier<'_, S>) {
    a.durable_point().expect("durable point");
}

/// PERF-D laptop smoke: store puts per append and apply time under the A20k and
/// C1000 shapes. Prints the numbers PERF-D reports; run with:
///   cargo test -p queen-engine --lib rsm::tests::apply::perf_d_store_ops_per_append \
///     -- --ignored --nocapture
#[test]
#[ignore = "measurement, not a gate; run with --ignored --nocapture"]
fn perf_d_store_ops_per_append() {
    // One shape: `parts` partitions, `batch` messages per append, `groups`
    // subscribed groups. Returns (puts/append, ns/append) over `windows` × 256
    // append entries applied after setup, committing every 256 (the shipped
    // store-commit cadence), so the counter flush at each commit is amortised in.
    fn run(parts: u64, batch: u32, groups: u64, windows: u64) -> (f64, f64) {
        let node = Node::new("perfd");
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        let mut now = BASE_US;
        let mut ids = 0u64;

        // Setup: one entry creates the queue, the groups and every partition.
        let mut effects = vec![Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            cfg: queue_config(now),
        }];
        for g in 0..groups {
            effects.push(Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: format!("g{g}"),
                meta: group_meta(g, now),
            });
        }
        for p in 0..parts {
            effects.push(Effect::PartitionCreate {
                pid: 1 + p,
                uuid: uuid(1 + p),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: format!("p{p}"),
                created_at_us: now,
            });
        }
        let setup = {
            let b = Build::new(now, 1, ids).cmd(effects);
            ids += 1;
            b.at(1, 1)
        };
        a.apply(&setup).expect("setup");
        a.commit().expect("commit setup");

        let pid_base = 1 + parts;
        let mut last_off = vec![-1i64; parts as usize];
        let mut k = 0u64;
        let mut idx = 1u64;

        let puts0 = crate::rsm::store::StoreMetrics::get(&node.store().metrics().rows_put);
        let t0 = std::time::Instant::now();
        for _ in 0..windows {
            for _ in 0..256 {
                now += 1000;
                idx += 1;
                ids += 1;
                let pi = (k % parts) as usize;
                let base = (last_off[pi] + 1) as u64;
                last_off[pi] += batch as i64;
                let app = Effect::Append {
                    pid: 1 + pi as u64,
                    bucket: (pi % 8) as u16,
                    base_offset: base,
                    count: batch,
                    created_at_us: now,
                    hashes: hashes(k, batch),
                    blob: vec![0xAB; 24 * batch as usize],
                };
                let c = Build::new(now, pid_base, ids).cmd(vec![app]).at(idx, 1);
                a.apply(&c).expect("append");
                k += 1;
            }
            a.commit().expect("commit window");
        }
        let dt = t0.elapsed();
        let puts1 = crate::rsm::store::StoreMetrics::get(&node.store().metrics().rows_put);
        let puts_per = (puts1 - puts0) as f64 / k as f64;
        let ns_per = dt.as_nanos() as f64 / k as f64;
        (puts_per, ns_per)
    }

    for (name, parts, batch, groups, windows) in [
        ("A20k", 100u64, 10u32, 1u64, 40u64),
        ("C1000", 1000, 1, 1, 40),
    ] {
        let (puts, ns) = run(parts, batch, groups, windows);
        println!(
            "{name} ({parts} parts, batch {batch}, {groups} grp): \
             puts/append={puts:.2} | ns/append={ns:.0}"
        );
    }
}

/// I2 for PERF-D: the committed replicated state after the same entries, and at
/// every entry boundary, must be identical whatever the store-commit cadence —
/// the batched counters must fold to a cadence-free result. Run at commit
/// cadences of 1, 3 and 1000 entries and compare the digest snapshot taken at
/// every boundary (a boundary forces a commit and reads committed state).
#[test]
fn batched_counters_are_independent_of_the_commit_cadence() {
    let m = 90u64;
    let mut w = Workload::new(0x1D2);
    let entries: Vec<Committed> = (0..m).map(|_| w.next()).collect();
    let cfg = cfg();

    let snapshots = |cadence: usize| -> Vec<u128> {
        let node = Node::new("cad");
        let mut digests = Vec::new();
        {
            let (mut a, _) = Applier::open(
                node.store(),
                node.path(),
                cfg,
                Arc::new(crate::rsm::apply::NoNotify),
            )
            .expect("open");
            for (i, c) in entries.iter().enumerate() {
                a.apply(c).expect("apply");
                if (i + 1) % cadence == 0 {
                    a.commit().expect("commit");
                }
                if (i + 1) % 10 == 0 {
                    // The observation boundary: commit whatever is open and read
                    // the committed state. The result must not depend on the
                    // intermediate cadence.
                    a.commit().expect("commit");
                    digests.push(
                        node.store()
                            .read(|r| Ok(state_digest(r).expect("digest").whole))
                            .expect("read"),
                    );
                }
            }
        }
        digests
    };

    let d1 = snapshots(1);
    let d3 = snapshots(3);
    let d1000 = snapshots(1000);
    assert_eq!(d1, d3, "cadence 1 vs 3 diverged");
    assert_eq!(d1, d1000, "cadence 1 vs 1000 diverged");
}

#[test]
fn batched_counters_survive_a_crash_at_a_non_durable_commit() {
    crash_at_non_durable_commit();
}

/// The `replicator_crash` shape in process: apply a prefix with periodic
/// NON-DURABLE commits (no durable point, so `durable_index` stays 0), then a
/// tail with no commit, then drop the applier — the open transaction AND the
/// per-transaction counter overlay go with it. Reopen at the committed prefix
/// and replay the whole stream (the prefix is skipped), then settle. The state
/// must equal a clean run of the same stream (PERF-D: the overlay is
/// transparent across a crash at a non-durable commit).
fn crash_at_non_durable_commit() {
    let cfg = cfg();
    let m = 60u64;
    let mut w = Workload::new(0xC0FFEE);
    let entries: Vec<Committed> = (0..m).map(|_| w.next()).collect();

    let clean = Node::new("ctr-crash-ref");
    {
        let (mut a, _) = Applier::open(
            clean.store(),
            clean.path(),
            cfg,
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        for (i, c) in entries.iter().enumerate() {
            a.apply(c).expect("apply");
            if i % 5 == 4 {
                a.commit().expect("commit");
            }
        }
        settle(&mut a);
    }
    let want = clean.digest();

    let dir = tmp_dir("ctr-crash");
    let mut node = Node::at(dir.clone());
    {
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg,
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        for (i, c) in entries.iter().take(20).enumerate() {
            a.apply(c).expect("apply");
            if i % 5 == 4 {
                a.commit().expect("commit"); // non-durable
            }
        }
        // A tail with no commit, then the applier (and the overlay) is dropped.
        for c in entries.iter().take(40).skip(20) {
            a.apply(c).expect("apply");
        }
        assert_eq!(a.durable_index(), 0, "no durable point in the prefix");
    }
    // The crash: the process dies, so every RAM table is gone and only the
    // LMDB checkpoint survives (Phase C: no plain commit persists anything).
    node.close();
    let node = Node::at(dir);
    {
        let (mut a, rec) = Applier::open(
            node.store(),
            node.path(),
            cfg,
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        assert!(
            rec.applied_index == rec.durable_index && rec.durable_index == 0,
            "Phase C reopens EXACTLY at the durable checkpoint, got applied {} durable {}",
            rec.applied_index,
            rec.durable_index
        );
        for c in &entries {
            a.apply(c).expect("apply"); // everything replays from the checkpoint
        }
        settle(&mut a);
    }
    let got = node.digest();
    assert_eq!(
        got.whole,
        want.whole,
        "state diverged across the crash, first at {:?}",
        got.first_difference(&want),
    );
}

// ---------------------------------------------------------------------------
// The gates on an entry
// ---------------------------------------------------------------------------

#[test]
fn an_entry_at_or_below_the_applied_index_is_skipped() {
    let node = Node::new("skip");
    let (mut a, rec) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    assert_eq!(rec.applied_index, 0);
    assert_eq!(rec.replay_after, 0);

    let c = Build::new(BASE_US, 1, 0)
        .cmd(vec![Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            cfg: queue_config(BASE_US),
        }])
        .at(1, 1);
    assert!(matches!(
        a.apply(&c).expect("apply"),
        Applied::Executed { .. }
    ));
    // The same entry again: already in state, so it is a no-op. This one guard
    // is the whole of apply's idempotence (§11.5's repair replays from the
    // durable index, which is at or below the applied one).
    assert_eq!(a.apply(&c).expect("re-apply"), Applied::Skipped);
    assert_eq!(a.applied_index(), 1);
    assert_eq!(a.stats().skipped, 1);
}

#[test]
fn a_hole_in_the_log_is_refused() {
    let node = Node::new("gap");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    let c = Build::new(BASE_US, 1, 0).cmd(vec![Effect::Noop]).at(3, 1);
    match a.apply(&c) {
        Err(ApplyError::Gap { expected, got }) => {
            assert_eq!((expected, got), (1, 3));
        }
        other => panic!("expected a refused hole, got {other:?}"),
    }
}

#[test]
fn the_planner_assigned_bases_are_asserted_against_meta() {
    // I18. The header exists to make this checkable and nothing else checks
    // it: two `PartitionCreate`s carrying one pid make both partitions one
    // partition on every node at once.
    let node = Node::new("bases");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");

    let mut e = Entry::new(BASE_US, 7, 1);
    e.add_command(
        request_id(1),
        Outcome::Empty,
        vec![Effect::PartitionCreate {
            pid: 7,
            uuid: uuid(7),
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            partition: "p0".into(),
            created_at_us: BASE_US,
        }],
    )
    .expect("add");
    let c = Committed {
        index: 1,
        term: 1,
        entry: e.into(),
    };
    match a.apply(&c) {
        Err(ApplyError::Bases {
            what,
            expected,
            got,
        }) => {
            assert_eq!(what, "partition id");
            assert_eq!((expected, got), (1, 7));
        }
        other => panic!("expected an I18 refusal, got {other:?}"),
    }

    // And the base that DOES match advances by exactly the number of ids the
    // entry assigned.
    let c = Build::new(BASE_US, 1, 0)
        .cmd(vec![
            Effect::PartitionCreate {
                pid: 1,
                uuid: uuid(1),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p0".into(),
                created_at_us: BASE_US,
            },
            Effect::PartitionCreate {
                pid: 2,
                uuid: uuid(2),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p1".into(),
                created_at_us: BASE_US,
            },
        ])
        .at(1, 1);
    a.apply(&c).expect("apply");
    a.commit().expect("commit");
    let next = node.store().read(|r| r.next_pid()).expect("read next_pid");
    assert_eq!(next, 3);
}

#[test]
fn time_never_goes_backwards() {
    // I5. The planner's `now` is monotone across terms by construction; apply
    // is the belt, because every lease expiry and every TTL is judged against
    // it.
    let node = Node::new("time");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    a.apply(&Build::new(BASE_US, 1, 0).cmd(vec![Effect::Noop]).at(1, 1))
        .expect("apply");
    let back = Build::new(BASE_US - 1, 1, 10)
        .cmd(vec![Effect::Noop])
        .at(2, 1);
    assert!(matches!(
        a.apply(&back),
        Err(ApplyError::TimeWentBackwards { .. })
    ));
}

#[test]
fn a_phase_two_kind_is_applied_not_skipped() {
    // Phase 2 closes the old Unsupported arm for every catalogue kind. A
    // missing streams cell is the effect's replay-safe no-op, not a reason to
    // reject the committed entry. Unknown wire kinds are still refused by the
    // decoder tests before an Effect can reach apply (I16).
    let node = Node::new("phase2-kind");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    let c = Build::new(BASE_US, 1, 0)
        .cmd(vec![Effect::StreamsStateDelete {
            query_id: uuid(0x90),
            pid: 1,
            key: "k".into(),
        }])
        .at(1, 1);
    assert!(matches!(a.apply(&c), Ok(Applied::Executed { effects: 1 })));
}

// ---------------------------------------------------------------------------
// The message path
// ---------------------------------------------------------------------------

#[test]
fn an_append_writes_the_index_and_the_counters() {
    let node = Node::new("append");
    let rec = Arc::new(Recorder::default());
    {
        let (mut a, _) =
            Applier::open(node.store(), node.path(), cfg(), rec.clone()).expect("open");

        a.apply(
            &Build::new(BASE_US, 1, 0)
                .cmd(vec![
                    Effect::QueueUpsert {
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        cfg: queue_config(BASE_US),
                    },
                    Effect::GroupUpsert {
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        group: "g1".into(),
                        meta: group_meta(0, BASE_US),
                    },
                    Effect::PartitionCreate {
                        pid: 1,
                        uuid: uuid(1),
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        partition: "p0".into(),
                        created_at_us: BASE_US,
                    },
                ])
                .at(1, 1),
        )
        .expect("apply");

        a.apply(
            &Build::new(BASE_US + 10, 2, 10)
                .cmd(vec![Effect::Append {
                    pid: 1,
                    bucket: 1,
                    base_offset: 0,
                    count: 3,
                    created_at_us: BASE_US + 10,
                    hashes: hashes(42, 3),
                    blob: b"the packed frames".to_vec(),
                }])
                .at(2, 1),
        )
        .expect("apply");
        a.commit().expect("commit");
    }

    node.store()
        .read(|r| {
            // The partition row carries the visible tail and the stamps.
            let p = r.partition(1).unwrap().expect("partition row");
            assert_eq!(p.last_offset, 2);
            assert_eq!(p.last_created_at_us, BASE_US + 10);
            assert_eq!(r.max_created_at_us().unwrap(), BASE_US + 10);

            // Dedup: every hash of the append probes as a duplicate at its own
            // offset, and the txns row holds the whole list (D10 lean).
            for i in 0..3u64 {
                let h = hash_at(42, i);
                assert_eq!(
                    dedup::probe_one(r, 1, &h, 0).unwrap(),
                    Some(i),
                    "hash {i} must probe at its own offset"
                );
            }
            let row = r.get_raw(Keyspace::Txns, &keys::txns(1, 0)).unwrap();
            let row = dedup::TxnsRow::decode(row.expect("a txns row")).unwrap();
            assert_eq!(row.end, 2);
            assert_eq!(row.count(), 3);

            // No `pending` row: what a group can claim is the consumption
            // engine's (in memory, on the leader), not apply's.
            assert_eq!(r.count(Keyspace::Pending).unwrap(), 0);
            // The subscribed group's backlog gauge moved with the append.
            assert_eq!(
                r.group_counter(TENANT, QUEUE, "g1", Counter::Pending)
                    .unwrap(),
                3
            );
            // Counters (§6.4). Pushed is counted at queue and tenant scope
            // only: the partition keeps just what a reader asks it for.
            assert_eq!(r.partition_counter(1, Counter::Pushed).unwrap(), 0);
            assert_eq!(r.queue_counter(TENANT, QUEUE, Counter::Pushed).unwrap(), 3);
            assert_eq!(r.tenant_counter(TENANT, Counter::Pushed).unwrap(), 3);
            assert_eq!(
                r.partition_counter(1, Counter::RetainedBytes).unwrap(),
                retained_len(3, b"the packed frames".len()) as i64
            );
            Ok(())
        })
        .expect("read");

    // The wake that a parked long-poll needs (§9.5), and the waiter
    // resolution of I4, both happened and named the group.
    let wakes = rec.wakes.lock().unwrap().clone();
    assert_eq!(
        wakes,
        vec![(
            TENANT.to_string(),
            QUEUE.to_string(),
            Some("g1".to_string())
        )]
    );
    assert_eq!(rec.applied.lock().unwrap().len(), 2);
}

/// Apply's per-partition wakes, delivered to a real notifier: what the
/// facade's waker does with them.
struct ToNotifier(Arc<crate::notify::Notifier>);

impl Notify for ToNotifier {
    fn applied(&self, _index: u64, _term: u64, _commands: &[crate::rsm::entry::CommandRecord]) {}

    fn wake(&self, _tenant: &str, _queue: &str, _group: Option<&str>) {}

    fn durable(&self, _index: u64) {}

    fn wants_appended(&self) -> bool {
        self.0.watches_partitions()
    }

    fn appended(&self, tenant: &str, queue: &str, partition: &str) {
        self.0
            .wake_partition(&crate::handlers::tenant_queue_key(tenant, queue), partition);
    }

    fn appended_any(&self) {
        self.0.wake_all_partitions();
    }
}

/// A long poll that arms its watch while an entry is being applied, and reads
/// before that entry's applied index, is woken by the entry. Apply reads
/// whether anyone watches once, as the entry begins; an entry begun before the
/// first watch collected no partition to wake, and the watch slept to its cap
/// (the feed's one-second re-read: about 1% of feed long polls at 200k msg/s
/// on GCP, most with bursty writers). The watch is armed here between the
/// entry's effects, through the mid-entry hook, on the apply thread itself.
#[test]
fn a_watch_armed_while_an_entry_applies_is_woken_by_it() {
    let node = Node::new("watch-mid-entry");
    let notifier = crate::notify::Notifier::new(false);
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(ToNotifier(notifier.clone())),
    )
    .expect("open");
    let part = |pid: u64, name: &str| Effect::PartitionCreate {
        pid,
        uuid: uuid(pid),
        tenant: TENANT.into(),
        queue: QUEUE.into(),
        partition: name.into(),
        created_at_us: BASE_US,
    };
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: queue_config(BASE_US),
                },
                part(1, "p0"),
                part(2, "p1"),
            ])
            .at(1, 1),
    )
    .expect("apply");
    assert!(!notifier.watches_partitions(), "nobody watches yet");

    let append = |pid: u64| Effect::Append {
        pid,
        bucket: 1,
        base_offset: 0,
        count: 1,
        created_at_us: BASE_US + 10,
        hashes: hashes(pid, 1),
        blob: b"frame".to_vec(),
    };
    let watch: Arc<Mutex<Option<crate::notify::PartitionWatch>>> = Arc::new(Mutex::new(None));
    {
        let (watch, notifier) = (watch.clone(), notifier.clone());
        crate::rsm::faults::set_mid_entry_hook(Some(Box::new(move || {
            let mut w = watch.lock().unwrap();
            if w.is_none() {
                let key = crate::handlers::tenant_queue_key(TENANT, QUEUE);
                *w = Some(notifier.watch_topics(&[key]));
            }
        })));
    }
    // The `Noop` keeps a hook between the appends when the shards run them.
    let done = a.apply(
        &Build::new(BASE_US + 10, 3, 10)
            .cmd(vec![append(1), Effect::Noop, append(2)])
            .at(2, 1),
    );
    crate::rsm::faults::set_mid_entry_hook(None);
    done.expect("apply");
    let w = watch
        .lock()
        .unwrap()
        .take()
        .expect("the hook armed the watch during the entry");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    assert!(
        rt.block_on(w.wait(Duration::from_millis(200))),
        "the entry applied while the watch was armed did not wake it"
    );
}

#[test]
fn an_append_that_does_not_continue_the_partition_is_refused() {
    let node = Node::new("gapless");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![Effect::PartitionCreate {
                pid: 1,
                uuid: uuid(1),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p0".into(),
                created_at_us: BASE_US,
            }])
            .at(1, 1),
    )
    .expect("apply");
    let c = Build::new(BASE_US + 1, 2, 10)
        .cmd(vec![Effect::Append {
            pid: 1,
            bucket: 1,
            base_offset: 5,
            count: 1,
            created_at_us: BASE_US + 1,
            hashes: hashes(1, 1),
            blob: b"x".to_vec(),
        }])
        .at(2, 1);
    match a.apply(&c) {
        Err(ApplyError::Inconsistent { what, .. }) => assert_eq!(what, "Append"),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_checkpointed_cursor_moves_the_group_counters_and_wakes_on_release() {
    let node = Node::new("cursor");
    let rec = Arc::new(Recorder::default());
    {
        let (mut a, _) =
            Applier::open(node.store(), node.path(), cfg(), rec.clone()).expect("open");
        a.apply(
            &Build::new(BASE_US, 1, 0)
                .cmd(vec![
                    Effect::QueueUpsert {
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        cfg: queue_config(BASE_US),
                    },
                    Effect::GroupUpsert {
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        group: "g1".into(),
                        meta: group_meta(0, BASE_US),
                    },
                    Effect::PartitionCreate {
                        pid: 1,
                        uuid: uuid(1),
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        partition: "p0".into(),
                        created_at_us: BASE_US,
                    },
                ])
                .at(1, 1),
        )
        .expect("apply");
        a.apply(
            &Build::new(BASE_US + 10, 2, 10)
                .cmd(vec![Effect::Append {
                    pid: 1,
                    bucket: 1,
                    base_offset: 0,
                    count: 4,
                    created_at_us: BASE_US + 10,
                    hashes: hashes(7, 4),
                    blob: vec![1, 2, 3],
                }])
                .at(2, 1),
        )
        .expect("apply");

        // A claim, as the consumption engine checkpoints it: the cursor row
        // carries the lease, and the lease index gets its row.
        let mut row = fresh_cursor(-1, BASE_US);
        row.worker = Some("w1".into());
        row.lease_expires_at_us = Some(BASE_US + 30_000_000);
        row.lease_acquired_at_us = Some(BASE_US + 20);
        row.batch_end = Some(3);
        a.apply(
            &Build::new(BASE_US + 20, 2, 20)
                .cmd(vec![Effect::CursorSet {
                    pid: 1,
                    group: "g1".into(),
                    row,
                }])
                .at(3, 1),
        )
        .expect("apply");
        a.commit().expect("commit");
        node.store()
            .read(|r| {
                let c = r.cursor(1, "g1")?.expect("the leased cursor");
                assert_eq!(c.worker.as_deref(), Some("w1"));
                assert_eq!(c.lease_expires_at_us, Some(BASE_US + 30_000_000));
                let mut seen = Vec::new();
                r.scan_worker_leases("w1", 16, &mut |pid, g, at| {
                    seen.push((pid, g.to_string(), at));
                    true
                })?;
                assert_eq!(seen, vec![(1, "g1".to_string(), BASE_US + 30_000_000)]);
                Ok(())
            })
            .expect("read");

        // The release: ack everything, no lease; the index row goes.
        let row = fresh_cursor(3, BASE_US);
        a.apply(
            &Build::new(BASE_US + 30, 2, 30)
                .cmd(vec![Effect::CursorSet {
                    pid: 1,
                    group: "g1".into(),
                    row,
                }])
                .at(4, 1),
        )
        .expect("apply");
        a.commit().expect("commit");
    }

    node.store()
        .read(|r| {
            assert_eq!(r.count(Keyspace::Pending).unwrap(), 0);
            let mut left = 0;
            r.scan_worker_leases("w1", 16, &mut |_, _, _| {
                left += 1;
                true
            })?;
            assert_eq!(left, 0, "the released lease left the index");
            assert_eq!(
                r.counter_at(&keys::counter_group(
                    TENANT,
                    QUEUE,
                    "g1",
                    Counter::Completed
                ))
                .unwrap(),
                4
            );
            assert_eq!(
                r.counter_at(&keys::counter_group(TENANT, QUEUE, "g1", Counter::Pending))
                    .unwrap(),
                0
            );
            Ok(())
        })
        .expect("read");

    let wakes = rec.wakes.lock().unwrap().clone();
    // One for the append. The release DRAINED the partition (committed ==
    // last offset), so it wakes nobody: there is nothing left to claim
    // (PLAN_RAFT_DRAIN_FIX P2.2 — a wake now releases one parked pop).
    assert_eq!(wakes.len(), 1, "{wakes:?}");
    assert_eq!(wakes[0].2, Some("g1".to_string()));
}

#[test]
fn a_watermark_releases_the_payload_before_the_hash_lists() {
    // D10: the hash lists outlive the payloads retention deletes, so a re-push
    // inside the txns window is still a duplicate after the payload has gone.
    let node = Node::new("watermark");
    {
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        a.apply(
            &Build::new(BASE_US, 1, 0)
                .cmd(vec![Effect::PartitionCreate {
                    pid: 1,
                    uuid: uuid(1),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p0".into(),
                    created_at_us: BASE_US,
                }])
                .at(1, 1),
        )
        .expect("apply");
        for n in 0..4u64 {
            a.apply(
                &Build::new(BASE_US + 10 + n as i64, 2, 10 + n * 10)
                    .cmd(vec![Effect::Append {
                        pid: 1,
                        bucket: 1,
                        base_offset: n,
                        count: 1,
                        created_at_us: BASE_US + 10 + n as i64,
                        hashes: hashes(100 + n, 1),
                        blob: vec![7; 16],
                    }])
                    .at(2 + n, 1),
            )
            .expect("apply");
        }
        a.commit().expect("commit");
        let retained_before = node
            .store()
            .read(|r| r.partition_counter(1, Counter::RetainedBytes))
            .expect("read");
        assert!(retained_before > 0);

        // Retention takes the payload of offsets 0 and 1; the hash lists stay.
        a.apply(
            &Build::new(BASE_US + 100, 2, 100)
                .cmd(vec![Effect::Watermark {
                    pid: 1,
                    log_start: 2,
                    txns_start: 0,
                    rows: None,
                }])
                .at(6, 1),
        )
        .expect("apply");
        a.commit().expect("commit");
        node.store()
            .read(|r| {
                assert_eq!(
                    dedup::probe_one(r, 1, &hash_at(100, 0), 0).unwrap(),
                    Some(0),
                    "the hash list outlives the payload (D10)"
                );
                assert!(
                    r.get_raw(Keyspace::Txns, &keys::txns(1, 0))
                        .unwrap()
                        .is_some(),
                    "its row stays"
                );
                assert!(r.partition_counter(1, Counter::RetainedBytes).unwrap() < retained_before);
                Ok(())
            })
            .expect("read");

        // The txns purge then takes them.
        a.apply(
            &Build::new(BASE_US + 200, 2, 200)
                .cmd(vec![Effect::Watermark {
                    pid: 1,
                    log_start: 2,
                    txns_start: 2,
                    rows: None,
                }])
                .at(7, 1),
        )
        .expect("apply");
        a.commit().expect("commit");
        node.store()
            .read(|r| {
                assert_eq!(dedup::probe_one(r, 1, &hash_at(100, 0), 0).unwrap(), None);
                assert_eq!(dedup::probe_one(r, 1, &hash_at(101, 0), 0).unwrap(), None);
                let row = |base| r.get_raw(Keyspace::Txns, &keys::txns(1, base)).unwrap();
                assert!(row(0).is_none());
                assert!(row(2).is_some(), "offset 2 is still live");
                assert_eq!(
                    dedup::probe_one(r, 1, &hash_at(102, 0), 0).unwrap(),
                    Some(2)
                );
                let p = r.partition(1).unwrap().unwrap();
                assert_eq!((p.log_start, p.txns_start), (2, 2));
                Ok(())
            })
            .expect("read");

        // And it never moves back.
        let back = Build::new(BASE_US + 300, 2, 300)
            .cmd(vec![Effect::Watermark {
                pid: 1,
                log_start: 1,
                txns_start: 0,
                rows: None,
            }])
            .at(8, 1);
        assert!(matches!(
            a.apply(&back),
            Err(ApplyError::Inconsistent {
                what: "Watermark",
                ..
            })
        ));
    }
}

/// Catalogue version 6: a watermark with a rows tail lets a partition's `txns`
/// rows go while its messages stay. What the rows knew of the bytes moves to
/// the partition row, and retention gives it back as it passes the messages.
#[test]
fn a_rows_watermark_drops_rows_of_messages_that_stay() {
    use crate::rsm::effect::RowsMark;
    let node = Node::new("rows-watermark");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![Effect::PartitionCreate {
                pid: 1,
                uuid: uuid(1),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p0".into(),
                created_at_us: BASE_US,
            }])
            .at(1, 1),
    )
    .expect("apply");
    for n in 0..6u64 {
        a.apply(
            &Build::new(BASE_US + 10 + n as i64, 2, 10 + n * 10)
                .cmd(vec![Effect::Append {
                    pid: 1,
                    bucket: 1,
                    base_offset: n,
                    count: 1,
                    created_at_us: BASE_US + 10 + n as i64,
                    hashes: hashes(100 + n, 1),
                    blob: vec![7; 16],
                }])
                .at(2 + n, 1),
        )
        .expect("apply");
    }
    a.commit().expect("commit");
    let retained = |node: &Node| {
        node.store()
            .read(|r| r.partition_counter(1, Counter::RetainedBytes))
            .expect("read")
    };
    let rows_of = |node: &Node| {
        let mut bases = Vec::new();
        node.store()
            .read(|r| {
                r.scan_raw(
                    crate::rsm::store::Keyspace::Txns,
                    &keys::txns_prefix(1),
                    &keys::txns_prefix(1),
                    usize::MAX,
                    &mut |k, _| {
                        bases.push(keys::txns_base_of(k).unwrap());
                        true
                    },
                )
            })
            .expect("scan");
        bases
    };
    let all = retained(&node);
    assert!(all > 0 && all % 6 == 0);
    let one = all / 6;
    let mut index = 7u64;
    let mut mark = |a: &mut Applier<_>, log: u64, txns: u64, rows: u64, oldest: Option<i64>| {
        index += 1;
        let r = a.apply(
            &Build::new(BASE_US + 100 + index as i64, 2, index * 100)
                .cmd(vec![Effect::Watermark {
                    pid: 1,
                    log_start: log,
                    txns_start: txns,
                    rows: Some(RowsMark {
                        rows_start: rows,
                        oldest_live_at_us: oldest,
                    }),
                }])
                .at(index, 1),
        );
        if r.is_ok() {
            a.commit().expect("commit");
        }
        r
    };

    // The rows of offsets 0..=3 go; every message stays.
    mark(&mut a, 0, 0, 4, None).expect("rows move");
    assert_eq!(rows_of(&node), vec![4, 5]);
    assert_eq!(retained(&node), all, "no message left: no byte given back");
    let p = node
        .store()
        .read(|r| r.partition(1))
        .expect("read")
        .unwrap();
    assert_eq!(
        (p.log_start, p.txns_start, p.rows_start, p.unrowed_bytes),
        (0, 0, 4, 4 * one as u64)
    );
    assert_eq!(
        p.oldest_live_at_us,
        Some(BASE_US + 10),
        "offset 0 is still the oldest"
    );

    // Retention passes two of the four messages that have no row: half of
    // what their rows carried comes back, and the oldest stamp is the one
    // the leader read in its queue log.
    mark(&mut a, 2, 2, 4, Some(BASE_US + 12)).expect("log moves");
    assert_eq!(retained(&node), all - 2 * one);
    let p = node
        .store()
        .read(|r| r.partition(1))
        .expect("read")
        .unwrap();
    assert_eq!(
        (p.log_start, p.txns_start, p.rows_start, p.unrowed_bytes),
        (2, 2, 4, 2 * one as u64)
    );
    assert_eq!(p.oldest_live_at_us, Some(BASE_US + 12));

    // It passes the rest of them and one message that has a row: all of the
    // unrowed bytes, plus what that row carries. Nothing is unrowed any
    // more, so the partition row is back to its version-1 bytes.
    mark(&mut a, 5, 5, 5, None).expect("log passes the rows");
    assert_eq!(retained(&node), one);
    assert_eq!(rows_of(&node), vec![5]);
    let (p, stored) = node
        .store()
        .read(|r| {
            let p = r.partition(1)?.unwrap();
            let b = crate::rsm::store::rows::partition_encode(&p);
            Ok((p, b))
        })
        .expect("read");
    assert_eq!(
        (p.log_start, p.txns_start, p.rows_start, p.unrowed_bytes),
        (5, 5, 5, 0)
    );
    assert_eq!(stored[0], crate::rsm::store::rows::ROW_V1);
    assert_eq!(
        p.oldest_live_at_us,
        Some(BASE_US + 15),
        "read from the row at offset 5"
    );

    // The rows never trail the hash-list watermark (and never move back:
    // the same refusal). Apply stops on it, as on any inconsistent effect.
    assert!(matches!(
        mark(&mut a, 6, 6, 5, None),
        Err(ApplyError::Inconsistent {
            what: "Watermark",
            ..
        })
    ));
}

#[test]
fn retention_takes_the_dead_letters_it_passes_and_moves_the_oldest_stamp() {
    // Dead letters follow the queue's retention: one goes when `log_start`
    // passes its message; a timer's (offset −1) holds no message and stays.
    // The partition's oldest stamp (`oldestMessage`) follows `log_start`.
    let node = Node::new("dlq-retention");
    let create = |pid: u64| Effect::PartitionCreate {
        pid,
        uuid: uuid(pid),
        tenant: TENANT.into(),
        queue: QUEUE.into(),
        partition: "p0".into(),
        created_at_us: BASE_US,
    };
    let append = |n: u64, blob: Vec<u8>| Effect::Append {
        pid: 1,
        bucket: 1,
        base_offset: n,
        count: 1,
        created_at_us: BASE_US + 10 + n as i64,
        hashes: hashes(200 + n, 1),
        blob,
    };
    let (mut a, _) = open_at(&node);
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: queue_config(BASE_US),
                },
                create(1),
            ])
            .at(1, 1),
    )
    .expect("apply");
    for n in 0..6u64 {
        a.apply(
            &Build::new(BASE_US + 10 + n as i64, 2, 10 + n * 10)
                .cmd(vec![append(n, 64u32.to_le_bytes().to_vec())])
                .at(2 + n, 1),
        )
        .expect("apply");
    }
    let dead = [
        (1u64, "g", 0i64),
        (2, "g", 1),
        (3, "g", 4),
        (4, "h", 1),
        (5, "g", -1),
    ];
    let inserts = dead
        .iter()
        .map(|(id, group, offset)| Effect::DlqInsert {
            dlq_id: uuid(100 + id),
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            pid: 1,
            group: (*group).into(),
            offset: *offset,
            message_id: None,
            txn: format!("t{id}"),
            payload: b"{}".to_vec(),
            error: "boom".into(),
            retry_count: 3,
            failed_at_us: BASE_US + 50,
            headers: Vec::new(),
        })
        .collect();
    a.apply(&Build::new(BASE_US + 60, 2, 100).cmd(inserts).at(8, 1))
        .expect("apply");
    a.commit().expect("commit");

    // Retention passes offsets 0..=2.
    a.apply(
        &Build::new(BASE_US + 100, 2, 200)
            .cmd(vec![Effect::Watermark {
                pid: 1,
                log_start: 3,
                txns_start: 0,
                rows: None,
            }])
            .at(9, 1),
    )
    .expect("apply");
    a.commit().expect("commit");
    node.store()
        .read(|r| {
            for (id, _, offset) in dead {
                let kept = r.dlq(TENANT, QUEUE, &uuid(100 + id)).unwrap().is_some();
                assert_eq!(
                    kept,
                    !(0..3).contains(&offset),
                    "dead letter {id} at {offset}"
                );
            }
            assert_eq!(r.partition_counter(1, Counter::DlqCount).unwrap(), 2);
            assert_eq!(
                r.queue_counter(TENANT, QUEUE, Counter::DlqCount).unwrap(),
                2
            );
            let p = r.partition(1).unwrap().unwrap();
            assert_eq!(p.oldest_live_at_us, Some(BASE_US + 13), "offset 3's stamp");
            Ok(())
        })
        .expect("read");

    // Everything, hash lists included: nothing is held, so there is no stamp;
    // the timer's dead letter is still there.
    a.apply(
        &Build::new(BASE_US + 200, 2, 300)
            .cmd(vec![Effect::Watermark {
                pid: 1,
                log_start: 6,
                txns_start: 6,
                rows: None,
            }])
            .at(10, 1),
    )
    .expect("apply");
    a.commit().expect("commit");
    node.store()
        .read(|r| {
            assert!(r.dlq(TENANT, QUEUE, &uuid(103)).unwrap().is_none());
            assert!(r.dlq(TENANT, QUEUE, &uuid(105)).unwrap().is_some());
            assert_eq!(r.partition_counter(1, Counter::DlqCount).unwrap(), 1);
            assert_eq!(r.partition(1).unwrap().unwrap().oldest_live_at_us, None);
            Ok(())
        })
        .expect("read");
}

#[test]
fn a_queue_delete_frees_the_names_and_the_chunks_take_the_rest() {
    // §5.2's rules: the name-keyed rows go at once (the name is reusable
    // immediately), the pid-keyed data goes in bounded chunks behind a
    // `GarbageAdd`, and readers ignore a garbage pid from the moment it is
    // marked.
    let node = Node::new("delete");
    {
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        let mut w = Workload::new(99);
        for _ in 0..40 {
            let c = w.next();
            a.apply(&c).expect("apply");
        }
        a.commit().expect("commit");
        let pids: Vec<Pid> = node
            .store()
            .read(|r| {
                let mut v = Vec::new();
                r.scan_queue_partitions(TENANT, QUEUE, None, 64, &mut |p| {
                    v.push(p);
                    true
                })?;
                Ok(v)
            })
            .expect("read");
        assert_eq!(pids.len(), 4);

        a.apply(
            &Build::new(BASE_US + 1_000_000, 5, 10_000)
                .cmd(vec![
                    Effect::QueueDelete {
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                    },
                    Effect::GarbageAdd {
                        pids: pids.clone(),
                        scope: GarbageScope::Queue,
                        deleted_at_us: BASE_US + 1_000_000,
                    },
                ])
                .at(41, 1),
        )
        .expect("apply");
        a.commit().expect("commit");

        // The name is free at once: nothing under it is left.
        node.store()
            .read(|r| {
                assert!(r.queue(TENANT, QUEUE).unwrap().is_none());
                assert!(r.group(TENANT, QUEUE, "g1").unwrap().is_none());
                assert_eq!(r.pid_of(TENANT, QUEUE, "p0").unwrap(), None);
                let mut n = 0;
                r.scan_queue_partitions(TENANT, QUEUE, None, 64, &mut |_p| {
                    n += 1;
                    true
                })?;
                assert_eq!(n, 0);
                for pid in &pids {
                    assert!(r.garbage(*pid).unwrap().is_some(), "pid {pid} is garbage");
                }
                Ok(())
            })
            .expect("read");

        // The chunks. A small limit, so the resume key is exercised across
        // stages and pids, and the loop must terminate.
        let mut index = 42u64;
        let mut ids = 20_000u64;
        for _ in 0..200 {
            let left = node
                .store()
                .read(|r| r.count(Keyspace::Garbage))
                .expect("read");
            if left == 0 {
                break;
            }
            a.apply(
                &Build::new(BASE_US + 1_000_000 + index as i64, 5, ids)
                    .cmd(vec![Effect::DeleteChunk {
                        pids: pids.clone(),
                        scope: GarbageScope::Queue,
                        resume: Vec::new(),
                        limit: 7,
                    }])
                    .at(index, 1),
            )
            .expect("apply");
            a.commit().expect("commit");
            index += 1;
            ids += 10;
        }

        node.store()
            .read(|r| {
                assert_eq!(
                    r.count(Keyspace::Garbage).unwrap(),
                    0,
                    "the chunks finished"
                );
                for ks in [
                    Keyspace::Partitions,
                    Keyspace::Cursors,
                    Keyspace::Dedup,
                    Keyspace::Txns,
                    Keyspace::SegLoc,
                    Keyspace::Dlq,
                    Keyspace::DlqByPos,
                    Keyspace::PartitionFiles,
                    Keyspace::Pending,
                    Keyspace::LeasesByWorker,
                ] {
                    assert_eq!(r.count(ks).unwrap(), 0, "{} still holds rows", ks.name());
                }
                // The TENANT survives its queue, so its counters do; what they
                // must not survive is the storage the queue held, which the
                // proxy's quota reads.
                let mut left = Vec::new();
                r.scan_raw(Keyspace::Counters, &[], &[], usize::MAX, &mut |k, _v| {
                    left.push(k[0]);
                    true
                })?;
                assert!(
                    left.iter()
                        .all(|scope| *scope == keys::CounterScope::Tenant as u8),
                    "only tenant-scope counters survive a queue delete, found {left:?}"
                );
                assert_eq!(r.tenant_counter(TENANT, Counter::RetainedBytes).unwrap(), 0);
                Ok(())
            })
            .expect("read");
    }
}

#[test]
fn the_rows_of_the_old_segment_files_are_gone_from_disk_at_the_first_open() {
    // A node up to 2.12 kept a row per segment file. A snapshot copies the
    // store as it is on disk, so an open that only dropped them from memory
    // would still send them, for files the receiver does not get.
    let mut node = Node::new("retired-rows");
    node.keep();
    let old = [Keyspace::Files, Keyspace::PartitionFiles];
    let count = |node: &Node| {
        node.store()
            .read(|r| Ok((r.count(old[0])?, r.count(old[1])?, r.applied_index()?)))
            .expect("read")
    };
    {
        let (mut a, _) = open_at(&node);
        let mut w = Workload::new(1);
        for _ in 0..3 {
            a.apply(&w.next()).expect("apply");
        }
        a.durable_point().expect("durable point");
    }
    let applied = count(&node).2;
    assert!(applied > 0);
    {
        // More rows than one step of the deletion takes.
        let mut w = node.store().write().expect("write");
        for i in 0..5_000u32 {
            w.put_raw(old[0], &i.to_be_bytes(), b"row").expect("put");
        }
        w.put_raw(old[1], b"row", b"").expect("put");
        w.durable_commit().expect("commit");
    }
    let dir = node.path().to_path_buf();
    node.close();

    let mut node = Node::at(dir.clone());
    node.keep();
    assert_eq!(count(&node), (5_000, 1, applied));
    drop(open_at(&node));
    node.close();

    let node = Node::at(dir);
    assert_eq!(count(&node), (0, 0, applied));
}

// ---------------------------------------------------------------------------
// Counters
// ---------------------------------------------------------------------------

#[test]
fn counters_equal_a_recount() {
    // §6.4/D16: counters are maintained at apply, O(1) per effect, and there
    // is no periodic aggregation to fall back on — so the only check is to
    // recompute every one of them from the rows.
    let node = Node::new("counters");
    let _ = run_workload(&node, 4242, 120, 40);

    node.store()
        .read(|r| {
            let mut pids = Vec::new();
            r.scan_queue_partitions(TENANT, QUEUE, None, 64, &mut |p| {
                pids.push(p);
                true
            })?;
            assert_eq!(pids.len(), 4);

            let groups = ["g1", "g2"];
            let mut queue_pushed = 0i64;
            let mut queue_retained = 0i64;
            let mut queue_dlq = 0i64;
            let mut group_completed: BTreeMap<&str, i64> = BTreeMap::new();
            let mut group_pending: BTreeMap<&str, i64> = BTreeMap::new();

            for pid in &pids {
                let p = r.partition(*pid).unwrap().expect("partition row");
                // Offsets are gapless from 0, so the tail IS the count pushed.
                let pushed = p.last_offset + 1;
                // Not kept at partition scope (no reader): the queue's sum is
                // the check below.
                assert_eq!(
                    r.partition_counter(*pid, Counter::Pushed).unwrap(),
                    0,
                    "pid {pid} keeps no pushed counter"
                );
                queue_pushed += pushed;

                // Retained bytes. The rows of appends whose payload retention
                // dropped are still there while their hash lists are (D10), so
                // the counter is the sum over offsets at or above `log_start`.
                let retained = retained_from(r, *pid, 0)?;
                let live = retained_from(r, *pid, p.log_start)?;
                assert_eq!(
                    r.partition_counter(*pid, Counter::RetainedBytes).unwrap(),
                    live,
                    "pid {pid} retained bytes (of {retained} recorded)"
                );
                queue_retained += live;

                for g in groups {
                    let committed = r
                        .cursor(*pid, g)
                        .unwrap()
                        .map(|c| c.committed)
                        .unwrap_or(-1);
                    let completed = committed + 1;
                    *group_completed.entry(g).or_default() += completed;
                    *group_pending.entry(g).or_default() += pushed - completed;
                }

                // Counted from the DLQ ROWS, not from the position index:
                // two dead letters of one partition can share a
                // `(pid, group, offset)` — a replayed message that dies again
                // — and the index holds the newest, while both rows exist and
                // both were counted.
                let mut dlq = 0i64;
                r.scan_raw(Keyspace::Dlq, &[], &[], usize::MAX, &mut |_k, v| {
                    if let Ok(row) = crate::rsm::store::rows::dlq_decode(v) {
                        if row.pid == *pid {
                            dlq += 1;
                        }
                    }
                    true
                })?;
                assert_eq!(
                    r.partition_counter(*pid, Counter::DlqCount).unwrap(),
                    dlq,
                    "pid {pid} dead letters"
                );
                queue_dlq += dlq;
            }

            assert_eq!(
                r.queue_counter(TENANT, QUEUE, Counter::Pushed).unwrap(),
                queue_pushed
            );
            assert_eq!(
                r.tenant_counter(TENANT, Counter::Pushed).unwrap(),
                queue_pushed
            );
            assert_eq!(
                r.queue_counter(TENANT, QUEUE, Counter::RetainedBytes)
                    .unwrap(),
                queue_retained
            );
            assert_eq!(
                r.tenant_counter(TENANT, Counter::RetainedBytes).unwrap(),
                queue_retained
            );
            assert_eq!(
                r.queue_counter(TENANT, QUEUE, Counter::DlqCount).unwrap(),
                queue_dlq
            );
            for (g, completed) in &group_completed {
                assert_eq!(
                    r.counter_at(&keys::counter_group(TENANT, QUEUE, g, Counter::Completed))
                        .unwrap(),
                    *completed,
                    "group {g} completed"
                );
                assert_eq!(
                    r.counter_at(&keys::counter_group(TENANT, QUEUE, g, Counter::Pending))
                        .unwrap(),
                    group_pending[g],
                    "group {g} pending: pushed minus completed, over every partition"
                );
            }
            Ok(())
        })
        .expect("read");
}

// ---------------------------------------------------------------------------
// I2: determinism
// ---------------------------------------------------------------------------

#[test]
fn two_nodes_with_different_hash_seeds_reach_the_same_digest() {
    // I2's own test, as §4 words it: two fresh states with different
    // `RandomState` seeds apply the same entries and end with equal digests of
    // every replicated keyspace, in key order.
    //
    // The seeds ARE different: `RandomState::new` bumps a per-thread counter
    // for every instance, so the two stores and everything they build hash
    // differently. The assertion below fails the test rather
    // than passing it vacuously if that ever stops being true.
    use std::collections::hash_map::RandomState;
    use std::hash::BuildHasher;
    let (a_seed, b_seed) = (RandomState::new(), RandomState::new());
    assert_ne!(
        a_seed.hash_one("queen"),
        b_seed.hash_one("queen"),
        "two RandomStates in one process must differ, or this test proves nothing"
    );

    let one = Node::new("det-a");
    let two = Node::new("det-b");
    // Different durable cadences as well: a durable point is node-local and
    // must not change a single byte of replicated state.
    let da = run_workload(&one, 20260918, 150, 25);
    let db = run_workload(&two, 20260918, 150, 7);

    assert_eq!(
        da.per_keyspace.len(),
        db.per_keyspace.len(),
        "the keyspace list is the same on both"
    );
    if da.whole != db.whole {
        panic!(
            "the two states differ, first at {:?}\n a = {:?}\n b = {:?}",
            da.first_difference(&db),
            da.per_keyspace,
            db.per_keyspace
        );
    }
    // And it is not the digest of an empty state.
    let rows: u64 = da.per_keyspace.iter().map(|(_, _, n)| n).sum();
    assert!(rows > 100, "the workload wrote {rows} rows");
}

#[test]
fn re_applying_from_the_durable_index_changes_nothing() {
    // The in-process half of §11.5's single-voter repair: replay the local log
    // from the durable point. Entries the store already holds are skipped, so
    // the state is the one an uninterrupted run produced, byte for byte.
    let reference = Node::new("idem-ref");
    let want = run_workload(&reference, 7, 80, 20);

    let node = Node::new("idem");
    let got = {
        let mut w = Workload::new(7);
        let mut entries = Vec::new();
        for _ in 0..80 {
            entries.push(w.next());
        }
        {
            let (mut a, _) = Applier::open(
                node.store(),
                node.path(),
                cfg(),
                Arc::new(crate::rsm::apply::NoNotify),
            )
            .expect("open");
            for (i, c) in entries.iter().enumerate() {
                a.apply(c).expect("apply");
                // No point at the very end: the replay must have entries
                // above the durable index to re-deliver.
                if (i + 1) % 20 == 0 && i + 1 < 80 {
                    a.durable_point().expect("durable point");
                }
            }
            let durable = a.durable_index();
            assert!(durable > 0 && durable < 80);
            // The repair: replay everything after the durable point. The store
            // is AHEAD of it (pin 1 plus an intact page cache), so most of
            // these are skips.
            let mut skipped = 0;
            for c in entries.iter().filter(|c| c.index > durable) {
                if a.apply(c).expect("re-apply") == Applied::Skipped {
                    skipped += 1;
                }
            }
            assert!(skipped > 0, "the replay must cross the applied index");
            a.flush().expect("flush");
        }
        node.digest()
    };
    assert_eq!(
        got.whole,
        want.whole,
        "first difference: {:?}",
        got.first_difference(&want)
    );
}

// ---------------------------------------------------------------------------
// Recovery and durable points
// ---------------------------------------------------------------------------

#[test]
fn a_reopened_node_recovers_its_indexes_and_replays_from_the_durable_point() {
    let dir = std::env::temp_dir().join(format!(
        "queen-rsm-apply-reopen-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let mut node = Node::at(dir.clone());
    let checkpoint: std::cell::RefCell<Option<StateDigest>> = std::cell::RefCell::new(None);
    let (applied, durable, before) = {
        let mut w = Workload::new(11);
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        for n in 1..=60u64 {
            let c = w.next();
            a.apply(&c).expect("apply");
            if n == 40 {
                a.durable_point().expect("durable point");
                *checkpoint.borrow_mut() = Some(node.digest());
            }
        }
        a.commit().expect("commit");
        (a.applied_index(), a.durable_index(), node.digest())
    };
    let checkpoint = checkpoint.into_inner().expect("the durable point's digest");
    assert_eq!(applied, 60);
    assert_eq!(durable, 40);

    node.close();
    let node = Node::at(dir);
    {
        let (_a, rec) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("reopen");
        // §11.5 step 2, Phase C: the store reopens EXACTLY at the durable
        // checkpoint (a plain commit persists nothing), so replay starts there.
        assert_eq!(rec.applied_index, 40);
        assert_eq!(rec.durable_index, 40);
        assert_eq!(rec.replay_after, 40);
    }
    let _ = before;
    assert_eq!(
        node.digest().whole,
        checkpoint.whole,
        "a reopen lands exactly on the durable checkpoint's state"
    );
}

#[test]
fn a_failed_durable_point_reports_no_durable_index() {
    // §11.4 step 3 and the S1/S3 finding behind `StoreError::CommitFailed`: on
    // Linux the kernel consumes an fsync error and drops the pages, so the
    // failing call is the ONLY moment the failure is visible. A durable index
    // reported here would let a log be truncated behind effects nothing can
    // replay (I4, I11).
    let node = Node::new("fsync-fail");
    let rec = Arc::new(Recorder::default());
    let (mut a, _) = Applier::open(node.store(), node.path(), cfg(), rec.clone()).expect("open");
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![Effect::PartitionCreate {
                pid: 1,
                uuid: uuid(1),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p0".into(),
                created_at_us: BASE_US,
            }])
            .at(1, 1),
    )
    .expect("apply");

    node.store().fail_next_sync();
    let err = a.durable_point().expect_err("the durable point must fail");
    assert!(err.lost_durable_point(), "{err}");
    assert!(err.fatal());
    assert_eq!(a.durable_index(), 0, "nothing is reported as durable");
    assert!(
        rec.durable.lock().unwrap().is_empty(),
        "the replicator was never told"
    );
    assert_eq!(a.stats().durable_points_failed, 1);
}

// ---------------------------------------------------------------------------
// The thread
// ---------------------------------------------------------------------------

#[test]
fn the_thread_applies_in_order_and_flushes_when_the_channel_closes() {
    let node = Node::new("thread");
    let dir = node.path().to_path_buf();
    // The thread owns the store, so this node hands it over: heed refuses two
    // opens of one path in a process.
    let mut node = node;
    node.close();
    drop(node);

    let store = Arc::new(HeedStore::open(&dir.join("store"), &store_opts()).expect("open"));
    let rec = Arc::new(Recorder::default());
    let (tx, rx) = crate::rsm::apply::channel(8);
    let clock = Arc::new(crate::rsm::apply::SystemClock);
    let handle = crate::rsm::apply::spawn(
        store.clone(),
        dir.clone(),
        ApplyConfig {
            durable_every_ms: 20,
            ..cfg()
        },
        rec.clone(),
        clock,
        rx,
        None,
    )
    .expect("open");

    let mut w = Workload::new(5);
    for _ in 0..50 {
        tx.send(w.next()).expect("send");
    }
    drop(tx);
    let stats = handle.join().expect("join").expect("the loop");
    assert_eq!(stats.entries, 50);
    assert!(stats.appends > 0);
    assert!(stats.durable_points >= 1, "{stats:?}");

    let applied = rec.applied.lock().unwrap().clone();
    assert_eq!(applied.len(), 50);
    assert!(
        applied.windows(2).all(|w| w[0].0 + 1 == w[1].0),
        "entries are resolved in index order"
    );
    let durable = rec.durable.lock().unwrap().clone();
    assert_eq!(durable.last().copied(), Some(50));

    let store = match Arc::try_unwrap(store) {
        Ok(s) => s,
        Err(_) => panic!("the apply thread still holds the store"),
    };
    assert_eq!(store.read(|r| r.applied_index()).expect("read"), 50);
    assert_eq!(store.read(|r| r.durable_index()).expect("read"), 50);
    store.close();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_cadences_are_node_local_and_bounded() {
    // §11.3/§11.4: the store commit is every 4 ms or 256 entries, the durable
    // point every 1000 ms. A manual clock drives both, so the test decides the
    // time rather than the machine.
    let node = Node::new("cadence");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        ApplyConfig {
            store_commit_entries: 4,
            ..cfg()
        },
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    assert!(!a.commit_due(Duration::ZERO), "nothing is dirty yet");
    for n in 1..=3u64 {
        a.apply(
            &Build::new(BASE_US + n as i64, 1, n * 10)
                .cmd(vec![Effect::Noop])
                .at(n, 1),
        )
        .expect("apply");
    }
    assert!(!a.commit_due(Duration::from_millis(1)), "3 of 4 entries");
    assert!(
        a.commit_due(Duration::from_millis(4)),
        "the 4 ms leg fires on its own"
    );
    a.apply(
        &Build::new(BASE_US + 4, 1, 40)
            .cmd(vec![Effect::Noop])
            .at(4, 1),
    )
    .expect("apply");
    assert!(a.commit_due(Duration::ZERO), "the 4-entry leg fires");
    assert!(!a.durable_due(Duration::from_millis(999)));
    assert!(a.durable_due(Duration::from_millis(1000)));
    a.commit().expect("commit");
    assert!(
        !a.commit_due(Duration::from_secs(1)),
        "nothing left to commit"
    );
}

// ---------------------------------------------------------------------------
// Counters on the DELETE paths (§6.4, D16)
// ---------------------------------------------------------------------------

/// Every gauge of §6.4, recomputed from the rows that are left.
struct Recount {
    queue_dlq: i64,
    tenant_dlq: i64,
    queue_retained: i64,
    pending: BTreeMap<String, i64>,
}

fn recount(node: &Node) -> Recount {
    node.store()
        .read(|r| {
            let mut pids = Vec::new();
            r.scan_queue_partitions(TENANT, QUEUE, None, usize::MAX, &mut |p| {
                pids.push(p);
                true
            })?;
            let mut groups: Vec<String> = Vec::new();
            r.scan_groups(TENANT, QUEUE, usize::MAX, &mut |g, _row| {
                groups.push(g.to_string());
                true
            })?;
            let mut out = Recount {
                queue_dlq: 0,
                tenant_dlq: 0,
                queue_retained: 0,
                pending: BTreeMap::new(),
            };
            // Dead letters: the ROWS, counted per partition that still exists.
            r.scan_raw(Keyspace::Dlq, &[], &[], usize::MAX, &mut |_k, v| {
                if let Ok(row) = crate::rsm::store::rows::dlq_decode(v) {
                    if pids.contains(&row.pid) {
                        out.queue_dlq += 1;
                    }
                    out.tenant_dlq += 1;
                }
                true
            })?;
            for pid in &pids {
                let p = r.partition(*pid).unwrap().expect("partition row");
                out.queue_retained += retained_from(r, *pid, p.log_start)?;
                for g in &groups {
                    let committed = r
                        .cursor(*pid, g)
                        .unwrap()
                        .map(|c| c.committed)
                        .unwrap_or(-1);
                    *out.pending.entry(g.clone()).or_default() += p.last_offset - committed;
                }
            }
            Ok(out)
        })
        .expect("read")
}

fn group_counter(node: &Node, group: &str, c: Counter) -> i64 {
    node.store()
        .read(|r| r.counter_at(&keys::counter_group(TENANT, QUEUE, group, c)))
        .expect("read")
}

fn group_counter_rows(node: &Node, group: &str) -> usize {
    node.store()
        .read(|r| {
            let mut prefix = Vec::new();
            prefix.push(keys::CounterScope::Group as u8);
            keys::push_name(&mut prefix, TENANT);
            keys::push_name(&mut prefix, QUEUE);
            keys::push_name(&mut prefix, group);
            let mut n = 0;
            r.scan_raw(
                Keyspace::Counters,
                &prefix,
                &prefix,
                usize::MAX,
                &mut |_k, _v| {
                    n += 1;
                    true
                },
            )?;
            Ok(n)
        })
        .expect("read")
}

#[test]
fn the_gauges_settle_when_groups_partitions_and_queues_are_deleted() {
    // D16 says the counters ARE the answer: there is no aggregation to fall
    // back on, so a gauge that is not settled on a delete path is wrong for
    // ever. The recount below is over the rows that survive each delete.
    //
    // What this catches, and the WP's own `counters_equal_a_recount` could
    // not (its workload emits no delete at all): a consumer-group delete took
    // the group's dead letters without touching `dlq_count` and left its
    // `pending`/`completed` rows for the next group of the same name; a
    // partition delete took its dead letters the same way and left its share
    // of every group's `pending` behind; a queue delete settled the tenant's
    // retained bytes and not its dead letters.
    let node = Node::new("gauges");
    let (mut a, _) = open_at(&node);

    // Two partitions, two groups, four dead letters (three for g1, one for g2).
    let mut effects = vec![
        Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            cfg: queue_config(BASE_US),
        },
        Effect::GroupUpsert {
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            group: "g1".into(),
            meta: group_meta(1, BASE_US),
        },
        Effect::GroupUpsert {
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            group: "g2".into(),
            meta: group_meta(2, BASE_US),
        },
    ];
    for pid in 1..=2u64 {
        effects.push(Effect::PartitionCreate {
            pid,
            uuid: uuid(pid),
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            partition: format!("p{pid}"),
            created_at_us: BASE_US,
        });
    }
    a.apply(&Build::new(BASE_US, 1, 0).cmd(effects).at(1, 1))
        .expect("apply");

    let mut index = 2u64;
    let mut ids = 1_000u64;
    let mut at = |a: &mut Applier<'_, HeedStore>, effects: Vec<Effect>| {
        a.apply(
            &Build::new(BASE_US + index as i64 * 1_000, 3, ids)
                .cmd(effects)
                .at(index, 1),
        )
        .expect("apply");
        index += 1;
        ids += 10;
    };
    for pid in 1..=2u64 {
        at(
            &mut a,
            vec![Effect::Append {
                pid,
                bucket: (pid % 8) as u16,
                base_offset: 0,
                count: 4,
                created_at_us: BASE_US + 100 + pid as i64,
                hashes: hashes(pid * 31, 4),
                blob: vec![7; 128],
            }],
        );
    }
    // g1 acked two of pid 1; g2 acked one of pid 2.
    at(
        &mut a,
        vec![Effect::CursorSet {
            pid: 1,
            group: "g1".into(),
            row: fresh_cursor(1, BASE_US + 200),
        }],
    );
    at(
        &mut a,
        vec![Effect::CursorSet {
            pid: 2,
            group: "g2".into(),
            row: fresh_cursor(0, BASE_US + 200),
        }],
    );
    let dead = [(1u64, "g1", 0i64), (1, "g1", 1), (2, "g1", 2), (2, "g2", 3)];
    for (n, (pid, group, offset)) in dead.iter().enumerate() {
        at(
            &mut a,
            vec![Effect::DlqInsert {
                dlq_id: uuid(7_000 + n as u64),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                pid: *pid,
                group: (*group).into(),
                offset: *offset,
                message_id: Some(uuid(8_000 + n as u64)),
                txn: format!("txn-{n}"),
                payload: b"{}".to_vec(),
                error: "boom".into(),
                retry_count: 1,
                failed_at_us: BASE_US + 300,
                headers: Vec::new(),
            }],
        );
    }
    a.commit().expect("commit");

    let before = recount(&node);
    assert_eq!(before.queue_dlq, 4);
    assert_eq!(before.pending["g1"], (4 - 2) + 4, "g1 is behind on both");
    assert_eq!(before.pending["g2"], 4 + (4 - 1));
    let assert_settled = |node: &Node, what: &str| {
        let r = recount(node);
        let got = node
            .store()
            .read(|s| {
                Ok((
                    s.queue_counter(TENANT, QUEUE, Counter::DlqCount)?,
                    s.tenant_counter(TENANT, Counter::DlqCount)?,
                    s.queue_counter(TENANT, QUEUE, Counter::RetainedBytes)?,
                    s.tenant_counter(TENANT, Counter::RetainedBytes)?,
                ))
            })
            .expect("read");
        assert_eq!(got.0, r.queue_dlq, "{what}: queue dlq_count");
        assert_eq!(got.1, r.tenant_dlq, "{what}: tenant dlq_count");
        assert_eq!(got.2, r.queue_retained, "{what}: queue retained bytes");
        assert_eq!(got.3, r.queue_retained, "{what}: tenant retained bytes");
        for (g, want) in &r.pending {
            assert_eq!(
                group_counter(node, g, Counter::Pending),
                *want,
                "{what}: {g} pending"
            );
        }
    };
    assert_settled(&node, "before any delete");

    // -- a consumer group ------------------------------------------
    at(
        &mut a,
        vec![
            Effect::GroupDelete {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: "g2".into(),
            },
            Effect::GarbageAdd {
                pids: vec![1, 2],
                scope: GarbageScope::Group { group: "g2".into() },
                deleted_at_us: BASE_US + 400,
            },
        ],
    );
    for _ in 0..8 {
        at(
            &mut a,
            vec![Effect::DeleteChunk {
                pids: vec![1, 2],
                scope: GarbageScope::Group { group: "g2".into() },
                resume: Vec::new(),
                limit: 4,
            }],
        );
    }
    a.commit().expect("commit");
    assert_eq!(
        group_counter_rows(&node, "g2"),
        0,
        "a deleted group's counters go with its name: a group recreated under \
         it must not inherit its lag"
    );
    assert_settled(&node, "after the group delete");

    // -- a partition, while the queue lives -----------------
    at(&mut a, vec![Effect::PartitionDelete { pid: 2 }]);
    a.commit().expect("commit");
    assert_settled(&node, "after the partition delete");
    assert_eq!(group_counter(&node, "g1", Counter::Pending), 4 - 2);

    // -- the queue -------------------------------------------------------
    at(
        &mut a,
        vec![
            Effect::QueueDelete {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
            },
            Effect::GarbageAdd {
                pids: vec![1],
                scope: GarbageScope::Queue,
                deleted_at_us: BASE_US + 900,
            },
        ],
    );
    for _ in 0..12 {
        at(
            &mut a,
            vec![Effect::DeleteChunk {
                pids: vec![1],
                scope: GarbageScope::Queue,
                resume: Vec::new(),
                limit: 8,
            }],
        );
    }
    a.commit().expect("commit");
    let left = node
        .store()
        .read(|r| {
            Ok((
                r.tenant_counter(TENANT, Counter::DlqCount)?,
                r.tenant_counter(TENANT, Counter::RetainedBytes)?,
                r.count(Keyspace::Garbage)?,
            ))
        })
        .expect("read");
    assert_eq!(left.2, 0, "the chunks finished");
    assert_eq!(left.0, 0, "the tenant's dead letters went with its queue");
    assert_eq!(left.1, 0, "and so did its retained bytes");
}

#[test]
fn a_recreated_queue_name_does_not_inherit_the_dead_queue_s_gauges() {
    // §5.2 ratifies that a deleted queue's NAME is reusable at once — "a push,
    // configure or pop right after the delete recreates it", which is what
    // Kafka's DeleteTopics→CreateTopics and the client suites do — while the
    // pid-keyed rows of the queue that had it are deleted in chunks for as
    // long as that takes. The chunks used to ask whether the queue was still
    // there BY NAME, so the dead queue's dead letters were subtracted from the
    // live queue that had taken it: with D16 there is no aggregation to
    // correct the gauge, so both the queue's and the tenant's `dlq_count` went
    // negative and stayed there.
    let node = Node::new("recreate");
    let (mut a, _) = open_at(&node);

    // Incarnation one: queue id A, one partition, two dead letters.
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: QueueConfig {
                        id: uuid(1),
                        ..queue_config(BASE_US)
                    },
                },
                Effect::PartitionCreate {
                    pid: 1,
                    uuid: uuid(11),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p0".into(),
                    created_at_us: BASE_US,
                },
            ])
            .at(1, 1),
    )
    .expect("apply");
    a.apply(
        &Build::new(BASE_US + 10, 2, 100)
            .cmd(vec![Effect::Append {
                pid: 1,
                bucket: 3,
                base_offset: 0,
                count: 2,
                created_at_us: BASE_US + 10,
                hashes: hashes(5, 2),
                blob: vec![1; 128],
            }])
            .at(2, 1),
    )
    .expect("apply");
    for n in 0..2u64 {
        a.apply(
            &Build::new(BASE_US + 20 + n as i64, 2, 200 + n * 10)
                .cmd(vec![Effect::DlqInsert {
                    dlq_id: uuid(500 + n),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    pid: 1,
                    group: "g1".into(),
                    offset: n as i64,
                    message_id: Some(uuid(600 + n)),
                    txn: format!("old-{n}"),
                    payload: b"{}".to_vec(),
                    error: "boom".into(),
                    retry_count: 1,
                    failed_at_us: BASE_US + 20,
                    headers: Vec::new(),
                }])
                .at(3 + n, 1),
        )
        .expect("apply");
    }

    // The delete: the name-keyed rows go at once, the pid-keyed ones behind a
    // `GarbageAdd` (§5.2). The tenant's gauges are settled HERE, from the
    // queue's own counters.
    a.apply(
        &Build::new(BASE_US + 100, 2, 300)
            .cmd(vec![
                Effect::QueueDelete {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                },
                Effect::GarbageAdd {
                    pids: vec![1],
                    scope: GarbageScope::Queue,
                    deleted_at_us: BASE_US + 100,
                },
            ])
            .at(5, 1),
    )
    .expect("apply");
    a.commit().expect("commit");
    let after_delete = node
        .store()
        .read(|r| {
            Ok((
                r.tenant_counter(TENANT, Counter::DlqCount)?,
                r.tenant_counter(TENANT, Counter::RetainedBytes)?,
            ))
        })
        .expect("read");
    assert_eq!(
        after_delete,
        (0, 0),
        "the delete settles the tenant from the queue it took away"
    );

    // A push recreates the NAME while the chunks are still outstanding: a new
    // queue row with a new id, a new partition, its own dead letter.
    a.apply(
        &Build::new(BASE_US + 200, 2, 400)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: QueueConfig {
                        id: uuid(2),
                        ..queue_config(BASE_US + 200)
                    },
                },
                Effect::PartitionCreate {
                    pid: 2,
                    uuid: uuid(12),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p0".into(),
                    created_at_us: BASE_US + 200,
                },
            ])
            .at(6, 1),
    )
    .expect("apply");
    a.apply(
        &Build::new(BASE_US + 210, 3, 500)
            .cmd(vec![
                Effect::Append {
                    pid: 2,
                    bucket: 4,
                    base_offset: 0,
                    count: 1,
                    created_at_us: BASE_US + 210,
                    hashes: hashes(9, 1),
                    blob: vec![2; 64],
                },
                Effect::DlqInsert {
                    dlq_id: uuid(700),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    pid: 2,
                    group: "g1".into(),
                    offset: 0,
                    message_id: Some(uuid(701)),
                    txn: "new-0".into(),
                    payload: b"{}".to_vec(),
                    error: "boom".into(),
                    retry_count: 1,
                    failed_at_us: BASE_US + 210,
                    headers: Vec::new(),
                },
            ])
            .at(7, 1),
    )
    .expect("apply");
    a.commit().expect("commit");
    let fresh_retained = node_counters(&node).2;
    assert_eq!(node_counters(&node), (1, 1, fresh_retained));
    assert!(fresh_retained > 0, "the new queue holds bytes of its own");

    // And only now do the dead queue's chunks land.
    let mut index = 8u64;
    for _ in 0..12 {
        a.apply(
            &Build::new(BASE_US + 300 + index as i64, 3, 600 + index * 10)
                .cmd(vec![Effect::DeleteChunk {
                    pids: vec![1],
                    scope: GarbageScope::Queue,
                    resume: Vec::new(),
                    limit: 4,
                }])
                .at(index, 1),
        )
        .expect("apply");
        index += 1;
        a.commit().expect("commit");
        // Never, at any step, may a gauge of the LIVE queue move because of
        // the dead one.
        assert_eq!(
            node_counters(&node),
            (1, 1, fresh_retained),
            "a chunk of the deleted queue moved the recreated queue's gauges"
        );
    }
    a.commit().expect("commit");
    let left = node
        .store()
        .read(|r| r.count(Keyspace::Garbage))
        .expect("read");
    assert_eq!(left, 0, "the chunks finished");
    assert_eq!(
        node_counters(&node),
        (1, 1, fresh_retained),
        "the recreated queue keeps exactly its own dead letter and bytes"
    );
    // The dead queue's own rows are gone, all of them.
    let rows = node
        .store()
        .read(|r| Ok((r.count(Keyspace::Dlq)?, r.count(Keyspace::DlqByPos)?)))
        .expect("read");
    assert_eq!(rows, (1, 1), "only the live queue's dead letter is left");
}

#[test]
fn a_group_chunk_in_flight_does_not_drop_a_queue_delete_s_marker() {
    // `GarbageAdd` overwrites: a queue delete that lands while a consumer
    // group's chunks are still outstanding replaces their marker with its own,
    // wider one. The group chunk that arrives next used to delete that marker
    // as if it were its own — after which every `DeleteChunk` of the queue
    // delete finds no garbage row and does nothing, and the partition, its
    // `txns` rows, its dedup and its counters stay on the node for ever
    // (§5.2: the pid-keyed data goes in chunks, behind the marker).
    let node = Node::new("marker");
    let (mut a, _) = open_at(&node);
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: queue_config(BASE_US),
                },
                Effect::GroupUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    group: "g2".into(),
                    meta: group_meta(2, BASE_US),
                },
                Effect::PartitionCreate {
                    pid: 1,
                    uuid: uuid(1),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p0".into(),
                    created_at_us: BASE_US,
                },
            ])
            .at(1, 1),
    )
    .expect("apply");
    a.apply(
        &Build::new(BASE_US + 10, 2, 100)
            .cmd(vec![
                Effect::Append {
                    pid: 1,
                    bucket: 6,
                    base_offset: 0,
                    count: 2,
                    created_at_us: BASE_US + 10,
                    hashes: hashes(31, 2),
                    blob: vec![3; 96],
                },
                Effect::CursorSet {
                    pid: 1,
                    group: "g2".into(),
                    row: fresh_cursor(0, BASE_US + 10),
                },
            ])
            .at(2, 1),
    )
    .expect("apply");

    // The group delete opens its garbage, and the queue delete lands before
    // the group's chunks have run.
    a.apply(
        &Build::new(BASE_US + 20, 2, 200)
            .cmd(vec![
                Effect::GroupDelete {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    group: "g2".into(),
                },
                Effect::GarbageAdd {
                    pids: vec![1],
                    scope: GarbageScope::Group { group: "g2".into() },
                    deleted_at_us: BASE_US + 20,
                },
            ])
            .at(3, 1),
    )
    .expect("apply");
    a.apply(
        &Build::new(BASE_US + 30, 2, 300)
            .cmd(vec![
                Effect::QueueDelete {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                },
                Effect::GarbageAdd {
                    pids: vec![1],
                    scope: GarbageScope::Queue,
                    deleted_at_us: BASE_US + 30,
                },
            ])
            .at(4, 1),
    )
    .expect("apply");

    // The group loop's chunk, proposed before the queue delete.
    a.apply(
        &Build::new(BASE_US + 40, 2, 400)
            .cmd(vec![Effect::DeleteChunk {
                pids: vec![1],
                scope: GarbageScope::Group { group: "g2".into() },
                resume: Vec::new(),
                limit: 8,
            }])
            .at(5, 1),
    )
    .expect("apply");
    a.commit().expect("commit");
    assert!(
        node.store()
            .read(|r| Ok(r.garbage(1)?.is_some()))
            .expect("read"),
        "the queue delete's marker is not the group chunk's to remove",
    );

    // And the queue delete finishes, taking everything pid-keyed with it.
    let mut index = 6u64;
    for _ in 0..12 {
        a.apply(
            &Build::new(BASE_US + 50 + index as i64, 2, 500 + index * 10)
                .cmd(vec![Effect::DeleteChunk {
                    pids: vec![1],
                    scope: GarbageScope::Queue,
                    resume: Vec::new(),
                    limit: 8,
                }])
                .at(index, 1),
        )
        .expect("apply");
        index += 1;
    }
    a.commit().expect("commit");
    let left = node
        .store()
        .read(|r| {
            Ok((
                r.partition(1)?.is_some(),
                r.count(Keyspace::Txns)?,
                r.count(Keyspace::Garbage)?,
            ))
        })
        .expect("read");
    assert_eq!(
        left,
        (false, 0, 0),
        "(partition row, txns rows, garbage rows) after the queue delete finished",
    );
}

/// A chunk of a delete ends at the same row on every node. It counts what it
/// deletes, and a counter's row is there only from the node's next commit on:
/// until 2026-12-25 a node that had committed since the push stopped a row
/// short of one that had not. If that one led, the delete was done, and the
/// others kept the partition until they led themselves.
#[test]
fn a_chunk_of_a_delete_ends_at_the_same_row_whenever_a_node_commits() {
    let entry = |index: u64, effects: Vec<Effect>| {
        // The next partition gets this id.
        let pid = if index == 1 { 1 } else { 2 };
        Build::new(BASE_US + index as i64, pid, index * 100)
            .cmd(effects)
            .at(index, 1)
    };
    for limit in 1..=4 {
        let mut entries = vec![
            entry(
                1,
                vec![
                    Effect::ClusterVersionSet {
                        version: u32::from(crate::rsm::effect::VERSION_10),
                    },
                    Effect::QueueUpsert {
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        cfg: queue_config(BASE_US),
                    },
                    Effect::PartitionCreate {
                        pid: 1,
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        partition: "p1".into(),
                        uuid: [1; 16],
                        created_at_us: BASE_US,
                    },
                ],
            ),
            entry(
                2,
                vec![Effect::Append {
                    pid: 1,
                    bucket: 6,
                    base_offset: 0,
                    count: 2,
                    created_at_us: BASE_US + 2,
                    hashes: hashes(31, 2),
                    blob: vec![3; 96],
                }],
            ),
            entry(
                3,
                vec![Effect::GarbageAdd {
                    pids: vec![1],
                    scope: GarbageScope::Queue,
                    deleted_at_us: BASE_US,
                }],
            ),
        ];
        for chunks in 1..=4 {
            let chunk = Effect::DeleteChunk {
                pids: vec![1],
                scope: GarbageScope::Queue,
                resume: Vec::new(),
                limit,
            };
            entries.push(entry(3 + chunks, vec![chunk]));
            let want = node_after(&|_| {}, &entries, !0).digest();
            for commits in choices_of_commits(entries.len()) {
                let got = node_after(&|_| {}, &entries, commits).digest();
                assert_eq!(got, want, "{chunks} chunks of {limit}, commits {commits:b}");
            }
        }
    }
}

/// Two partitions with open windows of two streams, at cluster `version`; the
/// first partition is then deleted in chunks of `limit` rows. The state that
/// is left, as `(stream, partition, key)`.
fn state_left_by_a_delete(version: u16, limit: u32) -> Vec<(u8, Pid, String)> {
    let node = Node::new("delete-state");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    let mut index = 0u64;
    let mut at = |a: &mut Applier<'_, HeedStore>, effects: Vec<Effect>| {
        index += 1;
        // The next partition gets this id.
        let pid = if index == 1 { 1 } else { 3 };
        a.apply(
            &Build::new(BASE_US + index as i64, pid, index * 100)
                .cmd(effects)
                .at(index, 1),
        )
        .expect("apply");
        a.commit().expect("commit");
    };
    let mut setup = vec![
        Effect::ClusterVersionSet {
            version: u32::from(version),
        },
        Effect::QueueUpsert {
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            cfg: queue_config(BASE_US),
        },
    ];
    for pid in [1, 2] {
        setup.push(Effect::PartitionCreate {
            pid,
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            partition: format!("p{pid}"),
            uuid: [pid as u8; 16],
            created_at_us: BASE_US,
        });
    }
    // The last id there is, too: no stream comes after it.
    for stream in [7, u8::MAX] {
        for pid in [1, 2] {
            for window in 0..5 {
                setup.push(Effect::StreamsStatePut {
                    query_id: [stream; 16],
                    pid,
                    key: format!("w{window}"),
                    value: b"{}".to_vec(),
                    updated_at_us: BASE_US,
                });
            }
        }
    }
    at(&mut a, setup);
    at(
        &mut a,
        vec![Effect::GarbageAdd {
            pids: vec![1],
            scope: GarbageScope::Queue,
            deleted_at_us: BASE_US,
        }],
    );
    let garbage = || node.store().read(|r| r.count(Keyspace::Garbage));
    for _ in 0..40 {
        if garbage().expect("read") == 0 {
            break;
        }
        at(
            &mut a,
            vec![Effect::DeleteChunk {
                pids: vec![1],
                scope: GarbageScope::Queue,
                resume: Vec::new(),
                limit,
            }],
        );
    }
    assert_eq!(garbage().expect("read"), 0, "the chunks finished");
    let mut left = Vec::new();
    node.store()
        .read(|r| {
            assert!(r.partition(1)?.is_none() && r.partition(2)?.is_some());
            r.scan_raw(Keyspace::StreamsState, &[], &[], usize::MAX, &mut |k, _| {
                let (stream, pid, key) = keys::streams_state_parts(k).expect("a key");
                left.push((stream[0], pid, key));
                true
            })
        })
        .expect("read");
    left
}

/// The windows that streams have open on a partition go with the partition,
/// whatever a chunk's limit, and those on others stay. Until 2026-12-25 they
/// all stayed. A cluster with a node of an older release still keeps them all:
/// every node has to hold the same rows.
#[test]
fn a_deleted_partition_takes_the_state_of_its_streams_with_it() {
    use crate::rsm::effect::{VERSION_10, VERSION_9};
    let of = |pids: &[Pid]| {
        let mut all = Vec::new();
        for stream in [7, u8::MAX] {
            for pid in pids {
                all.extend((0..5).map(|w| (stream, *pid, format!("w{w}"))));
            }
        }
        all
    };
    for limit in [1, 3, 5, 1000] {
        let left = state_left_by_a_delete(VERSION_10, limit);
        assert_eq!(left, of(&[2]), "chunks of {limit}");
    }
    assert_eq!(state_left_by_a_delete(VERSION_9, 3), of(&[1, 2]));
}

/// `(queue dlq_count, tenant dlq_count, queue retained bytes)` — the gauges a
/// name reuse can corrupt.
fn node_counters(node: &Node) -> (i64, i64, i64) {
    node.store()
        .read(|r| {
            Ok((
                r.queue_counter(TENANT, QUEUE, Counter::DlqCount)?,
                r.tenant_counter(TENANT, Counter::DlqCount)?,
                r.queue_counter(TENANT, QUEUE, Counter::RetainedBytes)?,
            ))
        })
        .expect("read")
}

// ---------------------------------------------------------------------------
// A refusal in the middle of an entry
// ---------------------------------------------------------------------------

#[test]
fn an_entry_that_fails_half_way_stops_this_applier_and_lands_nothing() {
    // Apply is not a transaction: the effects before the one that refused are
    // already in the open store transaction and in the derived RAM, and there
    // is no undo. So the applier refuses everything afterwards and the open
    // transaction is never committed — the entry's prefix reaches the disk only
    // if the node applies the entry AGAIN, which would give it two sets of dedup
    // occurrences and double counters. Recovery replays from the last durable
    // point instead (§11.5).
    let dir = tmp_dir("poison");
    let mut node = Node::at(dir.clone());
    {
        let (mut a, _) = open_at(&node);
        a.apply(
            &Build::new(BASE_US, 1, 0)
                .cmd(vec![
                    Effect::PartitionCreate {
                        pid: 1,
                        uuid: uuid(1),
                        tenant: TENANT.into(),
                        queue: QUEUE.into(),
                        partition: "p0".into(),
                        created_at_us: BASE_US,
                    },
                    Effect::Append {
                        pid: 1,
                        bucket: 5,
                        base_offset: 0,
                        count: 1,
                        created_at_us: BASE_US,
                        hashes: hashes(1, 1),
                        blob: vec![1; 64],
                    },
                ])
                .at(1, 1),
        )
        .expect("apply");
        a.durable_point().expect("durable point");

        // One command, two effects: the first lands, the second names a
        // partition that does not exist.
        let err = a
            .apply(
                &Build::new(BASE_US + 10, 2, 100)
                    .cmd(vec![
                        Effect::Append {
                            pid: 1,
                            bucket: 5,
                            base_offset: 1,
                            count: 1,
                            created_at_us: BASE_US + 10,
                            hashes: hashes(2, 1),
                            blob: vec![2; 64],
                        },
                        Effect::Append {
                            pid: 99,
                            bucket: 5,
                            base_offset: 0,
                            count: 1,
                            created_at_us: BASE_US + 10,
                            hashes: hashes(3, 1),
                            blob: vec![3; 64],
                        },
                    ])
                    .at(2, 1),
            )
            .expect_err("the second effect must refuse");
        assert!(matches!(err, ApplyError::Inconsistent { .. }), "{err}");
        assert!(err.fatal(), "every apply refusal is fatal: {err}");

        // Nothing else happens on this applier — including a re-delivery of
        // the entry, which is what a caller reading `fatal()` as "retryable"
        // would do.
        for e in [
            a.apply(
                &Build::new(BASE_US + 20, 2, 200)
                    .cmd(vec![Effect::Noop])
                    .at(3, 1),
            )
            .map(|_| ())
            .expect_err("poisoned"),
            a.commit().expect_err("poisoned"),
            a.durable_point().map(|_| ()).expect_err("poisoned"),
            a.flush().expect_err("poisoned"),
        ] {
            assert!(matches!(e, ApplyError::Poisoned { .. }), "{e}");
        }
    }
    node.close();

    // The state on disk is the one before the failed entry: its prefix was
    // never committed (I11).
    let node = Node::at(dir);
    let (_a, rec) = open_at(&node);
    assert_eq!(
        rec.applied_index, 1,
        "the failed entry left no applied index"
    );
    let p = node
        .store()
        .read(|r| Ok(r.partition(1)?.expect("partition row")))
        .expect("read");
    assert_eq!(
        p.last_offset, 0,
        "the half entry's append is not in the state"
    );
    let rows = node
        .store()
        .read(|r| r.count(Keyspace::Txns))
        .expect("read");
    assert_eq!(rows, 1, "one append, not two");
}

#[test]
fn two_dead_letters_at_one_position_both_go_with_their_partition() {
    // `log_dlq`'s index on `(partition_id, consumer_group, "offset")` is NOT
    // unique: a message replayed out of the DLQ that dies again is filed at
    // the same position twice, and both rows exist. The
    // `dlq_by_pos` index held ONE id per position, so the older row became
    // reachable by nothing — every delete path walks that index — and it
    // outlived its partition, its queue and its tenant, with `dlq_count`
    // counting it for ever.
    let node = Node::new("dlq-collision");
    let (mut a, _) = open_at(&node);
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: queue_config(BASE_US),
                },
                Effect::PartitionCreate {
                    pid: 1,
                    uuid: uuid(1),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p0".into(),
                    created_at_us: BASE_US,
                },
                Effect::Append {
                    pid: 1,
                    bucket: 2,
                    base_offset: 0,
                    count: 4,
                    created_at_us: BASE_US,
                    hashes: hashes(11, 4),
                    blob: vec![6; 64],
                },
            ])
            .at(1, 1),
    )
    .expect("apply");
    for (n, id) in [uuid(4_001), uuid(4_002)].iter().enumerate() {
        a.apply(
            &Build::new(BASE_US + 10 + n as i64, 2, 500 + n as u64 * 10)
                .cmd(vec![Effect::DlqInsert {
                    dlq_id: *id,
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    pid: 1,
                    group: "g1".into(),
                    offset: 2,
                    message_id: Some(uuid(6_000 + n as u64)),
                    txn: format!("txn-{n}"),
                    payload: b"{}".to_vec(),
                    error: "again".into(),
                    retry_count: 1,
                    failed_at_us: BASE_US + 10,
                    headers: Vec::new(),
                }])
                .at(2 + n as u64, 1),
        )
        .expect("apply");
    }
    a.commit().expect("commit");
    let counted = node
        .store()
        .read(|r| {
            Ok((
                r.count(Keyspace::Dlq)?,
                r.queue_counter(TENANT, QUEUE, Counter::DlqCount)?,
            ))
        })
        .expect("read");
    assert_eq!(counted, (2, 2), "two rows at one position, both counted");

    a.apply(
        &Build::new(BASE_US + 100, 2, 700)
            .cmd(vec![Effect::PartitionDelete { pid: 1 }])
            .at(4, 1),
    )
    .expect("apply");
    a.commit().expect("commit");
    let left = node
        .store()
        .read(|r| {
            Ok((
                r.count(Keyspace::Dlq)?,
                r.count(Keyspace::DlqByPos)?,
                r.queue_counter(TENANT, QUEUE, Counter::DlqCount)?,
                r.tenant_counter(TENANT, Counter::DlqCount)?,
            ))
        })
        .expect("read");
    assert_eq!(
        left,
        (0, 0, 0, 0),
        "both rows, both index entries, both counts"
    );
}

#[test]
fn a_group_registered_after_the_messages_inherits_every_partitions_backlog() {
    // Push-then-consume: partitions that hold frames BEFORE the group exists
    // counted nothing for it. Registering an `all` group seeds it at the
    // retained floor of every one of them: its `pending` gauge carries the
    // whole backlog it inherited, which the dashboards read as its lag.
    let node = Node::new("group-after-push");
    let (mut a, _) = Applier::open(
        node.store(),
        node.path(),
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");
    a.apply(&setup_entry(3, &[], queue_config(BASE_US)))
        .expect("setup");
    for p in 0..3u64 {
        a.apply(
            &Build::new(BASE_US + 10 + p as i64, 4, 100 + p * 10)
                .cmd(vec![Effect::Append {
                    pid: 1 + p,
                    bucket: 1,
                    base_offset: 0,
                    count: 1,
                    created_at_us: BASE_US + 10 + p as i64,
                    hashes: hashes(40 + p, 1),
                    blob: vec![9; 100],
                }])
                .at(2 + p, 1),
        )
        .expect("append");
    }
    let mut meta = group_meta(0, BASE_US + 100);
    meta.mode = SubscriptionMode::All;
    a.apply(
        &Build::new(BASE_US + 100, 4, 200)
            .cmd(vec![Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: "late".into(),
                meta,
            }])
            .at(5, 1),
    )
    .expect("register");
    a.commit().expect("commit"); // PERF-D batches counters until a commit
    node.store()
        .read(|r| {
            assert_eq!(
                r.counter_at(&keys::counter_group(
                    TENANT,
                    QUEUE,
                    "late",
                    Counter::Pending
                ))?,
                3,
                "the group inherits the retained backlog"
            );
            Ok(())
        })
        .expect("read");
}

#[test]
fn all_group_at_version_10_inherits_backlog_in_o1_without_reading_cold_partitions() {
    // Regression: registering an `all` group used to scan every partition of
    // the queue inside apply (freezing every broker for minutes at 100M
    // partitions). At VERSION_10+, `Counter::Retained` answers in O(1) without
    // touching cold partition rows, and stays exact across appends, watermarks,
    // direct PartitionDelete, and chunked GarbageAdd + DeleteChunk.
    let dir = std::env::temp_dir().join(format!("queen-apply-o1-inherit-{}", std::process::id(),));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let store = Arc::new(
        HeedStore::open(
            &dir.join("store"),
            &StoreOpts {
                map_bytes: Some(64 << 20),
                cache_bytes: 1,
                ..Default::default()
            },
        )
        .expect("store"),
    );
    let (mut a, _) = Applier::open(
        store.as_ref(),
        &dir,
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");

    // Raise cluster version to VERSION_10, then create queue + 6 partitions.
    a.apply(
        &Build::new(BASE_US, 1, 1)
            .cmd(vec![Effect::ClusterVersionSet {
                version: u32::from(crate::rsm::effect::VERSION_10),
            }])
            .at(1, 1),
    )
    .expect("v10");
    let mut setup = Vec::new();
    setup.push(Effect::QueueUpsert {
        tenant: TENANT.into(),
        queue: QUEUE.into(),
        cfg: queue_config(BASE_US),
    });
    for pid in 1..=6u64 {
        setup.push(Effect::PartitionCreate {
            pid,
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            partition: format!("p{pid}"),
            uuid: [pid as u8; 16],
            created_at_us: BASE_US + 1,
        });
    }
    a.apply(&Build::new(BASE_US + 1, 1, 10).cmd(setup).at(2, 1))
        .expect("setup");

    // Append counts: [3, 4, 2, 5, 1, 2] = 17 messages total.
    let counts = [3u32, 4, 2, 5, 1, 2];
    let mut next_idx = 3u64;
    for (i, &c) in counts.iter().enumerate() {
        let pid = (i + 1) as u64;
        a.apply(
            &Build::new(BASE_US + 10 + i as i64, 7, 100 + i as u64 * 10)
                .cmd(vec![Effect::Append {
                    pid,
                    bucket: 1,
                    base_offset: 0,
                    count: c,
                    created_at_us: BASE_US + 10 + i as i64,
                    hashes: hashes(50 + pid * 10, c),
                    blob: vec![7; 64 * c as usize],
                }])
                .at(next_idx, 1),
        )
        .expect("append");
        next_idx += 1;
    }

    // Watermarks: evict 2 of 3 from pid 1, and all 4 from pid 2 (total -6 => 11).
    a.apply(
        &Build::new(BASE_US + 50, 7, 200)
            .cmd(vec![
                Effect::Watermark {
                    pid: 1,
                    log_start: 2,
                    txns_start: 2,
                    rows: None,
                },
                Effect::Watermark {
                    pid: 2,
                    log_start: 4,
                    txns_start: 4,
                    rows: None,
                },
            ])
            .at(next_idx, 1),
    )
    .expect("watermarks");
    next_idx += 1;

    // Direct PartitionDelete on pid 3 (2 retained => 9 left).
    a.apply(
        &Build::new(BASE_US + 60, 7, 210)
            .cmd(vec![Effect::PartitionDelete { pid: 3 }])
            .at(next_idx, 1),
    )
    .expect("direct delete");
    next_idx += 1;

    // Chunked GarbageAdd on pid 4 (5 retained => 4 left: 1 on p1, 0 on p2, 1 on p5, 2 on p6).
    // Note: DeleteChunk has NOT finished yet!
    a.apply(
        &Build::new(BASE_US + 70, 7, 220)
            .cmd(vec![Effect::GarbageAdd {
                pids: vec![4],
                scope: GarbageScope::Queue,
                deleted_at_us: BASE_US + 70,
            }])
            .at(next_idx, 1),
    )
    .expect("garbage add");
    next_idx += 1;

    // Durable commit + trim cache so EVERY surviving partition leaves RAM.
    a.durable_point().expect("durable");
    store.trim_cache();
    assert!(!store.cache_whole(), "cache evicted");
    for pid in [1u64, 2, 5, 6] {
        assert!(
            store
                .peek(Keyspace::Partitions, &keys::pid_key(pid))
                .is_none(),
            "pid {pid} must be cold on disk before GroupUpsert"
        );
    }

    // Register a new `all` group: must inherit exact 4 WITHOUT loading any cold partition row.
    let mut meta = group_meta(0, BASE_US + 100);
    meta.mode = SubscriptionMode::All;
    a.apply(
        &Build::new(BASE_US + 100, 7, 230)
            .cmd(vec![Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: "late".into(),
                meta: meta.clone(),
            }])
            .at(next_idx, 1),
    )
    .expect("register late");
    next_idx += 1;
    a.commit().expect("commit");

    // Surviving partitions must STILL be cold (never touched by inherit_backlog).
    for pid in [1u64, 2, 5, 6] {
        assert!(
            store
                .peek(Keyspace::Partitions, &keys::pid_key(pid))
                .is_none(),
            "O(1) inherit_backlog must not read cold partition pid {pid}"
        );
    }
    store
        .read(|r| {
            assert_eq!(
                r.counter_at(&keys::counter_group(
                    TENANT,
                    QUEUE,
                    "late",
                    Counter::Pending
                ))?,
                4,
                "exact retained backlog after watermarks, direct delete, and pending garbage"
            );
            Ok(())
        })
        .expect("read late");

    // Now finish DeleteChunk for pid 4 and register a second `all` group:
    // must still inherit 4 (no double-counting when partition_delete runs).
    a.apply(
        &Build::new(BASE_US + 110, 7, 240)
            .cmd(vec![Effect::DeleteChunk {
                pids: vec![4],
                scope: GarbageScope::Queue,
                resume: Vec::new(),
                limit: 1024,
            }])
            .at(next_idx, 1),
    )
    .expect("delete chunk");
    next_idx += 1;
    a.apply(
        &Build::new(BASE_US + 120, 7, 250)
            .cmd(vec![Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: "late2".into(),
                meta,
            }])
            .at(next_idx, 1),
    )
    .expect("register late2");
    a.commit().expect("commit2");
    store
        .read(|r| {
            assert_eq!(
                r.counter_at(&keys::counter_group(
                    TENANT,
                    QUEUE,
                    "late2",
                    Counter::Pending
                ))?,
                4,
                "DeleteChunk tail must not double-count Evicted"
            );
            Ok(())
        })
        .expect("read late2");

    drop(a);
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn upgraded_queue_with_pre_existing_retention_inherits_exact_backlog_and_backfills_retained() {
    // Regression: an existing queue whose retention ALREADY deleted messages
    // before upgrading to VERSION_10 has no `Counter::Retained` row yet. Its
    // first `all` group registration after upgrade must NOT overcount by
    // pre-upgrade evictions (`Pushed - 0`); it computes the exact retained
    // count once, backfills `Counter::Retained`, and every later `all` group
    // answers in O(1) without touching cold partitions.
    let dir = std::env::temp_dir().join(format!(
        "queen-apply-upgraded-inherit-{}",
        std::process::id(),
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let store = Arc::new(
        HeedStore::open(
            &dir.join("store"),
            &StoreOpts {
                map_bytes: Some(64 << 20),
                cache_bytes: 1,
                ..Default::default()
            },
        )
        .expect("store"),
    );
    let (mut a, _) = Applier::open(
        store.as_ref(),
        &dir,
        cfg(),
        Arc::new(crate::rsm::apply::NoNotify),
    )
    .expect("open");

    // Pre-upgrade (VERSION_8): create queue + 2 partitions, push 10 msgs, evict 7 via Watermark.
    a.apply(
        &Build::new(BASE_US, 1, 1)
            .cmd(vec![Effect::ClusterVersionSet {
                version: u32::from(crate::rsm::effect::VERSION_8),
            }])
            .at(1, 1),
    )
    .expect("v8");
    a.apply(
        &Build::new(BASE_US + 1, 1, 10)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: queue_config(BASE_US),
                },
                Effect::PartitionCreate {
                    pid: 1,
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p1".into(),
                    uuid: [1u8; 16],
                    created_at_us: BASE_US + 1,
                },
                Effect::PartitionCreate {
                    pid: 2,
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p2".into(),
                    uuid: [2u8; 16],
                    created_at_us: BASE_US + 1,
                },
            ])
            .at(2, 1),
    )
    .expect("setup v8");
    a.apply(
        &Build::new(BASE_US + 10, 3, 20)
            .cmd(vec![
                Effect::Append {
                    pid: 1,
                    bucket: 1,
                    base_offset: 0,
                    count: 6,
                    created_at_us: BASE_US + 10,
                    hashes: hashes(100, 6),
                    blob: vec![5; 64 * 6],
                },
                Effect::Append {
                    pid: 2,
                    bucket: 1,
                    base_offset: 0,
                    count: 4,
                    created_at_us: BASE_US + 10,
                    hashes: hashes(200, 4),
                    blob: vec![5; 64 * 4],
                },
            ])
            .at(3, 1),
    )
    .expect("append v8");
    a.apply(
        &Build::new(BASE_US + 20, 3, 30)
            .cmd(vec![
                Effect::Watermark {
                    pid: 1,
                    log_start: 5, // 1 left
                    txns_start: 5,
                    rows: None,
                },
                Effect::Watermark {
                    pid: 2,
                    log_start: 2, // 2 left
                    txns_start: 2,
                    rows: None,
                },
            ])
            .at(4, 1),
    )
    .expect("watermark v8");
    a.commit().expect("commit v8");

    // Verify no Retained or Evicted row existed before upgrade.
    store
        .read(|r| {
            assert!(
                r.get_raw(
                    Keyspace::Counters,
                    &keys::counter_queue(TENANT, QUEUE, Counter::Retained),
                )?
                .is_none(),
                "pre-upgrade queue has no Retained counter yet"
            );
            Ok(())
        })
        .expect("check pre-upgrade");

    // Upgrade to VERSION_10 and register an `all` group: must inherit exact 3 (not 10!).
    a.apply(
        &Build::new(BASE_US + 30, 3, 40)
            .cmd(vec![Effect::ClusterVersionSet {
                version: u32::from(crate::rsm::effect::VERSION_10),
            }])
            .at(5, 1),
    )
    .expect("upgrade v10");
    let mut meta = group_meta(0, BASE_US + 40);
    meta.mode = SubscriptionMode::All;
    a.apply(
        &Build::new(BASE_US + 40, 3, 50)
            .cmd(vec![Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: "after-upgrade".into(),
                meta: meta.clone(),
            }])
            .at(6, 1),
    )
    .expect("register after-upgrade");
    a.commit().expect("commit g1");
    store
        .read(|r| {
            assert_eq!(
                r.counter_at(&keys::counter_group(
                    TENANT,
                    QUEUE,
                    "after-upgrade",
                    Counter::Pending
                ))?,
                3,
                "upgraded queue must inherit exact 3 retained, not 10 pushed"
            );
            assert_eq!(
                r.counter_at(&keys::counter_queue(TENANT, QUEUE, Counter::Retained))?,
                3,
                "Retained backfilled for future O(1) registrations"
            );
            Ok(())
        })
        .expect("read g1");

    // Subsequent appends (+2) and watermark (-1) update the backfilled Retained counter (3+2-1 = 4),
    // and a second `all` group inherits 4 in O(1) without touching cold partitions!
    a.apply(
        &Build::new(BASE_US + 50, 3, 60)
            .cmd(vec![Effect::Append {
                pid: 1,
                bucket: 1,
                base_offset: 6,
                count: 2,
                created_at_us: BASE_US + 50,
                hashes: hashes(300, 2),
                blob: vec![6; 128],
            }])
            .at(7, 1),
    )
    .expect("append post-backfill");
    a.apply(
        &Build::new(BASE_US + 60, 3, 70)
            .cmd(vec![Effect::Watermark {
                pid: 2,
                log_start: 3, // evicts 1 more
                txns_start: 3,
                rows: None,
            }])
            .at(8, 1),
    )
    .expect("watermark post-backfill");
    a.durable_point().expect("durable");
    store.trim_cache();
    assert!(store
        .peek(Keyspace::Partitions, &keys::pid_key(1))
        .is_none());
    assert!(store
        .peek(Keyspace::Partitions, &keys::pid_key(2))
        .is_none());

    a.apply(
        &Build::new(BASE_US + 70, 3, 80)
            .cmd(vec![Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: "after-upgrade-2".into(),
                meta,
            }])
            .at(9, 1),
    )
    .expect("register after-upgrade-2");
    a.commit().expect("commit g2");

    assert!(
        store
            .peek(Keyspace::Partitions, &keys::pid_key(1))
            .is_none(),
        "second all-group registration must stay O(1) without reading cold partitions"
    );
    assert!(
        store
            .peek(Keyspace::Partitions, &keys::pid_key(2))
            .is_none(),
        "second all-group registration must stay O(1) without reading cold partitions"
    );
    store
        .read(|r| {
            assert_eq!(
                r.counter_at(&keys::counter_group(
                    TENANT,
                    QUEUE,
                    "after-upgrade-2",
                    Counter::Pending
                ))?,
                4,
                "exact retained count after post-backfill append and watermark"
            );
            Ok(())
        })
        .expect("read g2");

    drop(a);
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sharded_apply_with_prewarm_on_cached_store_matches_one_thread() {
    // Regression: parallel follower pre-warming (`prewarm_run` + `warm_pool`)
    // on a partial Phase 5 store must produce the exact same state & counters
    // as single-threaded apply with caching off.
    let run = |tag: &str, cache_bytes: u64, shards: usize, warm_threads: usize| {
        let dir =
            std::env::temp_dir().join(format!("queen-apply-prewarm-{tag}-{}", std::process::id(),));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let store = Arc::new(
            HeedStore::open(
                &dir.join("store"),
                &StoreOpts {
                    map_bytes: Some(64 << 20),
                    cache_bytes,
                    ..Default::default()
                },
            )
            .expect("store"),
        );
        let acfg = ApplyConfig {
            apply_shards: shards,
            apply_shard_min: 1,
            apply_warm_threads: warm_threads,
            ..cfg()
        };
        let (mut a, _) = Applier::open(
            store.as_ref(),
            &dir,
            acfg,
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        a.apply(&setup_entry(32, &["g1"], queue_config(BASE_US)))
            .expect("setup");
        // Seed every partition, then evict them all from RAM.
        let mut seed = Vec::new();
        for pid in 1..=32u64 {
            seed.push(Effect::Append {
                pid,
                bucket: 1,
                base_offset: 0,
                count: 2,
                created_at_us: BASE_US + 10,
                hashes: hashes(1000 + pid * 10, 2),
                blob: vec![1; 128],
            });
        }
        a.apply(&Build::new(BASE_US + 10, 33, 100).cmd(seed).at(2, 1))
            .expect("seed");
        a.durable_point().expect("durable");
        store.trim_cache();
        // Now apply a wide cold batch (triggers prewarm_run on the cached store).
        let mut batch = Vec::new();
        for pid in 1..=32u64 {
            batch.push(Effect::Append {
                pid,
                bucket: 1,
                base_offset: 2,
                count: 3,
                created_at_us: BASE_US + 20,
                hashes: hashes(2000 + pid * 10, 3),
                blob: vec![2; 192],
            });
        }
        a.apply(&Build::new(BASE_US + 20, 33, 200).cmd(batch).at(3, 1))
            .expect("cold batch");
        a.durable_point().expect("durable2");
        let digest = store
            .read(|r| {
                let mut summary = Vec::new();
                for pid in 1..=32u64 {
                    let p = r.partition(pid)?.expect("part");
                    let pushed = r.partition_counter(pid, Counter::Pushed)?;
                    let bytes = r.partition_counter(pid, Counter::RetainedBytes)?;
                    summary.push((pid, p.last_offset, pushed, bytes));
                }
                let q_pushed =
                    r.counter_at(&keys::counter_queue(TENANT, QUEUE, Counter::Pushed))?;
                let g_pend =
                    r.counter_at(&keys::counter_group(TENANT, QUEUE, "g1", Counter::Pending))?;
                Ok((summary, q_pushed, g_pend))
            })
            .expect("read");
        drop(a);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
        digest
    };
    let expected = run("ref", 0, 1, 0);
    let actual = run("prewarm", 1, 4, 4);
    assert_eq!(actual, expected);
}

/// The queue, its groups and `parts` partitions, in one entry at index 1.
fn setup_entry(parts: u64, groups: &[&str], qc: QueueConfig) -> Committed {
    let mut effects = vec![Effect::QueueUpsert {
        tenant: TENANT.into(),
        queue: QUEUE.into(),
        cfg: qc,
    }];
    for (i, g) in groups.iter().enumerate() {
        effects.push(Effect::GroupUpsert {
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            group: (*g).into(),
            meta: group_meta(i as u64, BASE_US),
        });
    }
    for p in 0..parts {
        effects.push(Effect::PartitionCreate {
            pid: 1 + p,
            uuid: uuid(1 + p),
            tenant: TENANT.into(),
            queue: QUEUE.into(),
            partition: format!("p{p}"),
            created_at_us: BASE_US,
        });
    }
    Build::new(BASE_US, 1, 0).cmd(effects).at(1, 1)
}

// ---------------------------------------------------------------------------
// The async durable point: apply takes the cut,
// another thread writes it, and only the written cut is durable
// ---------------------------------------------------------------------------

/// Roll enough 8 KiB files on pid 1 that retention can free sealed ones, and
/// return the next index.
fn some_appends(a: &mut Applier<'_, HeedStore>) -> u64 {
    a.apply(
        &Build::new(BASE_US, 1, 0)
            .cmd(vec![Effect::PartitionCreate {
                pid: 1,
                uuid: uuid(1),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p0".into(),
                created_at_us: BASE_US,
            }])
            .at(1, 1),
    )
    .expect("apply");
    let mut index = 2u64;
    for n in 0..24u64 {
        a.apply(
            &Build::new(BASE_US + 10 + n as i64, 2, 100 + n * 10)
                .cmd(vec![Effect::Append {
                    pid: 1,
                    bucket: 1,
                    base_offset: n,
                    count: 1,
                    created_at_us: BASE_US + 10 + n as i64,
                    hashes: hashes(500 + n, 1),
                    blob: vec![9; 700],
                }])
                .at(index, 1),
        )
        .expect("apply");
        index += 1;
    }
    index
}

#[test]
fn an_async_point_is_durable_only_once_its_cut_is_written() {
    use crate::rsm::apply::PointStart;
    let dir = tmp_dir("ckpt-async");
    let mut node = Node::at(dir.clone());
    let (mut a, _) = open_at(&node);
    let mut index = some_appends(&mut a);
    a.durable_point().expect("durable point");
    let durable_before = a.durable_index();

    // Retention takes every message.
    a.apply(
        &Build::new(BASE_US + 1000, 2, 9000)
            .cmd(vec![Effect::Watermark {
                pid: 1,
                log_start: 24,
                txns_start: 24,
                rows: None,
            }])
            .at(index, 1),
    )
    .expect("apply");
    index += 1;

    // First half: the cut. Nothing is durable yet.
    let (mut cut, at) = match a.begin_checkpoint().expect("begin") {
        PointStart::Cut(cut, at) => (cut, at),
        PointStart::Inline(_) => panic!("an all-RAM store cuts"),
    };
    assert_eq!(at, index - 1);
    assert!(a.checkpoint_in_flight());
    assert_eq!(a.durable_index(), durable_before);

    // Apply carries on while the cut is written.
    a.apply(
        &Build::new(BASE_US + 2000, 2, 9100)
            .cmd(vec![Effect::Append {
                pid: 1,
                bucket: 1,
                base_offset: 24,
                count: 1,
                created_at_us: BASE_US + 2000,
                hashes: hashes(900, 1),
                blob: vec![7; 100],
            }])
            .at(index, 1),
    )
    .expect("apply while the cut is written");
    index += 1;

    // Second half: the thread wrote it.
    node.store().write_cut(&mut cut).expect("write the cut");
    drop(cut);
    a.checkpoint_done(at, Ok(())).expect("done");
    assert!(!a.checkpoint_in_flight());
    assert_eq!(a.durable_index(), at);

    // A crash now: the node reopens AT the cut (the entry applied after it is
    // not in the checkpoint), and replaying that entry brings it back level.
    let digest_at_cut_plus_one = node.digest();
    drop(a);
    node.close();
    let node = Node::at(dir.clone());
    let (mut b, rec) = open_at(&node);
    assert_eq!(rec.applied_index, at);
    assert_eq!(rec.durable_index, at);
    b.apply(
        &Build::new(BASE_US + 2000, 2, 9100)
            .cmd(vec![Effect::Append {
                pid: 1,
                bucket: 1,
                base_offset: 24,
                count: 1,
                created_at_us: BASE_US + 2000,
                hashes: hashes(900, 1),
                blob: vec![7; 100],
            }])
            .at(index - 1, 1),
    )
    .expect("replay the entry after the cut");
    assert_eq!(
        node.digest(),
        digest_at_cut_plus_one,
        "the reopened node plus the replayed tail is the node that crashed"
    );
}

#[test]
fn an_async_point_whose_cut_fails_reports_nothing_and_stops_the_node() {
    use crate::rsm::apply::PointStart;
    let node = Node::new("ckpt-async-fail");
    let (mut a, _) = open_at(&node);
    let index = some_appends(&mut a);
    let durable_before = a.durable_index();
    let (mut cut, at) = match a.begin_checkpoint().expect("begin") {
        PointStart::Cut(cut, at) => (cut, at),
        PointStart::Inline(_) => panic!("an all-RAM store cuts"),
    };
    node.store().fail_next_sync();
    let e = node.store().write_cut(&mut cut).unwrap_err();
    node.store().restore_cut(cut);
    let refused = a.checkpoint_done(at, Err(e)).unwrap_err();
    assert!(refused.lost_durable_point(), "{refused}");
    assert_eq!(
        a.durable_index(),
        durable_before,
        "no durable index reported"
    );
    assert_eq!(a.stats().durable_points_failed, 1);
    // The node stops: nothing else is applied.
    let next = a.apply(
        &Build::new(BASE_US + 3000, 2, 9500)
            .cmd(vec![Effect::Append {
                pid: 1,
                bucket: 1,
                base_offset: 24,
                count: 1,
                created_at_us: BASE_US + 3000,
                hashes: hashes(950, 1),
                blob: vec![1; 10],
            }])
            .at(index, 1),
    );
    assert!(
        next.is_err(),
        "a node whose durable point failed applies nothing"
    );
}

// ---------------------------------------------------------------------------
// B07: the retained length rides on the txns row
// ---------------------------------------------------------------------------

/// Setup and appends for [`the_retained_length_is_kept_on_the_txns_row`]:
/// one queue, one group, two partitions, `frames` appends of 1-3 messages
/// each. `payload_free` hands the append its 4-byte retained length (what the
/// log writer gives apply live and on replay), else the payload itself.
fn b07_entries(frames: u64, payload_free: bool) -> Vec<Committed> {
    let mut out = vec![Build::new(BASE_US, 1, 0)
        .cmd(vec![
            Effect::QueueUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                cfg: queue_config(BASE_US),
            },
            Effect::GroupUpsert {
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                group: "g1".into(),
                meta: group_meta(0, BASE_US),
            },
            Effect::PartitionCreate {
                pid: 1,
                uuid: uuid(1),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p0".into(),
                created_at_us: BASE_US,
            },
            Effect::PartitionCreate {
                pid: 2,
                uuid: uuid(2),
                tenant: TENANT.into(),
                queue: QUEUE.into(),
                partition: "p1".into(),
                created_at_us: BASE_US,
            },
        ])
        .at(1, 1)];
    let mut next = [0u64; 3];
    for i in 0..frames {
        let pid = 1 + i % 2;
        let count = 1 + (i % 3) as u32;
        let payload = vec![0x5Au8; 30 + i as usize];
        let blob = if payload_free {
            (retained_len(count, payload.len()) as u32)
                .to_le_bytes()
                .to_vec()
        } else {
            payload
        };
        let now = BASE_US + 10 + i as i64;
        out.push(
            Build::new(now, 3, 100 + i * 10)
                .cmd(vec![Effect::Append {
                    pid,
                    bucket: pid as u16,
                    base_offset: next[pid as usize],
                    count,
                    created_at_us: now,
                    hashes: hashes(1000 + i, count),
                    blob,
                }])
                .at(2 + i, 1),
        );
        next[pid as usize] += count as u64;
    }
    // Retention passes everything, payload and hash lists, in two steps.
    let now = BASE_US + 1_000_000;
    let mut idx = 2 + frames;
    for (log, txns) in [(0.5f64, 0.25f64), (1.0, 1.0)] {
        let mut effects = Vec::new();
        for pid in 1..=2u64 {
            let end = next[pid as usize];
            let log_start = (end as f64 * log) as u64;
            let txns_start = ((end as f64 * txns) as u64).min(log_start);
            effects.push(Effect::Watermark {
                pid,
                log_start,
                txns_start,
                rows: None,
            });
        }
        out.push(
            Build::new(now + idx as i64, 3, 10_000 + idx * 10)
                .cmd(effects)
                .at(idx, 1),
        );
        idx += 1;
    }
    out
}

fn retained(node: &Node) -> (i64, i64, i64, i64) {
    node.store()
        .read(|r| {
            Ok((
                r.partition_counter(1, Counter::RetainedBytes)?,
                r.partition_counter(2, Counter::RetainedBytes)?,
                r.queue_counter(TENANT, QUEUE, Counter::RetainedBytes)?,
                r.tenant_counter(TENANT, Counter::RetainedBytes)?,
            ))
        })
        .expect("read")
}

#[test]
fn the_retained_length_is_kept_on_the_txns_row() {
    let frames = 40u64;
    let entries = b07_entries(frames, true);
    let (appends, retention) = entries.split_at(entries.len() - 2);

    // The entries as the log writer hands them over: lengths, no payloads.
    let node = Node::new("b07-live");
    // The same entries with their payloads in them: the same bytes count.
    let whole = Node::new("b07-whole");
    let whole_entries = b07_entries(frames, false);
    {
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        let (mut b, _) = Applier::open(
            whole.store(),
            whole.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        for c in appends {
            a.apply(c).expect("apply");
        }
        for c in &whole_entries[..appends.len()] {
            b.apply(c).expect("apply");
        }
        a.commit().expect("commit");
        b.commit().expect("commit");

        // No `seg_loc` row; every append's length is on its txns row, and it is
        // what `RetainedBytes` counted.
        node.store()
            .read(|r| {
                assert_eq!(r.count(Keyspace::SegLoc)?, 0, "no seg_loc rows");
                let mut lens = 0i64;
                let mut rows = 0u64;
                r.scan_raw(Keyspace::Txns, &[], &[], usize::MAX, &mut |_k, v| {
                    lens += dedup::TxnsRow::retained_len_of(v).expect("a v2 txns row") as i64;
                    rows += 1;
                    true
                })?;
                assert_eq!(rows, frames);
                let q = r.queue_counter(TENANT, QUEUE, Counter::RetainedBytes)?;
                assert_eq!(lens, q, "the txns rows carry what RetainedBytes counted");
                Ok(())
            })
            .expect("read");
        assert_eq!(
            retained(&node),
            retained(&whole),
            "a payload and its length count the same"
        );
        assert!(retained(&node).2 > 0);

        for (c, d) in retention.iter().zip(&whole_entries[appends.len()..]) {
            a.apply(c).expect("apply");
            b.apply(d).expect("apply");
            a.commit().expect("commit");
            b.commit().expect("commit");
            assert_eq!(retained(&node), retained(&whole), "after a watermark");
        }
        settle(&mut a);
        settle(&mut b);
    }
    assert_eq!(
        retained(&node),
        (0, 0, 0, 0),
        "retention gave every byte back"
    );
    node.store()
        .read(|r| {
            assert_eq!(r.count(Keyspace::SegLoc)?, 0);
            assert_eq!(r.count(Keyspace::Txns)?, 0, "the hash lists expired");
            Ok(())
        })
        .expect("read");
    // The same counters and the same (v2) txns rows.
    assert_eq!(
        node.digest(),
        whole.digest(),
        "first at {:?}",
        node.digest().first_difference(&whole.digest())
    );
}

#[test]
fn a_frame_an_older_build_wrote_gives_its_bytes_back_from_seg_loc() {
    // An older build wrote a v1 txns row and a `seg_loc` row holding only the
    // length per append. Rewrite this node's rows to that shape, then let
    // retention pass them: the length comes from `seg_loc`.
    let entries = b07_entries(12, true);
    let (appends, retention) = entries.split_at(entries.len() - 2);
    let node = Node::new("b07-old");
    {
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("open");
        for c in appends {
            a.apply(c).expect("apply");
        }
        a.durable_point().expect("durable point");
    }
    let before = retained(&node);
    {
        use crate::rsm::store::{TypedWrites, Writes};
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        node.store()
            .read(|r| {
                r.scan_raw(Keyspace::Txns, &[], &[], usize::MAX, &mut |k, v| {
                    rows.push((k.to_vec(), v.to_vec()));
                    true
                })?;
                Ok(())
            })
            .expect("read");
        let mut w = node.store().write().expect("write");
        // Every other frame becomes an old one: v1 row plus sentinel.
        for (i, (k, v)) in rows.iter().enumerate() {
            if i % 2 == 1 {
                continue;
            }
            let len = dedup::TxnsRow::retained_len_of(v).expect("v2");
            w.put_raw(Keyspace::Txns, k, &v[..v.len() - dedup::TXNS_LEN_TAIL])
                .expect("put");
            let pid = keys::pid_of(k).expect("pid");
            let base = keys::txns_base_of(k).expect("base");
            w.put_seg_loc(
                pid,
                base,
                &crate::rsm::store::rows::SegLocRow {
                    bucket: pid as u16,
                    file_id: 0,
                    offset: 0,
                    len,
                },
            )
            .expect("seg_loc");
        }
        w.durable_commit().expect("durable");
    }
    {
        let (mut a, _) = Applier::open(
            node.store(),
            node.path(),
            cfg(),
            Arc::new(crate::rsm::apply::NoNotify),
        )
        .expect("reopen");
        assert_eq!(retained(&node), before);
        for c in retention {
            a.apply(c).expect("apply");
        }
        settle(&mut a);
    }
    assert_eq!(
        retained(&node),
        (0, 0, 0, 0),
        "old and new frames both gave back"
    );
    node.store()
        .read(|r| {
            assert_eq!(r.count(Keyspace::SegLoc)?, 0, "the old sentinels expired");
            Ok(())
        })
        .expect("read");
}

#[test]
fn adaptive_checkpoint_spacing_adds_bounded_breathing_gap_only_when_slow() {
    use crate::rsm::apply::next_checkpoint_floor;
    let now = std::time::Instant::now();
    // Fast checkpoint (< durable_every_ms): no extra delay.
    assert_eq!(
        next_checkpoint_floor(now, Duration::from_millis(80), 250),
        None
    );
    // Disabled period (0): no extra delay.
    assert_eq!(
        next_checkpoint_floor(now, Duration::from_millis(500), 0),
        None
    );
    // Slow checkpoint (>= durable_every_ms): breathing gap equals write_dur.
    assert_eq!(
        next_checkpoint_floor(now, Duration::from_millis(650), 250),
        Some(now + Duration::from_millis(650))
    );
    // Very slow checkpoint: breathing gap capped at 2 s.
    assert_eq!(
        next_checkpoint_floor(now, Duration::from_secs(7), 250),
        Some(now + Duration::from_secs(2))
    );
}

#[test]
fn moving_cut_reduces_retained_counter_for_skipping_move() {
    use crate::rsm::moving::Cut;
    let node = Node::new("cut-retained");
    let (mut a, _) = open_at(&node);
    a.apply(
        &Build::new(BASE_US, 1, 1)
            .cmd(vec![Effect::ClusterVersionSet {
                version: u32::from(crate::rsm::effect::VERSION_10),
            }])
            .at(1, 1),
    )
    .expect("v10");
    a.apply(
        &Build::new(BASE_US + 1, 1, 10)
            .cmd(vec![
                Effect::QueueUpsert {
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    cfg: queue_config(BASE_US),
                },
                Effect::PartitionCreate {
                    pid: 1,
                    uuid: uuid(1),
                    tenant: TENANT.into(),
                    queue: QUEUE.into(),
                    partition: "p1".into(),
                    created_at_us: BASE_US + 1,
                },
            ])
            .at(2, 1),
    )
    .expect("setup");
    a.apply(
        &Build::new(BASE_US + 10, 2, 20)
            .cmd(vec![Effect::Append {
                pid: 1,
                bucket: 1,
                base_offset: 0,
                count: 10,
                created_at_us: BASE_US + 10,
                hashes: hashes(900, 10),
                blob: vec![3; 640],
            }])
            .at(3, 1),
    )
    .expect("append");
    a.commit().expect("commit");

    let ret_key = keys::counter_queue(TENANT, QUEUE, Counter::Retained);
    let cut_retained = node
        .store()
        .read(|r| {
            let raw = r
                .get_raw(Keyspace::Counters, &ret_key)?
                .expect("Counter::Retained present");
            assert_eq!(crate::rsm::store::rows::i64_decode(raw).unwrap(), 10);
            // Cut pid 1 at floor 6 (skipping offsets 0..6 => 4 messages remain).
            let cut = Cut::new(r, &[(1, 6)])?;
            let rewritten = cut.row(Keyspace::Counters, &ret_key, raw);
            Ok(crate::rsm::store::rows::i64_decode(&rewritten).unwrap())
        })
        .expect("cut");
    assert_eq!(
        cut_retained, 4,
        "skipping move must reduce Counter::Retained by cut_msgs so target all-groups inherit exact post-cut backlog"
    );
}
