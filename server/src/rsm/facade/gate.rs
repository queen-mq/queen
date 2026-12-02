//! The write gate (2.12): one check of "may this node take new data now?"
//! shared by every path a command that adds data reaches the store by.
//!
//! Until 2.12 the two limits that refuse new data lived at the edge of the
//! node that RECEIVED the request: the memory guard is an HTTP middleware
//! (`handlers::raft::memory_guard`), the disk gate (§11.8) a check in
//! `RaftFacade::submit` and `push_resolve`. With client offload a follower
//! prepares its clients' commands and the leader only plans them, so the
//! leader's limits never saw them. Measured on 2026-11-30: leader disk 87%
//! full, its own clients got 172/172 `507`, the followers' clients 344/344
//! accepted; at the hard memory level ~20,000 messages came in through the
//! followers in ~12 s, then the kernel killed the leader. In-process callers
//! (the Kafka facade, the Postgres connector, the embedded API) skipped the
//! HTTP memory guard too.
//!
//! The gate is checked:
//! - on the leader, for a command a follower forwarded, BEFORE the leader's
//!   admission budget (where the command would wait with its bytes already in
//!   the leader's memory): `remote::submit_local`;
//! - on the node itself, in `RaftFacade::submit` and `push_resolve`, which is
//!   where the in-process callers end.
//!
//! On the leader it also refuses new data while fewer than a quorum of
//! voters (itself included) can take it: each second it asks the others
//! their storage health ([`spawn_member_health`],
//! `rsm/replicator/raft/health.rs`), and a commit that needs a quorum of
//! critically full disks or of nodes at their hard memory level is refused
//! at once instead of waited for.
//!
//! A refused command did not run: `429` + `Retry-After` for memory, `507` for
//! disk, both of which a 2.11 follower decodes (`remote::decode_reply`). A
//! RETRY of a command that already committed is let through: the planner
//! answers it from its request-id record (I6), and a refusal would tell the
//! caller "not stored" about a command that was.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};

use super::RsmError;
use crate::rsm::batcher::Command;
use crate::rsm::consume::Engine;

/// Where a command came from, for the refusal counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    /// This node's own clients and in-process callers.
    Local = 0,
    /// A follower's prepared command, on the leader.
    Forwarded = 1,
}

/// Why the gate refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    Memory = 0,
    Disk = 1,
    /// Fewer than a quorum of voters can take new data ([`quorum_verdict`]).
    Quorum = 2,
}

/// Refusals by `[origin][cause]`, for `queen_write_gate_refused_total`.
static REFUSED: [[AtomicU64; 3]; 2] = [
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
];
/// The leader's last quorum verdict ([`QUORUM_OK`] ...) and how many voters
/// could take new data then, for the gauges.
static QUORUM_VERDICT: AtomicU8 = AtomicU8::new(QUORUM_OK);
static QUORUM_HEALTHY: AtomicU64 = AtomicU64::new(0);
static QUORUM_VOTERS: AtomicU64 = AtomicU64::new(0);
/// The disk gate's last verdict on this process (any group full: 1), and
/// how many times it was measured.
static DISK_FULL: AtomicBool = AtomicBool::new(false);
static DISK_CHECKS: AtomicU64 = AtomicU64::new(0);
/// The last measured disk and map use, in tenths of a percent.
static DISK_PERMILLE: AtomicU64 = AtomicU64::new(0);
static MAP_PERMILLE: AtomicU64 = AtomicU64::new(0);

/// What the gauges read ([`crate::metrics`]).
pub(crate) struct GateStats {
    /// `[origin][cause]`: Local/Forwarded x Memory/Disk/Quorum.
    pub refused: [[u64; 3]; 2],
    pub quorum_verdict: u8,
    pub quorum_healthy: u64,
    pub quorum_voters: u64,
    pub disk_full: bool,
    pub disk_checks: u64,
    pub disk_permille: u64,
    pub map_permille: u64,
}

pub(crate) fn stats() -> GateStats {
    let r = |o: usize, c: usize| REFUSED[o][c].load(Ordering::Relaxed);
    GateStats {
        refused: [[r(0, 0), r(0, 1), r(0, 2)], [r(1, 0), r(1, 1), r(1, 2)]],
        quorum_verdict: QUORUM_VERDICT.load(Ordering::Relaxed),
        quorum_healthy: QUORUM_HEALTHY.load(Ordering::Relaxed),
        quorum_voters: QUORUM_VOTERS.load(Ordering::Relaxed),
        disk_full: DISK_FULL.load(Ordering::Relaxed),
        disk_checks: DISK_CHECKS.load(Ordering::Relaxed),
        disk_permille: DISK_PERMILLE.load(Ordering::Relaxed),
        map_permille: MAP_PERMILLE.load(Ordering::Relaxed),
    }
}

type Probe<T> = Arc<dyn Fn() -> T + Send + Sync>;

/// The disk gate's settings (§11.8).
pub(crate) struct DiskCfg {
    /// Off in unit tests (`RaftFacade::open`): host fullness stays out of them.
    pub enabled: bool,
    /// `QUEEN_RAFT_DISK_CHECK_MS` (default 100): how old a verdict may be.
    pub interval_us: i64,
    /// `QUEEN_RAFT_DISK_HIGH_PCT` (85): full from here...
    pub high_pct: f64,
    /// `QUEEN_RAFT_DISK_LOW_PCT` (80): ...until back under this.
    pub low_pct: f64,
}

/// One node's (one raft group's) write gate. Shared (`Arc`) by the facade and
/// the leader's handler of forwarded commands.
pub(crate) struct WriteGate {
    disk: DiskCfg,
    /// The data directory's file system, in percent used.
    disk_pct: Probe<f64>,
    /// The worst LMDB map use (the store's, the traces'), in percent.
    map_pct: Probe<f64>,
    full: AtomicBool,
    checked_at_us: AtomicI64,
    /// A test's memory level ([`WriteGate::set_memory_probe`]); the memory
    /// guard's otherwise. A `OnceLock`: one atomic load on the normal path.
    memory: OnceLock<Probe<u8>>,
    /// A test's disk verdict ([`WriteGate::set_disk_probe`]).
    disk_override: OnceLock<Probe<bool>>,
    /// The leader's verdict on its voters ([`quorum_verdict`]), kept by
    /// [`spawn_member_health`]; [`QUORUM_OK`] on a follower.
    quorum: AtomicU8,
}

/// A put no larger than this that replaces a row that exists (`expect` of a
/// version) is not new data for the memory check: a lock's or a semaphore's
/// renewal is such a put (`locks.rs`), and a renewal is never refused.
const REPLACE_PUT_MAX_BYTES: usize = 4096;

/// Whether the MEMORY check applies to `cmd`: it adds data
/// ([`Command::grows_storage`]), and it is not only the renewal of rows that
/// exist. The disk check keeps `grows_storage` as it is, as in 2.11.
pub(crate) fn adds_data(cmd: &Command) -> bool {
    use crate::rsm::planner::KvOp;
    if !cmd.grows_storage() {
        return false;
    }
    match cmd {
        Command::Kv(c) => !c.ops.iter().all(|op| match op {
            KvOp::Put { expect, value, .. } => {
                expect.is_some_and(|v| v > 0) && value.len() <= REPLACE_PUT_MAX_BYTES
            }
            KvOp::Incr { .. } => false,
            _ => true,
        }),
        _ => true,
    }
}

impl WriteGate {
    pub(crate) fn new(disk: DiskCfg, disk_pct: Probe<f64>, map_pct: Probe<f64>) -> WriteGate {
        WriteGate {
            disk,
            disk_pct,
            map_pct,
            full: AtomicBool::new(false),
            checked_at_us: AtomicI64::new(0),
            memory: OnceLock::new(),
            disk_override: OnceLock::new(),
            quorum: AtomicU8::new(QUORUM_OK),
        }
    }

    /// The gate of a node whose data lives in `dir`, with `store` and `traces`
    /// as its LMDB maps.
    pub(crate) fn for_node(
        disk: DiskCfg,
        dir: PathBuf,
        store: Arc<crate::rsm::store::HeedStore>,
        traces: Arc<crate::rsm::traces::TraceStore>,
    ) -> WriteGate {
        use crate::rsm::store::Store;
        let _ = DATA_DIR.set(dir.clone());
        // A node whose disk gate is off (unit tests) never reports its disk
        // critical either.
        let _ = CRITICAL_PCT.set(if disk.enabled {
            disk_critical_pct().max(disk.high_pct)
        } else {
            f64::INFINITY
        });
        // Weak: the gate lives as long as the facade (and its member-health
        // task), and must not keep the store or the trace store open. Holding
        // them made every facade's shutdown wait out its whole grace for them
        // (5 s a node) and leave them open.
        let (store, traces) = (Arc::downgrade(&store), Arc::downgrade(&traces));
        WriteGate::new(
            disk,
            Arc::new(move || filesystem_used_pct(&dir).unwrap_or(0.0)),
            // The trace environment has a map of its own: the worse one gates.
            Arc::new(move || {
                let store = store.upgrade().map_or(0.0, |s| s.map_usage().pct());
                let traces = traces.upgrade().map_or(0.0, |t| t.map_usage().pct());
                store.max(traces)
            }),
        )
    }

    /// A test's memory level instead of [`crate::memguard::level`] (tests run
    /// in threads of one process: the guard's global level is never set
    /// from one). Only the first call counts.
    pub(crate) fn set_memory_probe(&self, p: Probe<u8>) {
        let _ = self.memory.set(p);
    }

    /// A test's disk verdict instead of the measured one.
    pub(crate) fn set_disk_probe(&self, p: Probe<bool>) {
        let _ = self.disk_override.set(p);
    }

    /// The memory guard's level on this node (a test's probe when it set
    /// one).
    pub(crate) fn memory_level(&self) -> u8 {
        match self.memory.get() {
            Some(p) => p(),
            None => crate::memguard::level(),
        }
    }

    /// Whether the node is at the memory guard's hard level.
    pub(crate) fn memory_hard(&self) -> bool {
        self.memory_level() >= crate::memguard::LEVEL_HARD
    }

    /// The disk gate (§11.8): the data directory's file system or an LMDB map
    /// over the high mark, until both are back under the low one. Measured at
    /// most every `QUEEN_RAFT_DISK_CHECK_MS`, by one caller at a time; the
    /// others read the last verdict (no statvfs storm).
    pub(crate) fn disk_full(&self) -> bool {
        if let Some(p) = self.disk_override.get() {
            return p();
        }
        if !self.disk.enabled {
            return false;
        }
        let now = wall_micros();
        let checked = self.checked_at_us.load(Ordering::Acquire);
        if now.saturating_sub(checked) < self.disk.interval_us {
            return self.full.load(Ordering::Relaxed);
        }
        if self
            .checked_at_us
            .compare_exchange(checked, now, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return self.full.load(Ordering::Relaxed);
        }
        let map_pct = (self.map_pct)();
        let disk_pct = (self.disk_pct)();
        let was_full = self.full.load(Ordering::Relaxed);
        let full = if was_full {
            map_pct >= crate::rsm::store::MAP_LOW_PCT || disk_pct >= self.disk.low_pct
        } else {
            map_pct >= crate::rsm::store::MAP_HIGH_PCT || disk_pct >= self.disk.high_pct
        };
        if full != was_full {
            self.full.store(full, Ordering::Relaxed);
            tracing::warn!(target:"rsm", full, map_pct, disk_pct, "raft storage pressure changed");
        }
        DISK_CHECKS.fetch_add(1, Ordering::Relaxed);
        DISK_FULL.store(full, Ordering::Relaxed);
        DISK_PERMILLE.store((disk_pct * 10.0) as u64, Ordering::Relaxed);
        MAP_PERMILLE.store((map_pct * 10.0) as u64, Ordering::Relaxed);
        crate::rsm::dashboard::set_storage_full(full);
        full
    }

    /// The last verdict, without measuring.
    pub(crate) fn last_full(&self) -> bool {
        self.full.load(Ordering::Relaxed)
    }

    /// Why this node would refuse new data now, if it would: the disk first
    /// (a `507` stays true for minutes), then memory. `None` for a command
    /// that adds nothing.
    pub(crate) fn refusal(&self, cmd: &Command) -> Option<(Cause, RsmError)> {
        // Pops, acks, renewals and deletes leave here: one match.
        if !cmd.grows_storage() {
            return None;
        }
        if self.disk_full() {
            return Some((Cause::Disk, RsmError::StorageFull));
        }
        if self.memory_hard() && adds_data(cmd) {
            return Some((Cause::Memory, overloaded()));
        }
        match self.quorum.load(Ordering::Relaxed) {
            QUORUM_OK => None,
            QUORUM_DISK => Some((Cause::Quorum, RsmError::StorageFull)),
            _ if adds_data(cmd) => Some((Cause::Quorum, overloaded())),
            _ => None,
        }
    }

    /// Set the leader's verdict on its voters (tests, [`spawn_member_health`]).
    pub(crate) fn set_quorum_verdict(&self, v: u8) {
        self.quorum.store(v, Ordering::Relaxed);
    }

    /// [`WriteGate::refusal`], letting through a command whose request id is
    /// recorded (it committed; the planner answers it from the record, I6).
    /// The record is read only on the way to a refusal.
    pub(crate) fn check(
        &self,
        engine: &Engine,
        cmd: &Command,
        origin: Origin,
    ) -> Result<(), RsmError> {
        let Some((cause, err)) = self.refusal(cmd) else {
            return Ok(());
        };
        if engine.recorded(&cmd.request_id()) {
            return Ok(());
        }
        note_refused(origin, cause);
        Err(err)
    }

    /// The check of a push before its command exists (`push_resolve`): a
    /// push always adds data, and its request id is minted after this.
    pub(crate) fn check_push(&self) -> Result<(), RsmError> {
        if self.disk_full() {
            note_refused(Origin::Local, Cause::Disk);
            return Err(RsmError::StorageFull);
        }
        if self.memory_hard() {
            note_refused(Origin::Local, Cause::Memory);
            return Err(overloaded());
        }
        match self.quorum.load(Ordering::Relaxed) {
            QUORUM_OK => Ok(()),
            QUORUM_DISK => {
                note_refused(Origin::Local, Cause::Quorum);
                Err(RsmError::StorageFull)
            }
            _ => {
                note_refused(Origin::Local, Cause::Quorum);
                Err(overloaded())
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The members' storage health (2.12, `rsm/replicator/raft/health.rs`)
// ---------------------------------------------------------------------------

/// Enough voters can take new data.
pub(crate) const QUORUM_OK: u8 = 0;
/// Fewer than a quorum can, and a disk is why: `507`.
pub(crate) const QUORUM_DISK: u8 = 1;
/// Fewer than a quorum can, for memory: `429`.
pub(crate) const QUORUM_MEMORY: u8 = 2;

/// A node's own storage health, on its `POST /raft/v1/state` answer. Every
/// field defaults to healthy: an older node says nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageReport {
    /// The data directory's file system is at `QUEEN_RAFT_DISK_CRITICAL_PCT`
    /// or more: its next writes may fail.
    #[serde(default)]
    pub disk_critical: bool,
    /// The memory guard is at its hard level.
    #[serde(default)]
    pub memory_hard: bool,
}

impl StorageReport {
    fn healthy(&self) -> bool {
        !self.disk_critical && !self.memory_hard
    }
}

/// The data directory of this process's first raft group, for
/// [`local_report`].
static DATA_DIR: OnceLock<PathBuf> = OnceLock::new();

/// `QUEEN_RAFT_DISK_CRITICAL_PCT` (default 95): a node whose data directory's
/// file system is this full reports itself unable to take new data, and a
/// leader with fewer than a quorum of such voters refuses new data (`507`).
/// Above the disk gate's 85% (`QUEEN_RAFT_DISK_HIGH_PCT`), which refuses only
/// the node's own clients' pushes. Read once.
pub fn disk_critical_pct() -> f64 {
    static V: OnceLock<f64> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("QUEEN_RAFT_DISK_CRITICAL_PCT")
            .ok()
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|v| *v > 0.0 && *v <= 100.0)
            .unwrap_or(95.0)
    })
}

/// The fullness at which this node reports its disk critical: the setting,
/// never under the disk gate's own high mark (a node configured to take its
/// clients' writes up to 99% is not critical at 95%).
static CRITICAL_PCT: OnceLock<f64> = OnceLock::new();

/// This node's [`StorageReport`], measured now (a statvfs).
pub fn local_report() -> StorageReport {
    let critical = CRITICAL_PCT
        .get()
        .copied()
        .unwrap_or_else(disk_critical_pct);
    let disk_critical = DATA_DIR
        .get()
        .and_then(|d| filesystem_used_pct(d))
        .is_some_and(|pct| pct >= critical);
    StorageReport {
        disk_critical,
        memory_hard: crate::memguard::level() >= crate::memguard::LEVEL_HARD,
    }
}

/// The leader's verdict: whether at least a quorum of `voters` (itself, with
/// its `own` report, and `others`) can take new data. A voter that did not
/// answer, or does not report (an older release), counts as able: only an
/// explicit report refuses, so a slow network never refuses a write. When
/// too few can, a critically full disk among the unable ones makes it
/// [`QUORUM_DISK`], else [`QUORUM_MEMORY`].
pub fn quorum_verdict(
    own: StorageReport,
    others: &[Option<StorageReport>],
    voters: usize,
) -> (u8, usize) {
    let mut healthy = usize::from(own.healthy());
    let mut disk = own.disk_critical;
    for r in others {
        match r {
            Some(r) if !r.healthy() => disk |= r.disk_critical,
            _ => healthy += 1,
        }
    }
    let quorum = voters / 2 + 1;
    let verdict = if voters == 0 || healthy >= quorum {
        QUORUM_OK
    } else if disk {
        QUORUM_DISK
    } else {
        QUORUM_MEMORY
    };
    (verdict, healthy)
}

/// `QUEEN_RAFT_MEMBER_HEALTH_MS` (default 1000; `0`: off): how often a
/// leader asks its voters for their [`StorageReport`]. Costs one small HTTP
/// call per voter per period on the Raft port.
fn member_health_every() -> Option<std::time::Duration> {
    let ms = std::env::var("QUEEN_RAFT_MEMBER_HEALTH_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(1000);
    (ms > 0).then(|| std::time::Duration::from_millis(ms.max(100)))
}

/// While this node leads a cluster: ask its voters their storage health every
/// [`member_health_every`] and keep `gate`'s quorum verdict. Off a leader the
/// verdict is [`QUORUM_OK`].
pub(crate) fn spawn_member_health(
    repl: &Arc<crate::rsm::replicator::node::NodeReplicator<crate::rsm::store::HeedStore>>,
    gate: Arc<WriteGate>,
) {
    use crate::rsm::replicator::node::NodeReplicator;
    if !matches!(&**repl, NodeReplicator::Raft(_)) {
        return;
    }
    let Some(every) = member_health_every() else {
        return;
    };
    let weak = Arc::downgrade(repl);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut was = QUORUM_OK;
        loop {
            tick.tick().await;
            let Some(repl) = weak.upgrade() else {
                break;
            };
            let NodeReplicator::Raft(r) = &*repl else {
                break;
            };
            let asked = r
                .member_storage(every.min(std::time::Duration::from_millis(500)))
                .await;
            drop(repl);
            let (verdict, healthy, voters) = match asked {
                Some((voters, others)) => {
                    let (v, h) = quorum_verdict(local_report(), &others, voters);
                    (v, h, voters)
                }
                None => (QUORUM_OK, 0, 0),
            };
            gate.set_quorum_verdict(verdict);
            QUORUM_VERDICT.store(verdict, Ordering::Relaxed);
            QUORUM_HEALTHY.store(healthy as u64, Ordering::Relaxed);
            QUORUM_VOTERS.store(voters as u64, Ordering::Relaxed);
            if verdict != was {
                tracing::warn!(
                    target: "rsm",
                    verdict = match verdict {
                        QUORUM_OK => "ok",
                        QUORUM_DISK => "disk",
                        _ => "memory",
                    },
                    healthy,
                    voters,
                    "write gate: the voters that can take new data changed"
                );
                was = verdict;
            }
        }
    });
}

fn overloaded() -> RsmError {
    RsmError::Overloaded {
        retry_after_s: crate::memguard::retry_after_s(),
    }
}

pub(crate) fn note_refused(origin: Origin, cause: Cause) {
    REFUSED[origin as usize][cause as usize].fetch_add(1, Ordering::Relaxed);
}

fn filesystem_used_pct(path: &std::path::Path) -> Option<f64> {
    let (total, available) = crate::syscollect::filesystem_usage(path)?;
    (total > 0).then(|| total.saturating_sub(available) as f64 * 100.0 / total as f64)
}

fn wall_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU8;

    fn gate(disk_pct: Arc<std::sync::Mutex<f64>>) -> WriteGate {
        WriteGate::new(
            DiskCfg {
                enabled: true,
                interval_us: 0,
                high_pct: 85.0,
                low_pct: 80.0,
            },
            Arc::new(move || *disk_pct.lock().unwrap()),
            Arc::new(|| 0.0),
        )
    }

    fn kv(ops: Vec<crate::rsm::planner::KvOp>) -> Command {
        Command::Kv(crate::rsm::planner::KvCommand {
            request_id: [1; 16],
            tenant: "t".into(),
            ops,
        })
    }

    fn put(expect: Option<u64>, len: usize) -> crate::rsm::planner::KvOp {
        crate::rsm::planner::KvOp::Put {
            ns: "ns".into(),
            key: "k".into(),
            value: vec![b'1'; len],
            expiry: crate::rsm::planner::kv::KvExpiry::Forever,
            expect,
            required: true,
            if_absent: false,
        }
    }

    #[test]
    fn too_few_healthy_voters_refuse_new_data() {
        let ok = StorageReport::default();
        let disk = StorageReport {
            disk_critical: true,
            memory_hard: false,
        };
        let mem = StorageReport {
            disk_critical: false,
            memory_hard: true,
        };
        // Three voters: the leader and one more are a quorum.
        assert_eq!(
            quorum_verdict(ok, &[Some(disk), Some(ok)], 3),
            (QUORUM_OK, 2)
        );
        assert_eq!(
            quorum_verdict(ok, &[Some(disk), Some(mem)], 3),
            (QUORUM_DISK, 1)
        );
        assert_eq!(
            quorum_verdict(ok, &[Some(mem), Some(mem)], 3),
            (QUORUM_MEMORY, 1)
        );
        // Silence (no answer, a 2.11 node) counts as healthy.
        assert_eq!(quorum_verdict(ok, &[None, Some(disk)], 3), (QUORUM_OK, 2));
        assert_eq!(quorum_verdict(ok, &[None, None], 3), (QUORUM_OK, 3));
        // Five voters need three.
        assert_eq!(
            quorum_verdict(ok, &[Some(ok), Some(disk), Some(disk), Some(mem)], 5),
            (QUORUM_DISK, 2)
        );
        // A single node is its own quorum.
        assert_eq!(quorum_verdict(mem, &[], 1), (QUORUM_MEMORY, 0));
        assert_eq!(quorum_verdict(ok, &[], 1), (QUORUM_OK, 1));
        assert_eq!(quorum_verdict(ok, &[], 0).0, QUORUM_OK);
    }

    #[test]
    fn the_quorum_verdict_refuses_what_adds_data_only() {
        let g = gate(Arc::new(std::sync::Mutex::new(10.0)));
        let push = kv(vec![put(None, 10)]);
        let renew = kv(vec![put(Some(7), 10)]);
        let delete = kv(vec![crate::rsm::planner::KvOp::Delete {
            ns: "ns".into(),
            key: "k".into(),
            expect: None,
            required: false,
        }]);
        g.set_quorum_verdict(QUORUM_DISK);
        assert!(matches!(
            g.refusal(&push),
            Some((Cause::Quorum, RsmError::StorageFull))
        ));
        assert!(g.refusal(&delete).is_none());
        assert!(matches!(g.check_push(), Err(RsmError::StorageFull)));
        g.set_quorum_verdict(QUORUM_MEMORY);
        assert!(matches!(
            g.refusal(&push),
            Some((Cause::Quorum, RsmError::Overloaded { .. }))
        ));
        assert!(g.refusal(&renew).is_none(), "a renewal passes");
        assert!(matches!(g.check_push(), Err(RsmError::Overloaded { .. })));
        g.set_quorum_verdict(QUORUM_OK);
        assert!(g.refusal(&push).is_none());
        assert!(g.check_push().is_ok());
    }

    /// A 2.11 node's `/raft/v1/state` answer has no `storage`: healthy. A
    /// 2.12 answer with it decodes; one with fields a later release adds
    /// does too.
    #[test]
    fn a_report_is_optional_json() {
        let r: StorageReport = serde_json::from_str("{}").unwrap();
        assert_eq!(r, StorageReport::default());
        let r: StorageReport =
            serde_json::from_str(r#"{"diskCritical":true,"memoryHard":false,"later":1}"#).unwrap();
        assert!(r.disk_critical && !r.memory_hard);
    }

    #[test]
    fn the_disk_gate_has_a_high_and_a_low_mark() {
        let pct = Arc::new(std::sync::Mutex::new(50.0));
        let g = gate(pct.clone());
        assert!(!g.disk_full());
        *pct.lock().unwrap() = 86.0;
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert!(g.disk_full());
        *pct.lock().unwrap() = 82.0;
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert!(g.disk_full(), "still over the low mark");
        *pct.lock().unwrap() = 79.0;
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert!(!g.disk_full());
    }

    #[test]
    fn memory_refuses_new_data_but_not_a_renewal() {
        let g = gate(Arc::new(std::sync::Mutex::new(10.0)));
        let level = Arc::new(AtomicU8::new(crate::memguard::LEVEL_OK));
        let l = level.clone();
        g.set_memory_probe(Arc::new(move || l.load(Ordering::Relaxed)));
        let acquire = kv(vec![put(Some(0), 20)]);
        let renew = kv(vec![put(Some(7), 20)]);
        let big_cas = kv(vec![put(Some(7), REPLACE_PUT_MAX_BYTES + 1)]);
        assert!(g.refusal(&acquire).is_none());
        level.store(crate::memguard::LEVEL_SOFT, Ordering::Relaxed);
        assert!(g.refusal(&acquire).is_none(), "soft refuses no write");
        level.store(crate::memguard::LEVEL_HARD, Ordering::Relaxed);
        assert!(matches!(
            g.refusal(&acquire),
            Some((Cause::Memory, RsmError::Overloaded { .. }))
        ));
        assert!(g.refusal(&renew).is_none(), "a lock renewal passes");
        assert!(g.refusal(&big_cas).is_some(), "a large replace is data");
        // Still subject to the disk gate, as in 2.11.
        g.set_disk_probe(Arc::new(|| true));
        assert!(matches!(
            g.refusal(&renew),
            Some((Cause::Disk, RsmError::StorageFull))
        ));
    }
}
