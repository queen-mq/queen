//! Crash points for the recovery tests (PLAN_RAFT.md §13.5).
//!
//! `QUEEN_TEST_FAULTS="apply.segment_written:2,gc.before_unlink"` aborts the
//! process at a named point on its nth hit (the first by default). A test arms
//! a point, drives a scenario over the HTTP wire, waits for the process to die,
//! restarts it and checks what survived (test/raft/crash). Off unless the
//! variable is set: one relaxed atomic load per hit on the hot paths, which is
//! why [`hit`] is `#[inline]` and reads [`ENABLED`] `Relaxed` before it touches
//! anything else.
//!
//! The wire format is the one pgless used (`native/faults.rs`, PLAN_RAFT.md
//! §3.5), because the harness (`test/raft/crash/points.py`, the SPEC side) and
//! the broker have to agree on it:
//!
//! ```text
//! QUEEN_TEST_FAULTS="point[:nth],…"
//!   point         fire the FIRST time control reaches it
//!   point:nth     fire the nth time (1-based)
//! ```
//!
//! §0.3: `QUEEN_NATIVE_*` knobs belong to pgless and mean nothing here; the
//! fault variable keeps its name because it is a TEST knob, not a storage one.
//!
//! # The catalogue
//!
//! [`POINTS`] is the set of names this build registers, and it MUST equal the
//! phase-1 rows of `test/raft/crash/points.py`. A renamed point that only
//! changes on one side silently stops being tested; `crashdrv.py
//! --verify-points <binary>` will one day diff the two, and the shape here — a
//! `const` list, printed by nothing yet but readable — is what it reads.
//!
//! The §13.5 points this phase wires (the code paths that exist in phase 1):
//!
//! | point | where it fires | invariant |
//! |---|---|---|
//! | `batcher.drained` | [`batcher`] after the drain, before planning | I3, I14 |
//! | `planner.planned` | [`batcher`] after planning, before propose | I1, I3 |
//! | `propose.sent` | [`batcher`] the entry is handed to the replicator | I4, I6 |
//! | `log.appended` | [`replicator`] the group is written, not fsynced | I4 |
//! | `log.flushed` | [`replicator`] the group is fsynced in the log | I4 |
//! | `commit.before_apply` | [`replicator`] committed, not yet applied here | I4, I13 |
//! | `apply.mid_entry` | [`apply`] some effects applied, the rest not | I1, I11 |
//! | `apply.segment_written` | [`apply`] payload bytes in a file, store not committed (knob OFF only) | I11 |
//! | `qlog.record_written` | [`replicator`] writer wrote the payload to the qlog page cache, pre-fsync | NA-QLOG-I1 |
//! | `qlog.record_fsynced` | [`replicator`] writer fsynced the qlog payload, entry NOT yet written | NA-QLOG-I1 |
//! | `apply.store_committed` | [`apply`] the store commit landed, files unsynced | I11 |
//! | `durable.files_synced` | [`apply`] files fsynced, durable commit not landed | I11 |
//! | `durable.store_committed` | [`apply`] the durable point is complete | I11 |
//! | `gc.before_unlink` | [`apply`] a file is unreferenced, still on disk | I10 |
//! | `gc.after_unlink` | [`apply`] the file is unlinked | I10 |
//! | `compaction.copied` | live qlog records and index copied, old qlog still authoritative | I7, I10 |
//! | `compaction.loc_committed` | compacted qlog published, old bytes not yet directory-synced | I7, I10 |
//!
//! The two `qlog.*` points are NOT §13.5: they are the `ALICE_PGLESS_NEWARCH.md`
//! §5 crash cells that prove the double-write kill (A3b) is durable. They now
//! fire on the LOG WRITER (`replicator/local.rs` `write_qlog_group`), which
//! writes each `Append`'s payload to the qlog and fsyncs it BEFORE the raft-log
//! entry that references it: `qlog.record_written` fires with the payload on the
//! qlog page cache and the entry not yet written; `qlog.record_fsynced` fires
//! with the payload DURABLE and the entry still not written. They fire only when
//! `QUEEN_RAFT_QLOG` is on (the writer's qlog is `None` otherwise). A kill at
//! either loses the unacked op cleanly (no committed entry ever points at a
//! missing payload — the ordering the crash matrix proves). In A3b
//! `apply.segment_written` no longer fires with the knob on (apply writes no
//! segment); it is the knob-OFF payload point.
//!
//! Two extra points serve the segment layer's own roll tests (R-107), so a
//! `kill` around a roll is deterministic instead of timing-driven; they are not
//! part of the §13.5 crash matrix (there is no HTTP scenario that isolates a
//! roll in phase 1):
//!
//! | `seg.rolled` | a bucket rolled to a fresh active file | I11 |
//! | `seg.qidx_written` | the sealed file's `.qidx` is written | I11 |
//!
//! The steps of a move between sub-clusters (PLAN_GROUPS_AND_MOVES.md part 4),
//! each where a member APPLIES the step's record, after its write and before
//! the entry's commit: every member of the group hits it, so arming a point on
//! one node kills that node at that step of every move it takes part in (a
//! source's leader or follower, a target's, as the Jepsen move tests choose
//! with `--crash-points`). Like the two segment points, they are not part of
//! the §13.5 crash matrix, so `points.py` does not list them:
//!
//! | `move.apply_arriving` | the target marks the namespace arriving |
//! | `move.apply_frozen` | the source froze it (cross steps resolved, engine quiet) |
//! | `move.apply_moved` | the source gave it away: the move's decision |
//! | `move.apply_active` | active again: the target took it, or the source thawed |
//! | `move.apply_cleared` | the namespace's moving flag removed |
//! | `move.apply_import` | rows of the namespace imported into the target |
//! | `move.apply_unindex` | the source took the given-away rows out of its indexes |
//! | `move.apply_drop` | a chunk of a kept copy deleted (cleanup) |
//!
//! [`batcher`]: crate::rsm::batcher
//! [`replicator`]: crate::rsm::replicator
//! [`apply`]: crate::rsm::apply

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

/// Every crash point this build registers. The order is §13.5's; the harness's
/// `points.py` is the spec side and MUST list the same names. Kept as a `const`
/// so a future `--verify-points` can diff the two without running a scenario.
pub const POINTS: &[&str] = &[
    // batching and planning
    "batcher.drained",
    "planner.planned",
    "propose.sent",
    // log and apply
    "log.appended",
    "log.flushed",
    "commit.before_apply",
    "apply.mid_entry",
    "apply.segment_written",
    // qlog WAL durability (ALICE_PGLESS_NEWARCH.md §5, Phase A3a; QUEEN_RAFT_QLOG)
    "qlog.record_written",
    "qlog.record_fsynced",
    "apply.store_committed",
    // durable points
    "durable.files_synced",
    "durable.store_committed",
    // GC
    "gc.before_unlink",
    "gc.after_unlink",
    "compaction.copied",
    "compaction.loc_committed",
    // segment-layer roll tests (R-107; not in the §13.5 HTTP matrix)
    "seg.rolled",
    "seg.qidx_written",
    // moves between sub-clusters: a member applying a step of a move
    "move.apply_arriving",
    "move.apply_frozen",
    "move.apply_moved",
    "move.apply_active",
    "move.apply_cleared",
    "move.apply_import",
    "move.apply_unindex",
    "move.apply_drop",
];

static ENABLED: AtomicBool = AtomicBool::new(false);
static POINTS_ARMED: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

/// Read `QUEEN_TEST_FAULTS` once at boot. A no-op — and cheap forever after —
/// unless the variable names at least one point. Called from the raft boot
/// paths (`run_raft`, `embedded::boot`).
pub fn init_from_env() {
    refuse_apply_from_env();
    let Ok(spec) = std::env::var("QUEEN_TEST_FAULTS") else {
        return;
    };
    let mut map = HashMap::new();
    let mut unknown: Vec<String> = Vec::new();
    for item in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (name, nth) = match item.split_once(':') {
            Some((n, k)) => (n.trim(), k.trim().parse::<u64>().unwrap_or(1)),
            None => (item, 1),
        };
        if !POINTS.contains(&name) {
            unknown.push(name.to_string());
            continue;
        }
        map.insert(name.to_string(), nth.max(1));
    }
    // A misspelled point would arm nothing and the scenario would wait forever
    // for a fault that cannot fire, then call it a pass: refuse loudly instead.
    if !unknown.is_empty() {
        eprintln!("fault: unknown crash point(s) {unknown:?}; known points are {POINTS:?}");
        std::process::exit(2);
    }
    if map.is_empty() {
        return;
    }
    let names: Vec<&String> = map.keys().collect();
    tracing::warn!(
        target: "rsm",
        points = ?names,
        "faults armed: the process will abort at these points (test only)"
    );
    let _ = POINTS_ARMED.set(Mutex::new(map));
    ENABLED.store(true, Ordering::Release);
}

/// Abort here when the point is armed and this is its nth hit. Off unless
/// [`init_from_env`] armed something: the fast path is one `Relaxed` load.
///
/// Not a store, clock, env or rng call, and it never mutates committed state,
/// so it is safe on the I2 apply path (with faults unset it is invisible, and
/// the determinism tests run it unset).
#[inline]
pub fn hit(point: &str) {
    if !ENABLED.load(Ordering::Relaxed) {
        return;
    }
    let Some(m) = POINTS_ARMED.get() else { return };
    let mut g = m.lock().expect("faults map");
    let Some(left) = g.get_mut(point) else {
        return;
    };
    if *left > 0 {
        *left -= 1;
    }
    if *left == 0 {
        drop(g);
        // SIGKILL to self, not `abort()`: it is the faithful `kill -9` model the
        // crash matrix wants (no destructors, no atexit, no stdio flush, no core
        // dump) and it avoids the macOS crash reporter, which suspends an
        // `abort()`ing process for seconds while it writes a report. The
        // `eprintln!` is flushed first so the run's stderr records which point
        // fired; the marker "fault: crash point" is what the harness scan
        // excludes as the fault's own line.
        use std::io::Write;
        eprintln!("fault: crash point {point} fired — killing this process now (test only)");
        let _ = std::io::stderr().flush();
        // SAFETY: raising a signal takes no arguments that can dangle; SIGKILL
        // cannot be caught, so this never returns.
        unsafe {
            libc::raise(libc::SIGKILL);
        }
        // Unreachable — SIGKILL does not return. A belt in case a platform ever
        // refuses it.
        std::process::abort();
    }
}

/// True when any point is armed. For a test that wants to assert a fault is
/// off, or a boot line that reports it.
pub fn armed() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

// ---------------------------------------------------------------------------
// A pause in the middle of an entry (unit tests): what a reader sees there
// ---------------------------------------------------------------------------

#[cfg(test)]
thread_local! {
    static MID_ENTRY: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `f` on THIS thread's apply between an entry's effects (where
/// `apply.mid_entry` would fire), or stop with `None`. Thread-local, so the
/// tests beside it never see it.
#[cfg(test)]
pub fn set_mid_entry_hook(f: Option<Box<dyn FnMut()>>) {
    MID_ENTRY.with(|h| *h.borrow_mut() = f);
}

#[cfg(test)]
pub(crate) fn mid_entry_hook() {
    MID_ENTRY.with(|h| {
        if let Some(f) = h.borrow_mut().as_mut() {
            f();
        }
    });
}

// ---------------------------------------------------------------------------
// Non-fatal test failpoints (Layer 2 deterministic race & fault testing)
//
// Process-wide (so background threads — apply, checkpointer, engine — see
// them), zero cost in non-test builds, and one relaxed load when unarmed.
// Tests arm a point via [`arm_test_point`] / [`arm_test_err`] and get a
// [`TestPointGuard`] that removes it on drop (even across a panic).
// ---------------------------------------------------------------------------

#[cfg(test)]
type TestPointFn = std::sync::Arc<dyn Fn() -> Option<String> + Send + Sync>;

#[cfg(test)]
static TEST_POINTS_ARMED: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
static TEST_POINTS: OnceLock<Mutex<HashMap<&'static str, (u64, TestPointFn)>>> = OnceLock::new();

#[cfg(test)]
static TEST_POINT_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Removes the armed test failpoint on drop (only if still the same generation).
#[cfg(test)]
pub(crate) struct TestPointGuard {
    point: &'static str,
    gen_id: u64,
}

#[cfg(test)]
impl Drop for TestPointGuard {
    fn drop(&mut self) {
        if let Some(m) = TEST_POINTS.get() {
            let mut g = m.lock().unwrap_or_else(|p| p.into_inner());
            if g.get(self.point).is_some_and(|(id, _)| *id == self.gen_id) {
                g.remove(self.point);
            }
            TEST_POINTS_ARMED.store(!g.is_empty(), Ordering::Release);
        }
    }
}

/// Arm a non-fatal callback at `point`. Returning `Some(msg)` also injects an
/// error at call sites that inspect [`test_point_err`].
#[cfg(test)]
pub(crate) fn arm_test_point(
    point: &'static str,
    f: impl Fn() -> Option<String> + Send + Sync + 'static,
) -> TestPointGuard {
    let gen_id = TEST_POINT_GEN.fetch_add(1, Ordering::Relaxed);
    let m = TEST_POINTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut g = m.lock().unwrap_or_else(|p| p.into_inner());
    g.insert(point, (gen_id, std::sync::Arc::new(f)));
    TEST_POINTS_ARMED.store(true, Ordering::Release);
    TestPointGuard { point, gen_id }
}

/// Fire a non-fatal test failpoint if armed; ignores any returned error string.
#[cfg(test)]
#[inline]
pub(crate) fn test_point(point: &'static str) {
    let _ = test_point_err(point);
}

/// Fire a non-fatal test failpoint if armed, returning an optional injected
/// error message. The callback runs with no registry lock held so it may block
/// on a [`TestGate`] or trigger other failpoints safely.
#[cfg(test)]
#[inline]
pub(crate) fn test_point_err(point: &'static str) -> Option<String> {
    if !TEST_POINTS_ARMED.load(Ordering::Acquire) {
        return None;
    }
    let cb = {
        let m = TEST_POINTS.get()?;
        let g = m.lock().unwrap_or_else(|p| p.into_inner());
        g.get(point).map(|(_, cb)| cb.clone())
    }?;
    cb()
}

/// Deterministic two-sided pause gate for Layer 2 race tests: the thread
/// hitting a failpoint calls [`TestGate::pause`] (signalling arrival and
/// waiting until released); the test thread calls [`TestGate::wait_arrived`],
/// runs the racing action, and calls [`TestGate::release`]. Both sides time
/// out loudly instead of hanging a test run.
#[cfg(test)]
pub(crate) struct TestGate {
    st: Mutex<(bool, bool)>,
    cv: std::sync::Condvar,
}

#[cfg(test)]
impl TestGate {
    pub(crate) fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            st: Mutex::new((false, false)),
            cv: std::sync::Condvar::new(),
        })
    }

    /// Called from the failpoint callback: signals arrival and blocks until
    /// [`Self::release`] is called (at most `timeout`).
    pub(crate) fn pause(&self, timeout: std::time::Duration) {
        let mut g = self.st.lock().unwrap_or_else(|p| p.into_inner());
        g.0 = true;
        self.cv.notify_all();
        let deadline = std::time::Instant::now() + timeout;
        while !g.1 {
            let rem = deadline.saturating_duration_since(std::time::Instant::now());
            if rem.is_zero() {
                break;
            }
            let (ng, res) = self
                .cv
                .wait_timeout(g, rem)
                .unwrap_or_else(|p| p.into_inner());
            g = ng;
            if res.timed_out() {
                break;
            }
        }
    }

    /// Wait until the failpoint thread has entered [`Self::pause`].
    pub(crate) fn wait_arrived(&self, timeout: std::time::Duration) -> bool {
        let mut g = self.st.lock().unwrap_or_else(|p| p.into_inner());
        let deadline = std::time::Instant::now() + timeout;
        while !g.0 {
            let rem = deadline.saturating_duration_since(std::time::Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (ng, res) = self
                .cv
                .wait_timeout(g, rem)
                .unwrap_or_else(|p| p.into_inner());
            g = ng;
            if res.timed_out() {
                return g.0;
            }
        }
        true
    }

    /// Let the paused failpoint thread resume.
    pub(crate) fn release(&self) {
        let mut g = self.st.lock().unwrap_or_else(|p| p.into_inner());
        g.1 = true;
        self.cv.notify_all();
    }
}

// ---------------------------------------------------------------------------
// Apply refusals: a deterministic apply failure, on every node, for the tests
// of the operator's skip (`QUEEN_RAFT_APPLY_SKIP`)
// ---------------------------------------------------------------------------

static REFUSE_ENABLED: AtomicBool = AtomicBool::new(false);
static REFUSED: OnceLock<Mutex<std::collections::HashSet<[u8; 16]>>> = OnceLock::new();
/// `QUEEN_TEST_REFUSE_APPLY_KV`'s namespace and key ([`refuse_apply_from_env`]).
static REFUSED_KV: OnceLock<(String, String)> = OnceLock::new();

/// `QUEEN_TEST_REFUSE_APPLY_KV=<namespace>/<key>`: from boot on, apply refuses
/// every entry that writes that KV key (default tenant), at its last effect —
/// on every node started with it, the same entry, as a logic bug would. It is
/// how the operator's `QUEEN_RAFT_APPLY_SKIP` is rehearsed on a real cluster
/// (test only: never set it on a cluster that serves anyone).
fn refuse_apply_from_env() {
    let Ok(v) = std::env::var("QUEEN_TEST_REFUSE_APPLY_KV") else {
        return;
    };
    let Some((ns, key)) = v
        .trim()
        .split_once('/')
        .filter(|(ns, key)| !ns.is_empty() && !key.is_empty())
    else {
        eprintln!("fault: QUEEN_TEST_REFUSE_APPLY_KV={v}: expected <namespace>/<key>");
        std::process::exit(2);
    };
    tracing::warn!(
        target: "rsm",
        ns,
        key,
        "apply refusal armed: every entry that writes this KV key stops apply (test only)"
    );
    let _ = REFUSED_KV.set((ns.to_string(), key.to_string()));
    REFUSE_ENABLED.store(true, Ordering::Release);
}

/// From now on apply refuses, at its LAST effect (so the entry is half
/// executed when it stops, like a real mid-entry refusal), every entry carrying
/// a command with request id `id` — on every applier of the process, which is
/// what an in-process cluster needs: the same entry stops every node, as a
/// logic bug would. Keyed by a request id no other test uses, so the tests
/// running beside it are untouched. Not a crash point: nothing is killed.
pub fn refuse_apply_of(id: [u8; 16]) {
    REFUSED
        .get_or_init(|| Mutex::new(std::collections::HashSet::new()))
        .lock()
        .expect("refused ids")
        .insert(id);
    REFUSE_ENABLED.store(true, Ordering::Release);
}

/// Stop refusing the entries of `id`.
pub fn stop_refusing_apply_of(id: [u8; 16]) {
    if let Some(m) = REFUSED.get() {
        m.lock().expect("refused ids").remove(&id);
    }
}

/// Where apply must refuse `entry` (the ordinal of its last effect, and why),
/// or `None`. One relaxed load when nothing is armed.
#[inline]
pub fn apply_refusal(entry: &crate::rsm::entry::Entry) -> Option<(usize, String)> {
    if !REFUSE_ENABLED.load(Ordering::Relaxed) || entry.effects.is_empty() {
        return None;
    }
    if let Some((ns, key)) = REFUSED_KV.get() {
        let writes_it = entry.effects.iter().any(|e| {
            matches!(e, crate::rsm::effect::Effect::KvPut { ns: n, key: k, .. } if n == ns && k == key)
        });
        if writes_it {
            return Some((
                entry.effects.len() - 1,
                format!("a test refuses every entry that writes KV {ns}/{key}"),
            ));
        }
    }
    let ids = REFUSED.get()?.lock().expect("refused ids");
    entry
        .commands
        .iter()
        .find(|c| ids.contains(&c.request_id))
        .map(|c| {
            let hex: String = c.request_id.iter().map(|b| format!("{b:02x}")).collect();
            (
                entry.effects.len() - 1,
                format!("a test refuses every entry of request {hex}"),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_catalogue_has_no_duplicates_and_no_empty_names() {
        let mut seen = std::collections::HashSet::new();
        for p in POINTS {
            assert!(!p.is_empty(), "an empty point name");
            assert!(seen.insert(*p), "duplicate point {p}");
            assert!(
                p.contains('.'),
                "a point name is group.name by convention: {p}"
            );
        }
    }

    #[test]
    fn the_thirteen_phase_one_matrix_points_are_registered() {
        // The §13.5 phase-1 set the crash matrix drives (test/raft/crash). The
        // two seg.* points are extra (R-107) and deliberately NOT in this list.
        let matrix = [
            "batcher.drained",
            "planner.planned",
            "propose.sent",
            "log.appended",
            "log.flushed",
            "commit.before_apply",
            "apply.mid_entry",
            "apply.segment_written",
            "apply.store_committed",
            "durable.files_synced",
            "durable.store_committed",
            "gc.before_unlink",
            "gc.after_unlink",
        ];
        for m in matrix {
            assert!(POINTS.contains(&m), "matrix point {m} is not registered");
        }
        assert_eq!(matrix.len(), 13);
    }

    #[test]
    fn the_two_qlog_wal_points_are_registered() {
        // ALICE_PGLESS_NEWARCH.md §5 (Phase A3a): the qlog WAL durability cells.
        // Not §13.5; they fire only with QUEEN_RAFT_QLOG on. The harness's
        // `points.py` MUST list the same two names (the catalogue contract).
        for p in ["qlog.record_written", "qlog.record_fsynced"] {
            assert!(POINTS.contains(&p), "qlog point {p} is not registered");
        }
    }

    #[test]
    fn the_phase_two_compaction_points_are_registered() {
        for p in ["compaction.copied", "compaction.loc_committed"] {
            assert!(
                POINTS.contains(&p),
                "compaction point {p} is not registered"
            );
        }
    }

    #[test]
    fn hit_is_a_noop_when_nothing_is_armed() {
        // ENABLED starts false in a fresh test process; this must not abort.
        hit("apply.segment_written");
        hit("no.such.point");
        assert!(!armed());
    }
}
