//! `kill -9` of a process in the middle of applying, then the repair §11.5
//! names for a single voter: re-apply the local log from the durable index.
//!
//! This is the crash half of the idempotence WP-1.4 owes. The in-process half
//! ([`super::apply::re_applying_from_the_durable_index_changes_nothing`]) shows
//! that a replay across the applied index is a sequence of no-ops; this one
//! shows it against a state no orderly shutdown produced — a store that was
//! killed inside a transaction, and an applied index the kill chose.
//!
//! # What is checked
//!
//! 1. The reopened node is CONSISTENT: `applied ≥ durable`.
//! 2. Re-applying the log from `durable_index + 1` to the end produces the
//!    SAME state as an uninterrupted run of the same entries, compared as the
//!    digest of every replicated keyspace in key order. Not "no error": equal
//!    bytes.
//!
//! # What is NOT checked here: durability
//!
//! `kill -9` leaves the page cache intact, so this file cannot tell a durable
//! point from an ordinary commit — the same limit `store_crash.rs` states, and
//! finding R-02/R-106. What it falsifies is the BOOKKEEPING: the applied index,
//! the resume points, and every counter and index apply maintains. The
//! dropped-unflushed-writes run belongs to the Linux VM (§13.6, WP-1.8/WP-1.11).
//!
//! The child is this same test binary re-executed with one test selected and
//! [`CRASH_DIR_ENV`] set; without it [`crash_child_applier`] returns at once,
//! so an ordinary `cargo test` run writes nothing.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::rsm::apply::{Applier, Committed, NoNotify, StateDigest};
use crate::rsm::effect::{Effect, Pid};

use super::apply::{
    cfg, fresh_cursor, group_meta, hashes, queue_config, settle, uuid, Build, Node, Workload,
    BASE_US, QUEUE, TENANT,
};

const CRASH_DIR_ENV: &str = "QUEEN_RSM_APPLY_CRASH_DIR";
const CRASH_N_ENV: &str = "QUEEN_RSM_APPLY_CRASH_N";
const CRASH_SEED_ENV: &str = "QUEEN_RSM_APPLY_CRASH_SEED";
const CHILD_TEST: &str = "rsm::tests::apply_crash::crash_child_applier";

/// Entries per round. Enough that the child is still applying when the kill
/// lands, small enough that the parent's replay is a second of laptop time.
const ENTRIES: u64 = 3000;
/// The child takes a durable point this often, so the kill lands at every
/// phase of the cadence across the rounds.
const DURABLE_EVERY: u64 = 97;
/// And commits (non-durably, §11.3) this often. Both cadences matter: the
/// store then reopens AHEAD of the durable point, which is the case §11.5
/// step 2 warns about and the one the replay has to cross.
const COMMIT_EVERY: u64 = 8;
/// The workload seed. The same in the child and in the parent: that is what
/// makes the two runs comparable at all.
const SEED: u64 = 0x51EE_D000_1234;

/// Where the SIGKILL lands, in wall time after the child said it was applying.
/// Six of them, spread, because the slowest thing the child does is the
/// durable point: a single delay tends to land inside one of those every time,
/// and then the store reopens exactly AT the durable index and the replay has
/// nothing to skip.
const KILL_AFTER: [Duration; 6] = [
    Duration::from_millis(40),
    Duration::from_millis(65),
    Duration::from_millis(95),
    Duration::from_millis(130),
    Duration::from_millis(185),
    Duration::from_millis(260),
];

// ---------------------------------------------------------------------------
// The child
// ---------------------------------------------------------------------------

/// Apply entry after entry until killed. Never writes anything unless the
/// parent set [`CRASH_DIR_ENV`].
#[test]
fn crash_child_applier() {
    let Ok(dir) = std::env::var(CRASH_DIR_ENV) else {
        return;
    };
    let n: u64 = std::env::var(CRASH_N_ENV)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(ENTRIES);
    let seed: u64 = std::env::var(CRASH_SEED_ENV)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(SEED);
    let dir = PathBuf::from(dir);
    // NOT a `Node`: its `Drop` removes the directory, and this process is
    // meant to die with the data in place.
    let store = crate::rsm::store::HeedStore::open(&dir.join("store"), &super::apply::store_opts())
        .expect("child: open store");
    let (mut a, _rec) =
        Applier::open(&store, &dir, cfg(), Arc::new(NoNotify)).expect("child: open applier");

    let mut w = Workload::new(seed);
    for i in 1..=n {
        let c = w.next();
        a.apply(&c).expect("child: apply");
        if i % DURABLE_EVERY == 0 {
            a.durable_point().expect("child: durable point");
        } else if i % COMMIT_EVERY == 0 {
            a.commit().expect("child: commit");
        }
        if i == 1 {
            // From here the child is inside the apply loop, which is where the
            // kill has to land.
            say("WRITING");
        }
    }
    say(&format!("EXHAUSTED {n}"));
    std::thread::sleep(Duration::from_secs(120));
    panic!("child: was not killed");
}

fn say(line: &str) {
    use std::io::Write;
    println!("{line}");
    let _ = std::io::stdout().flush();
}

// ---------------------------------------------------------------------------
// The parent
// ---------------------------------------------------------------------------

struct Kid {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Kid {
    fn spawn(dir: &Path, n: u64, seed: u64) -> Kid {
        let exe = std::env::current_exe().expect("test binary");
        let mut child = Command::new(&exe)
            .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads", "1"])
            .env(CRASH_DIR_ENV, dir)
            .env(CRASH_N_ENV, n.to_string())
            .env(CRASH_SEED_ENV, seed.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn the child");
        let stdout = child.stdout.take().expect("piped stdout");
        let (tx, lines) = mpsc::channel::<String>();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout)
                .lines()
                .map_while(std::result::Result::ok)
            {
                if tx.send(line).is_err() {
                    return;
                }
            }
        });
        Kid { child, lines }
    }

    fn wait_for(&self, marker: &str) -> bool {
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            match self.lines.recv_timeout(Duration::from_secs(5)) {
                Ok(line) if line.contains(marker) => return true,
                Ok(_) => continue,
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => return false,
            }
        }
        false
    }

    /// Did the child run out of entries before the kill? The round then proves
    /// less: the SIGKILL landed on a sleeping process.
    fn exhausted(&self) -> bool {
        self.lines.try_iter().any(|l| l.contains("EXHAUSTED"))
    }

    fn kill(mut self) {
        self.child.kill().expect("kill -9");
        let status = self.child.wait().expect("reap");
        assert!(!status.success(), "the child was supposed to be killed");
    }
}

/// The state an uninterrupted run of the first `n` entries produces.
fn reference(n: u64) -> StateDigest {
    let node = Node::new("crash-ref");
    super::apply::run_workload(&node, SEED, n, DURABLE_EVERY)
}

#[test]
fn a_node_killed_mid_apply_repairs_by_replaying_from_the_durable_index() {
    let want = reference(ENTRIES);

    let mut weak_rounds = 0;
    // Rounds in which the store reopened past its durable point, so the replay
    // actually crossed the applied index.
    let mut crossed = 0;
    for (round, delay) in KILL_AFTER.iter().enumerate() {
        let dir = std::env::temp_dir().join(format!(
            "queen-rsm-apply-crash-{}-{round}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("round dir");

        let kid = Kid::spawn(&dir, ENTRIES, SEED);
        assert!(
            kid.wait_for("WRITING"),
            "round {round}: the child never started"
        );
        std::thread::sleep(*delay);
        if kid.exhausted() {
            weak_rounds += 1;
        }
        kid.kill();

        // §11.5, from step 2: reopen, rebuild the RAM, and replay.
        let node = Node::at(dir.clone());
        {
            let (mut a, rec) = Applier::open(node.store(), node.path(), cfg(), Arc::new(NoNotify))
                .expect("round: the killed node reopens");
            // Phase C: no plain commit persists anything, so the killed node
            // reopens EXACTLY at its durable checkpoint and replays everything
            // after it (the child may well have died before its first durable
            // point: then the whole run replays from 0).
            assert_eq!(
                rec.applied_index, rec.durable_index,
                "round {round}: Phase C reopens exactly at the durable checkpoint"
            );
            assert_eq!(rec.replay_after, rec.durable_index);

            // The repair: every entry after the durable point, in order. The
            // ones the store already holds are skipped; the rest are applied,
            // including the one the kill interrupted.
            let mut w = Workload::new(SEED);
            let mut replayed = 0u64;
            let mut skipped = 0u64;
            for i in 1..=ENTRIES {
                let c = w.next();
                if i <= rec.replay_after {
                    continue;
                }
                match a.apply(&c).expect("replay") {
                    crate::rsm::apply::Applied::Skipped => skipped += 1,
                    crate::rsm::apply::Applied::Executed { .. } => replayed += 1,
                }
            }
            settle(&mut a);
            assert!(replayed > 0, "round {round}: nothing was left to replay");
            if rec.applied_index > rec.durable_index {
                // The case §11.5 step 2 is written for: the store reopened
                // PAST the durable point (pin 1 plus an intact page cache),
                // and the replay walked back over entries it already holds.
                assert!(
                    skipped > 0,
                    "round {round}: applied {} is past durable {}, so the replay \
                     had to skip",
                    rec.applied_index,
                    rec.durable_index
                );
                crossed += 1;
            }
        }

        let got = node.digest();
        assert_eq!(
            got.whole,
            want.whole,
            "round {round} ({delay:?}): the repaired state differs, first at {:?}",
            got.first_difference(&want)
        );
        // `node` drops here and takes the directory with it.
    }
    assert!(
        weak_rounds < KILL_AFTER.len(),
        "every round killed a child that had already finished: the delays need raising"
    );
    // Phase C: a reopen never lands past the durable point, so `crossed`
    // stays 0 — the idempotent-skip path it counted is structurally gone.
    assert_eq!(crossed, 0, "a Phase C node reopened past its durable point");
}

// ---------------------------------------------------------------------------
// Fault-driven crash points (§13.5, WP-1.8)
// ---------------------------------------------------------------------------
//
// The crash matrix (test/raft/crash) drives a raft1 broker over HTTP. This test
// proves the apply and durable points fire on the apply workload too — by
// arming each in a child that then aborts itself at the point — and that the
// node REPAIRS to the same state a clean run produces (§11.5).
//
// Unlike the timing kill above, this kill is DETERMINISTIC: `faults::hit`
// aborts at exactly the armed point, so a failure names the point.

const FAULT_ENV: &str = "QUEEN_TEST_FAULTS";
const FAULT_CHILD_TEST: &str = "rsm::tests::apply_crash::crash_child_fault_applier";

/// The points this test arms, each at its first hit. Every one is reached by
/// the apply workload; the child aborts at it. `apply.mid_entry` needs an entry
/// with ≥2 effects (the workload's multi-command entries).
const FAULT_POINTS: &[&str] = &[
    "apply.mid_entry",
    "apply.store_committed",
    "durable.files_synced",
    "durable.store_committed",
];

/// The child: arm the fault from the environment, then apply until it aborts.
/// Never runs unless the parent set both [`CRASH_DIR_ENV`] and [`FAULT_ENV`].
#[test]
fn crash_child_fault_applier() {
    let Ok(dir) = std::env::var(CRASH_DIR_ENV) else {
        return;
    };
    if std::env::var(FAULT_ENV).is_err() {
        return;
    }
    // Arm the crash point (§13.5). From here `faults::hit` aborts the process
    // at the named point.
    crate::rsm::faults::init_from_env();
    let n: u64 = std::env::var(CRASH_N_ENV)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(ENTRIES);
    let dir = PathBuf::from(dir);
    let store = crate::rsm::store::HeedStore::open(&dir.join("store"), &super::apply::store_opts())
        .expect("child: open store");
    let (mut a, _rec) =
        Applier::open(&store, &dir, cfg(), Arc::new(NoNotify)).expect("child: open applier");

    let mut w = Workload::new(SEED);
    say("WRITING");
    for i in 1..=n {
        let c = w.next();
        a.apply(&c).expect("child: apply");
        if i % DURABLE_EVERY == 0 {
            a.durable_point().expect("child: durable point");
        } else if i % COMMIT_EVERY == 0 {
            a.commit().expect("child: commit");
        }
    }
    // If control reaches here the armed point NEVER FIRED — the code path was
    // not taken. Say so and exit non-abort, so the parent's SIGABRT assert
    // fails with a clear message instead of hanging.
    say("EXHAUSTED-NO-FAULT");
    std::process::exit(3);
}

/// Spawn the fault child with one point armed over `n` entries, and let it
/// abort itself.
fn spawn_fault_child(dir: &Path, fault: &str, n: u64) -> Child {
    let exe = std::env::current_exe().expect("test binary");
    Command::new(&exe)
        .args([
            "--exact",
            FAULT_CHILD_TEST,
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(CRASH_DIR_ENV, dir)
        .env(CRASH_SEED_ENV, SEED.to_string())
        .env(CRASH_N_ENV, n.to_string())
        .env(FAULT_ENV, fault)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn the fault child")
}

#[test]
fn each_fault_point_fires_and_the_node_repairs() {
    use std::os::unix::process::ExitStatusExt;

    let n = ENTRIES;
    let want = reference(n);
    for point in FAULT_POINTS {
        let fault = format!("{point}:1");
        let dir = std::env::temp_dir().join(format!(
            "queen-rsm-fault-{}-{}",
            std::process::id(),
            point.replace('.', "_"),
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("fault dir");

        let mut child = spawn_fault_child(&dir, &fault, n);
        // Wait for the child to abort ITSELF at the point (no kill from here).
        let deadline = Instant::now() + Duration::from_secs(60);
        let status = loop {
            if let Some(s) = child.try_wait().expect("try_wait") {
                break s;
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{fault}: the point never fired within 60s (code path not taken)");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(
            status.signal(),
            Some(9),
            "{fault}: the child exited {status:?}, not by SIGKILL — \
             the fault did not fire (a code=3 exit means it ran to the end)"
        );

        // §11.5: reopen the aborted state, replay every entry after the durable
        // index, and prove the repaired state is byte-equal to a clean run.
        let node = Node::at(dir.clone());
        {
            let (mut a, rec) = super::apply::open_at(&node);
            assert!(
                rec.applied_index >= rec.durable_index,
                "{fault}: reopened at {} behind durable {}",
                rec.applied_index,
                rec.durable_index
            );
            let mut w = Workload::new(SEED);
            let mut replayed = 0u64;
            for i in 1..=n {
                let c = w.next();
                if i <= rec.replay_after {
                    continue;
                }
                if let crate::rsm::apply::Applied::Executed { .. } = a.apply(&c).expect("replay") {
                    replayed += 1;
                }
            }
            settle(&mut a);
            assert!(replayed > 0, "{fault}: nothing was left to replay");
        }
        let got = node.digest();
        assert_eq!(
            got.whole,
            want.whole,
            "{fault}: the repaired replicated state differs, first at {:?}",
            got.first_difference(&want)
        );
    }
}

// ---------------------------------------------------------------------------
// A COMPLETION crashed mid-apply (§13.5 `apply.mid_entry`, I1/I11; WP-1.8)
// ---------------------------------------------------------------------------
//
// The HTTP crash matrix (test/raft/crash) reaches `apply.mid_entry` only on the
// first entries of a run, which are unavoidably pushes (a claim needs a prior
// push): its `nth∈{1,2}` cells crash on an `Append`, never on a cursor. So "a
// claim/ack entry crashed MID-APPLY" is NOT exercised by the HTTP matrix — the
// WP-1.8 refutation. `each_fault_point_fires_and_the_node_repairs` above proves
// the GENERAL mechanism (an uncommitted store txn is discarded and the whole
// entry replays, identical across effect kinds), but its `apply.mid_entry:1`
// lands on the shared `Workload`'s SEED entry (QueueUpsert + GroupUpsert +
// PartitionCreate) — pure setup, no completion.
//
// This test closes that gap deterministically: it builds a three-entry script
// whose LAST entry carries a `CursorSet` (a completion: it advances `committed`
// and bumps the Completed counter) as its FIRST of two effects, arms
// `apply.mid_entry:3` so the kill lands AFTER that completion is written to the
// open store txn but BEFORE the entry commits, and proves the reopened node
// replays to a state byte-equal to a clean run.
// The count of 3: the seed entry's three effects fire `apply.mid_entry` twice
// (after effects 0 and 1), the append entry has one effect and fires it not at
// all, so the completion entry's only mid-entry point is the third hit.

/// The child selected by [`a_completion_entry_crashed_mid_apply_repairs`]. Runs
/// only when the parent set both [`CRASH_DIR_ENV`] and [`FAULT_ENV`].
const CURSOR_CHILD_TEST: &str = "rsm::tests::apply_crash::crash_child_cursor_mid_entry";

/// A fixed three-entry script whose third entry's first effect is a completion
/// (`CursorSet` advancing `committed`). Deterministic and clock-free, so the
/// child, the reference run and the replay all build identical entries. The
/// per-entry `pid_base`/`kv_version_base`/`now_us` follow what a fresh applier
/// expects (I18/I5): pid_base is the running `next_pid` (1, then 2, then 2),
/// kv_version_base is 1 throughout (no KV writes), now_us is strictly monotone.
fn cursor_mid_apply_script() -> Vec<Committed> {
    let g = "g1";
    let pid: Pid = 1;
    let bucket = (pid % 8) as u16;
    let (t1, t2, t3) = (BASE_US + 1_000, BASE_US + 2_000, BASE_US + 3_000);

    // Entry 1 (index 1): create the queue, one group and one partition. Three
    // effects in one command — `apply.mid_entry` fires twice inside it.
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
                group: g.into(),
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

    // Entry 2 (index 2): append four messages, so offsets 0..3 exist for a
    // cursor to advance over. One effect — fires `apply.mid_entry` not at all.
    let e2 = Build::new(t2, 2, 100)
        .cmd(vec![Effect::Append {
            pid,
            bucket,
            base_offset: 0,
            count: 4,
            created_at_us: t2,
            hashes: hashes(0xAB, 4),
            blob: vec![0xAB; 24 * 4],
        }])
        .at(2, 1);

    // Entry 3 (index 3): a COMPLETION (advance committed to 1, two messages
    // consumed) then an append. Two effects, so `apply.mid_entry` fires once —
    // after the completion, before the append and before the commit.
    let mut row = fresh_cursor(1, t3);
    row.total_consumed = 2;
    let e3 = Build::new(t3, 2, 200)
        .cmd(vec![Effect::CursorSet {
            pid,
            group: g.into(),
            row,
        }])
        .cmd(vec![Effect::Append {
            pid,
            bucket,
            base_offset: 4,
            count: 1,
            created_at_us: t3,
            hashes: hashes(0xCD, 1),
            blob: vec![0xAB; 24],
        }])
        .at(3, 1);

    vec![e1, e2, e3]
}

/// The child: apply entries 1 and 2 and COMMIT them (so the store reopens with
/// them durable and the crash is one PAST a commit), then apply entry 3 with
/// `apply.mid_entry:3` armed — the kill lands after the completion is in the
/// open txn. Never runs unless the parent set both env vars.
#[test]
fn crash_child_cursor_mid_entry() {
    let Ok(dir) = std::env::var(CRASH_DIR_ENV) else {
        return;
    };
    if std::env::var(FAULT_ENV).is_err() {
        return;
    }
    crate::rsm::faults::init_from_env();
    let dir = PathBuf::from(dir);
    let store = crate::rsm::store::HeedStore::open(&dir.join("store"), &super::apply::store_opts())
        .expect("child: open store");
    let (mut a, _rec) =
        Applier::open(&store, &dir, cfg(), Arc::new(NoNotify)).expect("child: open applier");

    let script = cursor_mid_apply_script();
    a.apply(&script[0]).expect("child: apply seed"); // survives 2 mid_entry hits
    a.apply(&script[1]).expect("child: apply append"); // no mid_entry hit
    a.commit().expect("child: commit entries 1 and 2");
    // The completion entry: `apply.mid_entry` fires after the `CursorSet` and
    // aborts the process (SIGKILL). Control does not return.
    a.apply(&script[2]).expect("child: apply completion entry");
    // Reached only if the fault never fired (a wrong nth): make the parent's
    // SIGKILL assert fail loudly instead of hanging.
    say("EXHAUSTED-NO-FAULT");
    std::process::exit(3);
}

fn spawn_cursor_child(dir: &Path, fault: &str) -> Child {
    let exe = std::env::current_exe().expect("test binary");
    Command::new(&exe)
        .args([
            "--exact",
            CURSOR_CHILD_TEST,
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(CRASH_DIR_ENV, dir)
        .env(FAULT_ENV, fault)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn the cursor child")
}

#[test]
fn a_completion_entry_crashed_mid_apply_repairs() {
    use std::os::unix::process::ExitStatusExt;

    let script = cursor_mid_apply_script();

    // Reference: a clean, uninterrupted run of the same three entries.
    let want = {
        let node = Node::new("cursor-mid-ref");
        {
            let (mut a, _rec) = Applier::open(node.store(), node.path(), cfg(), Arc::new(NoNotify))
                .expect("ref: open");
            for c in &script {
                a.apply(c).expect("ref: apply");
            }
            settle(&mut a);
        }
        node.digest()
    };

    let dir = std::env::temp_dir().join(format!("queen-rsm-cursor-mid-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");

    let mut child = spawn_cursor_child(&dir, "apply.mid_entry:3");
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(s) = child.try_wait().expect("try_wait") {
            break s;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("apply.mid_entry:3 never fired on the completion entry (code path not taken)");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        status.signal(),
        Some(9),
        "the child exited {status:?}, not by SIGKILL — the completion mid-apply \
         fault did not fire (a code=3 exit means it ran to the end)"
    );

    // §11.5: reopen the aborted state, prove the completion entry was NOT
    // committed (the kill landed mid-apply), replay it, and prove byte-equal.
    let node = Node::at(dir.clone());
    {
        let (mut a, rec) = super::apply::open_at(&node);
        assert!(
            rec.applied_index >= rec.durable_index,
            "reopened at {} behind durable {}",
            rec.applied_index,
            rec.durable_index
        );
        assert!(
            rec.applied_index < 3,
            "the completion entry (index 3) was already committed at reopen \
             (applied={}); the kill did not land mid-apply",
            rec.applied_index
        );
        let mut replayed = 0u64;
        for (i, c) in script.iter().enumerate() {
            let idx = i as u64 + 1;
            if idx <= rec.replay_after {
                continue;
            }
            if let crate::rsm::apply::Applied::Executed { .. } = a.apply(c).expect("replay") {
                replayed += 1;
            }
        }
        settle(&mut a);
        assert!(replayed > 0, "nothing was left to replay");
    }
    let got = node.digest();
    assert_eq!(
        got.whole,
        want.whole,
        "the repaired replicated state differs, first at {:?}",
        got.first_difference(&want)
    );
}

// ---------------------------------------------------------------------------
// Sharded apply: a node killed with runs in flight on its shard threads
// ---------------------------------------------------------------------------
//
// The child applies the WIDE workload (`apply_shards::Wide`: dozens of
// partitions per entry, creates, claims, acks, watermarks, dead letters, and
// global effects between the runs) at four shards, every entry on the pool.
// The kill lands wherever it lands — most of the child's time is inside runs,
// so usually with shard threads half way through an entry. The parent reopens
// the directory at ONE shard (the count is node-local and may change across a
// restart), replays from the durable index, and must hold exactly what an
// uninterrupted one-thread run holds.

const WIDE_CHILD_TEST: &str = "rsm::tests::apply_crash::crash_child_wide_sharded_applier";
const WIDE_ENTRIES: u64 = 400;
const WIDE_SEED: u64 = 0x5AA2_D000_0001;

fn wide_cfg(shards: usize) -> crate::rsm::apply::ApplyConfig {
    crate::rsm::apply::ApplyConfig {
        apply_shards: shards,
        apply_shard_min: 1,
        ..cfg()
    }
}

#[test]
fn crash_child_wide_sharded_applier() {
    let Ok(dir) = std::env::var(CRASH_DIR_ENV) else {
        return;
    };
    if std::env::var(WIDE_CHILD_ENV).is_err() {
        return;
    }
    let dir = PathBuf::from(dir);
    let store = crate::rsm::store::HeedStore::open(&dir.join("store"), &super::apply::store_opts())
        .expect("child: open store");
    let (mut a, _rec) =
        Applier::open(&store, &dir, wide_cfg(4), Arc::new(NoNotify)).expect("child: open applier");
    let mut w = super::apply_shards::Wide::new(WIDE_SEED);
    for i in 1..=WIDE_ENTRIES {
        a.apply(&w.next()).expect("child: apply");
        if i.is_multiple_of(23) {
            a.durable_point().expect("child: durable point");
        } else if i.is_multiple_of(5) {
            a.commit().expect("child: commit");
        }
        if i == 1 {
            say("WRITING");
        }
    }
    say(&format!("EXHAUSTED {WIDE_ENTRIES}"));
    std::thread::sleep(Duration::from_secs(120));
    panic!("child: was not killed");
}

/// Set on the wide child only, so the timing child above never runs it.
const WIDE_CHILD_ENV: &str = "QUEEN_RSM_APPLY_CRASH_WIDE";

fn spawn_wide_child(dir: &Path) -> Kid {
    let exe = std::env::current_exe().expect("test binary");
    let mut child = Command::new(&exe)
        .args([
            "--exact",
            WIDE_CHILD_TEST,
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(CRASH_DIR_ENV, dir)
        .env(WIDE_CHILD_ENV, "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn the wide child");
    let stdout = child.stdout.take().expect("piped stdout");
    let (tx, lines) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout)
            .lines()
            .map_while(std::result::Result::ok)
        {
            if tx.send(line).is_err() {
                return;
            }
        }
    });
    Kid { child, lines }
}

#[test]
fn a_node_killed_with_runs_in_flight_repairs_at_another_shard_count() {
    // The reference: one thread, uninterrupted, the same cadences.
    let want = {
        let node = Node::new("wide-crash-ref");
        {
            let (mut a, _) =
                Applier::open(node.store(), node.path(), wide_cfg(1), Arc::new(NoNotify))
                    .expect("ref: open");
            let mut w = super::apply_shards::Wide::new(WIDE_SEED);
            for i in 1..=WIDE_ENTRIES {
                a.apply(&w.next()).expect("ref: apply");
                if i.is_multiple_of(23) {
                    a.durable_point().expect("ref: durable point");
                } else if i.is_multiple_of(5) {
                    a.commit().expect("ref: commit");
                }
            }
            settle(&mut a);
        }
        node.digest()
    };

    let mut weak = 0;
    for (round, delay) in KILL_AFTER.iter().enumerate() {
        let dir = std::env::temp_dir().join(format!(
            "queen-rsm-apply-crash-wide-{}-{round}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("round dir");
        let kid = spawn_wide_child(&dir);
        assert!(
            kid.wait_for("WRITING"),
            "round {round}: the child never started"
        );
        std::thread::sleep(*delay);
        if kid.exhausted() {
            weak += 1;
        }
        kid.kill();

        let node = Node::at(dir.clone());
        {
            // Reopened at ONE shard: the count is node-local.
            let (mut a, rec) =
                Applier::open(node.store(), node.path(), wide_cfg(1), Arc::new(NoNotify))
                    .expect("round: the killed node reopens");
            assert_eq!(rec.applied_index, rec.durable_index);
            let mut w = super::apply_shards::Wide::new(WIDE_SEED);
            let mut replayed = 0u64;
            for i in 1..=WIDE_ENTRIES {
                let c = w.next();
                if i <= rec.replay_after {
                    continue;
                }
                if let crate::rsm::apply::Applied::Executed { .. } = a.apply(&c).expect("replay") {
                    replayed += 1;
                }
                if i.is_multiple_of(23) {
                    a.durable_point().expect("durable point");
                } else if i.is_multiple_of(5) {
                    a.commit().expect("commit");
                }
            }
            settle(&mut a);
            assert!(replayed > 0, "round {round}: nothing was left to replay");
        }
        let got = node.digest();
        assert_eq!(
            got.whole,
            want.whole,
            "round {round} ({delay:?}): the repaired state differs, first at {:?}",
            got.first_difference(&want)
        );
    }
    assert!(
        weak < KILL_AFTER.len(),
        "every round killed a child that had already finished"
    );
}
