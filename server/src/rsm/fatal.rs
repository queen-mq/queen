//! A storage error that stops the node: restart, or stay stopped (2.12).
//!
//! Until 2.12 a node whose raft log writer, queue log, store commit or apply
//! failed on a write stopped where it was and stayed up: on 2026-11-30, with
//! too few open files (soft limit 1,024, ~1,150 connections), all three
//! brokers logged `Too many open files` on a write, poisoned their log
//! (`raft log writer poisoned; node stops`) and kept running, stuck. They did
//! not recover when the files were free again, and answered `/health` 503
//! while a TCP connect still worked (the Helm liveness probe is
//! `tcpSocket`): a full outage until someone restarted them by hand. A full
//! disk takes the same road.
//!
//! Three kinds of stop:
//! - ENVIRONMENTAL: the operating system refused a write (no space, no file
//!   descriptor, an I/O error, a failed fsync). Nothing of the node's state
//!   is wrong: the raft log is the write-ahead log, and a restart replays from
//!   the durable point once the cause is gone. The process logs one clear
//!   error line and exits [`RESTART_EXIT_CODE`] (75), the code a received
//!   snapshot already exits with to be started again (`run.sh`, a pod's
//!   restart). At the next boot `main.rs` waits for free space instead of
//!   failing again at once (`QUEEN_BOOT_MIN_FREE_MB`).
//! - DETERMINISTIC: apply refused an entry (an inconsistent entry, a key that
//!   does not fit). A restart replays the same entry and stops on it again,
//!   so the node stays stopped, visible in `/health`, as in 2.11; the way out
//!   is `QUEEN_RAFT_APPLY_SKIP` or a code change.
//! - OF THIS RUN: raft stopped on a state that is only in memory and should not
//!   be ([`stopped_to_restart`]). Nothing on the disk is wrong and a start
//!   clears it: the process exits like the first kind.
//!
//! The exit is the broker binary's default (`main.rs` marks it); the embedded
//! library (`queen::Broker`) keeps the node stopped, as in 2.11, so a storage
//! error never ends its host. `QUEEN_EXIT_ON_STORAGE_ERROR` overrides both ways.

use std::io;

/// The exit status that asks the supervisor to start the process again.
pub const RESTART_EXIT_CODE: i32 = 75;

/// Whether an errno is the operating system short of a resource, or failing
/// an I/O, which a restart recovers from once the cause is gone.
pub fn errno_environmental(errno: i32) -> bool {
    matches!(
        errno,
        libc::ENOSPC
            | libc::EDQUOT
            | libc::EMFILE
            | libc::ENFILE
            | libc::EIO
            | libc::ENOMEM
            | libc::ENOBUFS
    )
}

/// [`errno_environmental`] of an `io::Error`, by its errno, else its kind,
/// else its text (an error re-wrapped as `io::Error::other(..)` keeps only
/// the text: [`text_environmental`]).
pub fn io_environmental(e: &io::Error) -> bool {
    if let Some(n) = e.raw_os_error() {
        return errno_environmental(n);
    }
    match e.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded | io::ErrorKind::OutOfMemory => {
            true
        }
        _ => text_environmental(&e.to_string()),
    }
}

/// [`errno_environmental`] of an error's text: Rust's `(os error N)`, else
/// the C library's words for those errnos (LMDB reports them as text).
pub fn text_environmental(s: &str) -> bool {
    if let Some(n) = os_error_of(s) {
        return errno_environmental(n);
    }
    const WORDS: &[&str] = &[
        "No space left on device",
        "Disk quota exceeded",
        "Too many open files",
        "Input/output error",
        "Cannot allocate memory",
        "No buffer space available",
    ];
    WORDS.iter().any(|w| s.contains(w))
}

/// The `N` of the last `(os error N)` in `s`.
fn os_error_of(s: &str) -> Option<i32> {
    let at = s.rfind("(os error ")?;
    let rest = &s[at + "(os error ".len()..];
    rest[..rest.find(')')?].trim().parse().ok()
}

/// Whether this process is the broker binary (`main.rs` says so at boot,
/// [`mark_broker_binary`]). The embedded library (`queen::Broker`) never
/// does: a storage error there must not end the HOST application.
static BROKER_BINARY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Called by the broker binary at boot: an environmental storage error ends
/// the process by default (exit 75, [`exit_on_storage_error`]).
pub fn mark_broker_binary() {
    BROKER_BINARY.store(true, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(test)]
thread_local! {
    /// A test's process kind, for the calling thread only.
    static TEST_BINARY: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Run the rest of the calling thread's test as the broker binary (`true`)
/// or the embedded library (`false`).
#[cfg(test)]
pub fn act_as_binary_for_test(binary: bool) {
    TEST_BINARY.with(|c| c.set(Some(binary)));
}

fn is_broker_binary() -> bool {
    #[cfg(test)]
    if let Some(b) = TEST_BINARY.with(|c| c.get()) {
        return b;
    }
    BROKER_BINARY.load(std::sync::atomic::Ordering::Relaxed)
}

/// `QUEEN_EXIT_ON_STORAGE_ERROR` (default: on for the broker binary, off for
/// the embedded library): whether an environmental storage error, or a stop
/// that a start clears ([`stopped_to_restart`]), ends the process (exit 75) so
/// that the supervisor starts it again. Off, the node
/// stays up and stopped, as in 2.11, until someone restarts it (in an
/// embedding host: until the host restarts the broker).
pub fn exit_on_storage_error() -> bool {
    crate::config::env_bool("QUEEN_EXIT_ON_STORAGE_ERROR", is_broker_binary())
}

/// What the operator frees, for the error line.
fn remedy(why: &str) -> &'static str {
    match os_error_of(why) {
        Some(libc::EMFILE) | Some(libc::ENFILE) => {
            "raise the open-file limit (ulimit -n, LimitNOFILE, the container runtime's nofile)"
        }
        Some(libc::ENOSPC) | Some(libc::EDQUOT) => {
            "free or grow the disk of the data directory; the next start waits for room"
        }
        Some(libc::ENOMEM) | Some(libc::ENOBUFS) => "give the node more memory",
        _ if why.contains("Too many open files") => {
            "raise the open-file limit (ulimit -n, LimitNOFILE, the container runtime's nofile)"
        }
        _ if why.contains("No space left") || why.contains("quota") => {
            "free or grow the disk of the data directory; the next start waits for room"
        }
        _ => "check the disk of the data directory (dmesg, the volume's health)",
    }
}

/// A storage write of this node failed and stopped it: `source` names the
/// writer (`raft log`, `apply`, ...), `why` the error, `environmental` the
/// caller's verdict ([`io_environmental`], [`text_environmental`]). An
/// environmental stop ends the process with [`RESTART_EXIT_CODE`] (unless
/// `QUEEN_EXIT_ON_STORAGE_ERROR=0`); anything else returns `false` and the
/// node stays stopped. Returns whether the process exits (in a unit test: is
/// recorded as exiting, [`take_exit_for_test`]).
pub fn storage_stopped(source: &str, why: &str, environmental: bool) -> bool {
    let then = "Nothing of the node's state is lost, the restart replays the raft log";
    refused("a write", then, source, why, environmental)
}

/// [`storage_stopped`] for a read: openraft stops a node whose raft log cannot
/// be read, as it does on a write that failed.
pub fn read_stopped(source: &str, why: &str, environmental: bool) -> bool {
    let then = "This node could not read its own log";
    refused("a read", then, source, why, environmental)
}

fn refused(what: &str, then: &str, source: &str, why: &str, environmental: bool) -> bool {
    if !environmental {
        return false;
    }
    if !exit_on_storage_error() {
        tracing::error!(
            target: "rsm",
            source,
            why,
            "STORAGE ERROR: this node stops and stays up, stopped (the embedded library, or QUEEN_EXIT_ON_STORAGE_ERROR=0): restart it once the cause is gone"
        );
        return false;
    }
    tracing::error!(
        target: "rsm",
        source,
        why,
        remedy = remedy(why),
        exit_code = RESTART_EXIT_CODE,
        "STORAGE ERROR: the operating system refused {what} of the {source} ({why}). {then}: \
         the process exits {RESTART_EXIT_CODE} to be started again. To do: {}",
        remedy(why),
    );
    exit_process(RESTART_EXIT_CODE);
    true
}

/// Raft of this node stops on a state of this run that should not be (`why`),
/// with nothing wrong on its disk. A start clears it, and another node leads
/// meanwhile: ends the process as [`storage_stopped`] does, under the same
/// setting, and returns as it does.
pub fn stopped_to_restart(source: &str, why: &str) -> bool {
    if !exit_on_storage_error() {
        tracing::error!(
            target: "rsm",
            source,
            why,
            "RAFT STOPPED: this node stays up, stopped (the embedded library, or QUEEN_EXIT_ON_STORAGE_ERROR=0). Nothing on its disk is wrong: restart it"
        );
        return false;
    }
    tracing::error!(
        target: "rsm",
        source,
        why,
        exit_code = RESTART_EXIT_CODE,
        "RAFT STOPPED ({why}). Nothing on this node's disk is wrong: the process exits \
         {RESTART_EXIT_CODE} to be started again. This should not happen: please report it with \
         this line",
    );
    exit_process(RESTART_EXIT_CODE);
    true
}

// ---------------------------------------------------------------------------
// At boot: room on the disk, and enough file descriptors
// ---------------------------------------------------------------------------

const MIB: u64 = 1 << 20;

/// `QUEEN_BOOT_MIN_FREE_MB` (default 256; `0`: no wait): the free space the
/// data directory's file system must have before the node opens its storage.
/// Opening replays the log, writes the store and the queue logs: below this
/// the first writes fail, the node exits 75 ([`storage_stopped`]) and the
/// supervisor starts it again into the same wall. Waiting costs nothing: a
/// node that cannot write could not serve either. The disk gate's marks
/// (`QUEEN_RAFT_DISK_HIGH_PCT`, 85, and `_LOW_PCT`, 80) refuse CLIENTS' new
/// data, not the node's own writes, and are not waited for here: a node over
/// 85% starts, replicates and serves reads and deletes, as in 2.11.
pub fn boot_min_free_bytes() -> u64 {
    crate::config::env_u64("QUEEN_BOOT_MIN_FREE_MB")
        .unwrap_or(256)
        .saturating_mul(MIB)
}

/// Whether a file system with `free` of `total` bytes has room to open the
/// node. `total` of 0 (not measured: no statvfs) never holds the boot.
pub fn boot_has_room(free: u64, total: u64, min_free: u64) -> bool {
    total == 0 || free >= min_free
}

/// How often the wait for room says so.
const ROOM_WARN_EVERY: std::time::Duration = std::time::Duration::from_secs(30);

/// Wait, before the storage opens, until the data directory has room
/// ([`boot_has_room`]): a warning every 30 s, never an exit, so a full disk
/// does not turn into a restart loop. Returns at once when there is room.
pub async fn wait_for_room(dir: &std::path::Path) {
    let min_free = boot_min_free_bytes();
    if min_free == 0 {
        return;
    }
    let mut last_warn: Option<std::time::Instant> = None;
    let started = std::time::Instant::now();
    loop {
        let (total, free) = crate::syscollect::filesystem_usage(dir).unwrap_or((0, 0));
        if boot_has_room(free, total, min_free) {
            if last_warn.is_some() {
                tracing::info!(
                    target: "boot",
                    dir = %dir.display(),
                    free_mb = free / MIB,
                    waited_s = started.elapsed().as_secs(),
                    "the data directory has room again: the node starts"
                );
            }
            return;
        }
        if last_warn.is_none_or(|t| t.elapsed() >= ROOM_WARN_EVERY) {
            tracing::warn!(
                target: "boot",
                dir = %dir.display(),
                free_mb = free / MIB,
                total_mb = total / MIB,
                min_free_mb = min_free / MIB,
                "the data directory's disk is too full to open the node safely: waiting for \
                 room (free or grow the disk; QUEEN_BOOT_MIN_FREE_MB sets the floor). The node \
                 starts by itself once there is room"
            );
            last_warn = Some(std::time::Instant::now());
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

/// The most the soft open-file limit is raised to.
const NOFILE_CEIL: u64 = 1_048_576;

/// The soft open-file limit to ask for, from the current `soft` and `hard`
/// ones: the hard limit (at most [`NOFILE_CEIL`]), never lower than `soft`.
pub fn nofile_target(soft: u64, hard: u64) -> u64 {
    hard.min(NOFILE_CEIL).max(soft)
}

/// The descriptors a node needs besides its client connections: its log
/// files, its stores, the raft links and the peers' connections.
pub const NOFILE_OWN_ROOM: u64 = 4096;

/// At boot, raise the soft open-file limit to the hard one
/// ([`nofile_target`]). Too few descriptors made every broker of a cluster
/// fail a write and stop (2026-11-30: soft limit 1,024, ~1,150 connections);
/// most containers start with a soft limit far below the hard one. Logs both
/// values, and warns when the result is below `connections` (the connection
/// cap) plus [`NOFILE_OWN_ROOM`]. Returns the soft limit in force.
pub fn raise_nofile_limit(connections: u64) -> Option<u64> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `lim` is a valid, writable rlimit.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } != 0 {
        return None;
    }
    let (soft, hard) = (lim.rlim_cur as u64, lim.rlim_max as u64);
    let want = nofile_target(soft, hard);
    let mut now = soft;
    if want > soft {
        let new = libc::rlimit {
            rlim_cur: want as libc::rlim_t,
            rlim_max: lim.rlim_max,
        };
        // SAFETY: `new` is a valid rlimit; raising the soft limit up to the
        // hard one needs no privilege.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &new) } == 0 {
            now = want;
        } else {
            tracing::warn!(
                target: "boot",
                soft,
                hard,
                wanted = want,
                error = %io::Error::last_os_error(),
                "could not raise the open-file limit"
            );
        }
    }
    tracing::info!(target: "boot", soft_before = soft, hard, soft = now, "open-file limit");
    let needed = connections.saturating_add(NOFILE_OWN_ROOM);
    if now < needed {
        tracing::warn!(
            target: "boot",
            soft = now,
            hard,
            connections,
            needed,
            "the open-file limit is below the connection cap (QUEEN_MAX_CONNECTIONS) plus the \
             node's own files: past it a write fails with `Too many open files` and the node \
             restarts. Raise the hard limit (LimitNOFILE, ulimit -Hn, the container runtime's \
             nofile) or lower QUEEN_MAX_CONNECTIONS"
        );
    }
    Some(now)
}

#[cfg(not(test))]
fn exit_process(code: i32) {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // Give the error line time to leave (the log writer, a pipe to the
        // collector); the node is stopped already, nothing waits on it.
        std::thread::sleep(std::time::Duration::from_millis(300));
        std::process::exit(code)
    });
    // Another thread is exiting: never return to a writer that failed.
    loop {
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

#[cfg(test)]
thread_local! {
    static WOULD_EXIT: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

/// In a unit test the process never exits: the code it would have exited
/// with is kept for the calling thread.
#[cfg(test)]
fn exit_process(code: i32) {
    WOULD_EXIT.with(|c| c.set(Some(code)));
}

/// The exit code a storage stop on this thread would have ended the process
/// with, since the last call.
#[cfg(test)]
pub fn take_exit_for_test() -> Option<i32> {
    WOULD_EXIT.with(|c| c.take())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_operating_system_short_of_a_resource_is_environmental() {
        for n in [
            libc::ENOSPC,
            libc::EDQUOT,
            libc::EMFILE,
            libc::ENFILE,
            libc::EIO,
            libc::ENOMEM,
            libc::ENOBUFS,
        ] {
            assert!(errno_environmental(n), "errno {n}");
            assert!(
                io_environmental(&io::Error::from_raw_os_error(n)),
                "errno {n}"
            );
            let wrapped = io::Error::other(format!(
                "raft log write failed: {}",
                io::Error::from_raw_os_error(n)
            ));
            assert!(io_environmental(&wrapped), "wrapped errno {n}: {wrapped}");
        }
        for n in [
            libc::ENOENT,
            libc::EACCES,
            libc::EINVAL,
            libc::EEXIST,
            libc::EROFS,
        ] {
            assert!(!errno_environmental(n), "errno {n}");
            assert!(
                !io_environmental(&io::Error::from_raw_os_error(n)),
                "errno {n}"
            );
        }
        assert!(io_environmental(&io::Error::from(
            io::ErrorKind::StorageFull
        )));
        assert!(io_environmental(&io::Error::from(
            io::ErrorKind::QuotaExceeded
        )));
        assert!(io_environmental(&io::Error::from(
            io::ErrorKind::OutOfMemory
        )));
        assert!(!io_environmental(&io::Error::from(
            io::ErrorKind::InvalidData
        )));
        assert!(!io_environmental(&io::Error::from(io::ErrorKind::NotFound)));
        // LMDB's words, without an os error suffix.
        assert!(text_environmental("commit failed: No space left on device"));
        assert!(text_environmental("mdb: Input/output error"));
        assert!(!text_environmental(
            "apply: I5: entry now_us 3 is below the last applied 4"
        ));
        assert!(!text_environmental("raft log writer: closed"));
        // The last os error counts.
        assert!(!text_environmental("(os error 28) then (os error 2)"));
    }

    /// Apply's own failures: what the operating system refused is
    /// environmental; a deterministic refusal (every node stops on the entry,
    /// a restart replays it) never is, and neither is a node-local failure a
    /// restart does not cure (a digest disagreement, a gap).
    #[test]
    fn apply_failures_are_classified() {
        use crate::rsm::apply::ApplyError;
        use crate::rsm::store::StoreError;
        let env = [
            ApplyError::Store(StoreError::CommitFailed {
                durable: true,
                detail: "sync".into(),
            }),
            ApplyError::Store(StoreError::Mdb("No space left on device".into())),
            ApplyError::Qlog(io::Error::from_raw_os_error(libc::EMFILE)),
            ApplyError::LocalMetrics(io::Error::from_raw_os_error(libc::ENOSPC)),
        ];
        for e in &env {
            assert!(e.environmental(), "{e}");
        }
        let not = [
            ApplyError::Store(StoreError::KeyTooLong {
                keyspace: "queues",
                len: 600,
                max: 511,
            }),
            ApplyError::Store(StoreError::MapFull {
                used_bytes: 1,
                map_bytes: 1,
            }),
            ApplyError::Inconsistent {
                what: "x",
                detail: "Too many open files (os error 24)".into(),
            },
            ApplyError::TimeWentBackwards { last: 4, got: 3 },
            ApplyError::Gap {
                expected: 2,
                got: 5,
            },
            ApplyError::Qlog(io::Error::from_raw_os_error(libc::ENOENT)),
        ];
        for e in &not {
            assert!(!e.environmental(), "{e}");
        }
    }

    #[test]
    fn the_boot_waits_only_below_the_free_floor() {
        let mib = 1u64 << 20;
        assert!(boot_has_room(300 * mib, 10_000 * mib, 256 * mib));
        assert!(boot_has_room(256 * mib, 10_000 * mib, 256 * mib));
        assert!(!boot_has_room(255 * mib, 10_000 * mib, 256 * mib));
        assert!(!boot_has_room(0, 10_000 * mib, 256 * mib));
        // 99% used with gigabytes free: starts (the disk gate refuses the
        // clients' new data; the node's own writes fit).
        assert!(boot_has_room(10_000 * mib, 1_000_000 * mib, 256 * mib));
        // Not measured: never held.
        assert!(boot_has_room(0, 0, 256 * mib));
        assert!(boot_has_room(0, 10_000 * mib, 0));
    }

    #[test]
    fn the_open_file_limit_is_raised_to_the_hard_one_only() {
        assert_eq!(nofile_target(1024, 524_288), 524_288);
        assert_eq!(nofile_target(1024, u64::MAX), NOFILE_CEIL);
        // Already high: left alone, never lowered.
        assert_eq!(nofile_target(2_000_000, u64::MAX), 2_000_000);
        assert_eq!(nofile_target(65_536, 65_536), 65_536);
        assert_eq!(nofile_target(70_000, 65_536), 70_000);
    }

    /// The embedded library (`queen::Broker`) never ends its host: an
    /// environmental stop keeps the node stopped, as in 2.11, unless the
    /// host opts in with `QUEEN_EXIT_ON_STORAGE_ERROR`.
    #[test]
    fn the_embedded_library_does_not_exit_by_default() {
        act_as_binary_for_test(false);
        let _ = take_exit_for_test();
        let why = "raft log write failed: No space left on device (os error 28)";
        assert!(!storage_stopped("raft log", why, true));
        assert_eq!(take_exit_for_test(), None);
        assert!(!exit_on_storage_error());
    }

    /// The broker binary (`main.rs` marks it) exits 75 by default; the
    /// variable turns it off.
    #[test]
    fn the_broker_binary_exits_by_default() {
        act_as_binary_for_test(true);
        assert!(exit_on_storage_error());
    }

    #[test]
    fn an_environmental_stop_exits_75_and_a_deterministic_one_does_not() {
        act_as_binary_for_test(true);
        let _ = take_exit_for_test();
        let why = "raft log write failed: Too many open files (os error 24)";
        assert!(storage_stopped("raft log", why, text_environmental(why)));
        assert_eq!(take_exit_for_test(), Some(RESTART_EXIT_CODE));
        let why = "apply: entry: unknown effect kind 99";
        assert!(!storage_stopped("apply", why, text_environmental(why)));
        assert_eq!(take_exit_for_test(), None);
    }

    /// A state of this run ends a broker, which a start brings back, and never
    /// the host of the embedded library.
    #[test]
    fn a_stop_that_a_start_clears_exits_75_in_the_broker_only() {
        let _ = take_exit_for_test();
        for (broker, code) in [(true, Some(RESTART_EXIT_CODE)), (false, None)] {
            act_as_binary_for_test(broker);
            assert_eq!(stopped_to_restart("raft log", "purged"), broker);
            assert_eq!(take_exit_for_test(), code);
        }
    }
}
