//! What a starting node needs and another process may still have: its data
//! directory and its ports.
//!
//! A supervisor that starts the process again once it ended (systemd,
//! Kubernetes in the same pod) never meets this: the kernel has closed a
//! process's files and sockets before its parent learns of its end. A start
//! that does not wait for that end does: a script, a pod deleted by force
//! whose container still runs, a second broker started by hand.
//!
//! Until 2026-12-23 that second broker opened the store and the queue logs of
//! the running one, and applied the last log entries to them once more. It
//! ended only when it listened on the raft port, with `Address already in use`
//! (Jepsen campaign 15, mv-timers-lz-crash-r3, node n5). Now a node locks its
//! data directory before it opens anything there ([`lock_dir`]), and waits
//! [`boot_wait`] for the directory and for each of its ports: a process on its
//! way out lets go in a moment. What is still in use then ends the start, with
//! an error that says what to do.

use std::fs::File;
use std::future::Future;
use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::{Duration, Instant};

/// How often what is in use is tried again.
const TRY_EVERY: Duration = Duration::from_millis(100);

/// `QUEEN_BOOT_WAIT_S` (default 30; `0`: no wait): how long a starting node
/// waits for its data directory, and for each of its ports, while another
/// process has it.
pub fn boot_wait() -> Duration {
    Duration::from_secs(crate::config::env_u64("QUEEN_BOOT_WAIT_S").unwrap_or(30))
}

/// Another process has it: a port, or a locked directory.
fn in_use(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::AddrInUse | io::ErrorKind::WouldBlock
    )
}

/// What to do about a port that stays in use. `setting` gives the node
/// another one.
pub fn port_remedy(setting: &str) -> String {
    format!(
        "`ss -ltnp` names the process that has the port. Stop that process, or give this node \
         another port ({setting})"
    )
}

/// Something a starting node needs, and how long it waits for it.
pub struct Needed {
    what: &'static str,
    /// What to do when it stays in use.
    remedy: String,
    wait: Duration,
    /// When it was first found in use.
    since: Option<Instant>,
}

impl Needed {
    /// A port to listen on; `setting` gives the node another one.
    pub fn port(what: &'static str, setting: &str, wait: Duration) -> Needed {
        Needed {
            what,
            remedy: port_remedy(setting),
            wait,
            since: None,
        }
    }

    /// Taking it failed with `e`. `Ok`: it is in use, try again. An error that
    /// no wait cures comes back as it is; one that lasted the whole wait, with
    /// what to do.
    fn again(&mut self, e: io::Error) -> io::Result<()> {
        if !in_use(&e) {
            return Err(e);
        }
        if self.since.is_none() && !self.wait.is_zero() {
            tracing::warn!(
                target: "boot",
                error = %e,
                wait_s = self.wait.as_secs(),
                "{} is in use: this node waits for the process that has it to end \
                 (QUEEN_BOOT_WAIT_S)",
                self.what
            );
        }
        if self.since.get_or_insert_with(Instant::now).elapsed() < self.wait {
            return Ok(());
        }
        let waited = if self.wait.is_zero() {
            String::new()
        } else {
            format!(", still after {:?} (QUEEN_BOOT_WAIT_S)", self.wait)
        };
        Err(io::Error::new(
            e.kind(),
            format!("{e}{waited}. {}", self.remedy),
        ))
    }

    /// The node has it now.
    fn taken(&self) {
        if let Some(since) = self.since {
            tracing::info!(
                target: "boot",
                waited_ms = since.elapsed().as_millis() as u64,
                "{} is free: the start goes on",
                self.what
            );
        }
    }
}

/// `take`, again and again while what it takes is in use. Blocks the thread,
/// as the open of a raft group does.
pub fn until_free<T, F>(mut needed: Needed, mut take: F) -> io::Result<T>
where
    F: FnMut() -> io::Result<T>,
{
    loop {
        match take() {
            Ok(t) => {
                needed.taken();
                return Ok(t);
            }
            Err(e) => needed.again(e)?,
        }
        std::thread::sleep(TRY_EVERY);
    }
}

/// [`until_free`] for a caller on a runtime.
pub async fn until_free_async<T, F, Fut>(mut needed: Needed, mut take: F) -> io::Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = io::Result<T>>,
{
    loop {
        match take().await {
            Ok(t) => {
                needed.taken();
                return Ok(t);
            }
            Err(e) => needed.again(e)?,
        }
        tokio::time::sleep(TRY_EVERY).await;
    }
}

/// A node's lock on its data directory. Let go when dropped, and by the kernel
/// when the process ends, however it ends. It holds between the processes of
/// one machine, not between two machines that share a network disk.
#[derive(Debug)]
pub struct DirLock {
    /// `None`: the file system takes no lock.
    _dir: Option<File>,
}

/// Lock the data directory `dir` for this node, created if it is not there,
/// before anything in it is opened. Waits up to `wait` for another broker that
/// has it. A file system that takes no lock costs a warning, not the start.
pub async fn lock_dir(dir: &Path, wait: Duration) -> io::Result<DirLock> {
    let needed = Needed {
        what: "the data directory",
        remedy: format!(
            "`fuser -v {}` names that broker. Stop it, or give this node a directory of its own \
             (QUEEN_RAFT_DIR)",
            dir.display()
        ),
        wait,
        since: None,
    };
    match until_free_async(needed, || std::future::ready(try_lock(dir))).await {
        Ok(locked) => Ok(DirLock { _dir: Some(locked) }),
        Err(e) if in_use(&e) => Err(e),
        Err(e) => {
            tracing::warn!(
                target: "boot",
                dir = %dir.display(),
                error = %e,
                "could not lock the data directory: a second broker started on it would not be \
                 refused. Run one only"
            );
            Ok(DirLock { _dir: None })
        }
    }
}

/// The directory itself is locked: no file in it, so nothing is left behind.
fn try_lock(dir: &Path) -> io::Result<File> {
    std::fs::create_dir_all(dir)?;
    let locked = File::open(dir)?;
    // SAFETY: flock takes no memory, and `locked` keeps the descriptor open.
    if unsafe { libc::flock(locked.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(locked);
    }
    let e = io::Error::last_os_error();
    if !in_use(&e) {
        return Err(e);
    }
    Err(io::Error::new(
        e.kind(),
        format!(
            "the data directory {} is in use by another broker",
            dir.display()
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Duration = Duration::from_secs(60);

    fn port(wait: Duration) -> Needed {
        Needed::port("the test's port", "THE_SETTING", wait)
    }

    fn scratch(tag: &str) -> std::path::PathBuf {
        let name = format!("queen-boot-wait-{tag}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn what_is_in_use_is_taken_once_it_is_free() {
        let mut tries = 0;
        let got = until_free(port(LONG), || {
            tries += 1;
            if tries < 3 {
                Err(io::Error::from(io::ErrorKind::AddrInUse))
            } else {
                Ok("taken")
            }
        });
        assert_eq!(got.expect("free at the third try"), "taken");
        assert_eq!(tries, 3);
    }

    /// Only what is in use is worth a wait.
    #[test]
    fn another_error_ends_the_start_at_once() {
        let mut tries = 0;
        let got: io::Result<()> = until_free(port(LONG), || {
            tries += 1;
            Err(io::Error::new(io::ErrorKind::PermissionDenied, "not yours"))
        });
        assert_eq!(got.expect_err("refused").to_string(), "not yours");
        assert_eq!(tries, 1);
    }

    /// Two brokers in one data directory: the second one opened the store and
    /// the queue logs of the first, and wrote to them (Jepsen campaign 15,
    /// mv-timers-lz-crash-r3). Now it gets no further than the lock.
    #[tokio::test]
    async fn a_second_broker_does_not_open_the_data_directory_of_a_running_one() {
        let dir = scratch("second");
        let running = lock_dir(&dir, Duration::ZERO).await.expect("the first");
        for wait in [Duration::ZERO, Duration::from_millis(300)] {
            let said = lock_dir(&dir, wait)
                .await
                .expect_err("a second broker in the directory")
                .to_string();
            let at = dir.display().to_string();
            for part in [at.as_str(), "in use by another broker", "QUEEN_RAFT_DIR"] {
                assert!(said.contains(part), "`{part}` is missing: {said}");
            }
            assert_eq!(
                said.contains("still after 300ms (QUEEN_BOOT_WAIT_S)"),
                !wait.is_zero(),
                "{said}"
            );
        }
        drop(running);
        // With a wait: a test beside this one that starts a process shares
        // every open file with it until that process runs its own program.
        lock_dir(&dir, LONG)
            .await
            .expect("let go with the broker that had it");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A start that comes before the last process is gone goes on once it is.
    #[tokio::test]
    async fn the_data_directory_of_a_process_on_its_way_out_is_waited_for() {
        let dir = scratch("waited");
        let last = lock_dir(&dir, Duration::ZERO).await.expect("the last");
        // `join!` starts with the first: it finds the directory locked, and the
        // second one lets it go.
        let (next, ()) = tokio::join!(lock_dir(&dir, LONG), async { drop(last) });
        next.expect("the next life has the directory");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
