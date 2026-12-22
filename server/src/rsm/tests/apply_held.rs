//! Keeps a facade's apply from starting its next entry.

use std::sync::Arc;

use crate::rsm::facade::real::RaftFacade;

/// While it lives, what is planned and committed is not applied: it lands
/// late, as an entry does that a leader without its quorum kept in its log
/// (`RaftFacade::hold_apply`). The guard lives on a thread of its own, so no
/// lock is held across an await.
pub(super) struct ApplyHeld {
    release: std::sync::mpsc::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ApplyHeld {
    pub(super) fn new(f: &Arc<RaftFacade>) -> ApplyHeld {
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let (held, is_held) = std::sync::mpsc::channel::<()>();
        let f = f.clone();
        let thread = std::thread::spawn(move || {
            let _gate = f.hold_apply();
            let _ = held.send(());
            let _ = wait.recv();
        });
        is_held.recv().expect("the gate is held");
        ApplyHeld {
            release,
            thread: Some(thread),
        }
    }
}

impl Drop for ApplyHeld {
    fn drop(&mut self) {
        let _ = self.release.send(());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}
