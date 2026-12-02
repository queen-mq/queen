//! What a pop holds in memory while it waits.
//!
//! An `async fn` keeps the state of everything it may ever await inside its
//! own state, by value: a rare, heavy path costs every caller its size for as
//! long as the caller lives. A pop that waits for messages lives for its whole
//! wait, and thousands wait at once: 19,500 waiting pops on each node took a
//! cluster down, at about 42 KB of request state each (2026-12-01). Two rare
//! paths were 12 KB of that and are boxed now: a filtered group's set-up in
//! [`RaftFacade::pop_target`], and the key download behind the auth
//! middleware (`auth.rs`, tested there).
//!
//! These tests keep the pop's state from growing back unnoticed. The sizes
//! are the compiler's, so the limits leave room: adjust them only with the
//! layout in hand (`cargo +nightly rustc --bin queen -- -Zprint-type-sizes`).

use super::*;
use crate::rsm::facade::{Deadline, PopReq, ReqCtx, Rsm, RsmBuildCtx};

static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn open(tag: &str) -> (RaftFacade, std::path::PathBuf) {
    std::env::set_var("QUEEN_RAFT_MAP_BYTES", (256usize << 20).to_string());
    let dir = std::env::temp_dir().join(format!(
        "queen-state-sizes-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let f = RaftFacade::open(&RsmBuildCtx {
        data_dir: dir.display().to_string(),
        notifier: crate::notify::Notifier::new(false),
        disk_high_pct: 99.0,
        disk_low_pct: 98.0,
    })
    .expect("open facade");
    (f, dir)
}

fn ctx() -> ReqCtx {
    ReqCtx::new(
        crate::config::DEFAULT_TENANT,
        Deadline::after(Duration::from_secs(5)),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pop_does_not_carry_a_filtered_groups_set_up() {
    let (f, dir) = open("target");
    let ctx = ctx();
    let options = crate::rsm::facade::PopOptions::default();
    // Created, never polled: only its size is read.
    let target = f.pop_target(&ctx, "q".to_string(), Some("g"), &options);
    let size = std::mem::size_of_val(&target);
    drop(target);
    assert!(
        size <= 1024,
        "pop_target() holds {size} B: it was 9,696 B while the filtered group's set-up \
         (filtered_queue) was awaited in place, and 104 B with that call boxed"
    );
    drop(f);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_pop_holds_less_than_nine_kilobytes_of_its_own() {
    let (f, dir) = open("pop");
    let req = PopReq {
        queue: "q".into(),
        group: None,
        batch: 1,
        auto_ack: false,
        wait: true,
        timeout_ms: 30_000,
        options: Default::default(),
    };
    // The pop as a handler holds it, through the facade's trait. Created,
    // never polled: only its size is read.
    let pop = Rsm::pop_wildcard(&f, ctx(), req);
    let size = std::mem::size_of_val(&*pop);
    drop(pop);
    assert!(
        size <= 9_000,
        "a pop's own state is {size} B: it was 10,320 B with the filtered group's set-up \
         in it, and 7,712 B without"
    );
    drop(f);
    let _ = std::fs::remove_dir_all(dir);
}
