//! The group a namespace moves to restarts in the middle of the move.

use super::*;

/// Group `g` of `dir`, which the test restarts while the move goes on.
struct Restarted {
    dir: PathBuf,
    g: usize,
    now: tokio::sync::RwLock<Option<Arc<RaftFacade>>>,
}

impl Restarted {
    /// Open it, with the checkpoint in its production form: the dedup rows
    /// without their ids, which the boot reads back from the queue logs.
    fn open(dir: &Path, g: usize) -> Arc<RaftFacade> {
        use crate::rsm::facade::real::TEST_TXNS_WITHOUT_HASHES;
        TEST_TXNS_WITHOUT_HASHES.with(|c| c.set(Some(true)));
        let f = open_group(dir, g, 50, &|_| {});
        TEST_TXNS_WITHOUT_HASHES.with(|c| c.set(None));
        f
    }

    async fn moving(&self, ctx: ReqCtx, req: MoveReq) -> Result<MoveOut, RsmError> {
        let now = self.now.read().await;
        now.as_ref().expect("open").moving(ctx, req).await
    }

    async fn restart(&self) {
        let mut now = self.now.write().await;
        close(vec![now.take().expect("open")]).await;
        let f = Restarted::open(&self.dir, self.g);
        reaches_version_10(self.g, &f).await;
        *now = Some(f);
    }

    /// How many dedup rows it holds without their ids.
    async fn without_ids(&self) -> usize {
        let now = self.now.read().await;
        let store = now.as_ref().expect("open").store_for_test();
        let rows = store.txns_without_hashes().expect("the rows");
        rows.iter().map(|(_, rows)| rows.len()).sum()
    }
}

/// A message pushed while its namespace is copied reaches the target as rows
/// first, and as a message in the pass after. The target restarts between the
/// two: its checkpoint left the ids to the message, which its queue log does
/// not have. Pushed again after the move, the message is a duplicate, in a
/// partition the copy knew and in a new one. Until 2026-12-25 it was stored a
/// second time (Jepsen `mv-txnmix-restart`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_restarted_mid_move_still_knows_what_was_pushed() {
    use std::sync::atomic::AtomicU32;
    const ORDERS: &str = "billing.orders";
    let dir = scratch("restarted-target");
    let (g0, g1, g2) = (
        open_group(&dir, 0, 50, &|_| {}),
        Restarted::open(&dir, 1),
        open_group(&dir, 2, 50, &|_| {}),
    );
    for (g, f) in [&g0, &g1, &g2].into_iter().enumerate() {
        reaches_version_10(g, f).await;
    }
    configure_q(&*g0, ORDERS, json!({})).await;
    push_frames(&*g0, ORDERS, "p0", 3).await;
    let target = Arc::new(Restarted {
        dir: dir.clone(),
        g: 1,
        now: tokio::sync::RwLock::new(Some(g1)),
    });

    // The first pass of what changed: messages 3 and 4 are pushed once its
    // messages were copied, and before its rows are read. Whatever the driver
    // asks the source next, the target restarts first.
    let late = json!([item(ORDERS, "p0", 3), item(ORDERS, "p1", 4)]);
    let calls = Arc::new(AtomicU32::new(0));
    let blank = Arc::new(AtomicU32::new(0));
    let source = {
        let (late, target, calls, blank) =
            (late.clone(), target.clone(), calls.clone(), blank.clone());
        through(&g0, move |g, cx, req| {
            let changes = matches!(req, MoveReq::Changes { .. });
            let (late, target) = (late.clone(), target.clone());
            let (calls, blank) = (calls.clone(), blank.clone());
            Box::pin(async move {
                match calls.load(Ordering::SeqCst) {
                    0 if changes => {
                        calls.store(1, Ordering::SeqCst);
                        let out = push(&*g, late).await.expect("a push");
                        assert!(out.iter().all(|m| m["status"] == "queued"), "{out:?}");
                    }
                    1 => {
                        calls.store(2, Ordering::SeqCst);
                        target.restart().await;
                        blank.store(target.without_ids().await as u32, Ordering::SeqCst);
                    }
                    _ => {}
                }
                g.moving(cx, req).await
            })
        })
    };
    let reached = {
        let target = target.clone();
        through(&g2, move |_, cx, req| {
            let target = target.clone();
            Box::pin(async move { target.moving(cx, req).await })
        })
    };
    let groups = MoveGroups {
        source,
        target: reached,
        home: g0.clone(),
    };
    mover::run(
        &groups,
        spec("m-restart", "billing", 0, 1),
        MoveOptions::default(),
        &|_p| {},
    )
    .await
    .unwrap_or_else(|e| panic!("move: {} {}", e.code, e.message));
    assert_eq!(calls.load(Ordering::SeqCst), 2, "it restarted mid-move");
    assert_eq!(
        blank.load(Ordering::SeqCst),
        2,
        "the two messages' rows came before them"
    );
    assert_eq!(target.without_ids().await, 0, "the messages filled them");
    drop(groups);

    let g1 = target.now.write().await.take().expect("open");
    let again = push(&*g1, late).await.expect("a push");
    let known: Vec<_> = again
        .iter()
        .map(|m| (m["status"].as_str(), m["offset"].as_u64()))
        .collect();
    let duplicate = |offset| (Some("duplicate"), Some(offset));
    assert_eq!(known, vec![duplicate(3), duplicate(0)], "{again:?}");
    close(vec![g0, g1, g2]).await;
    let _ = std::fs::remove_dir_all(&dir);
}
