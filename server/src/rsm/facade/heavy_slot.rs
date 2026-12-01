//! A heavy-read slot only while reading (2.12).
//!
//! The 32 slots ([`crate::memguard::heavy_reads`]) used to be held around the
//! whole handler: a feed or a fetch kept one while it WAITED for data (up to
//! 30 s), so 32 waiting calls made every other large read answer `503 busy`.
//! Now a feed and a fetch hold a slot around each read only:
//!
//! - the HTTP edge still takes one on arrival (a request that gets none
//!   answers `503 busy`, as before) and hands it to the call's first read
//!   ([`scoped`]), which gives it back when the read is done;
//! - a later read (after a wake) takes one again ([`for_read`]); one that
//!   gets none keeps waiting for its deadline and answers what it has;
//! - an in-process caller (the Kafka facade) takes one for each read too.
//!
//! The data-path reads (feed, fetch, the Kafka facade's and the S3 sink's
//! fetches) take their slots from a pool of their own ([`data_reads`],
//! `QUEEN_DATA_READS_MAX`), not from the 32 heavy-read slots of the console
//! pages: slow console pages cannot stall consumers, and consumers cannot
//! stall the console.

use std::cell::Cell;
use std::future::Future;

use tokio::sync::OwnedSemaphorePermit;

/// A slot for one read. Dropped when the read is done.
pub struct Slot {
    _slot: OwnedSemaphorePermit,
    /// The request's turn among the heavy reads of a node under memory
    /// pressure ([`crate::memguard::pressure_reads`]): it ends with the first
    /// read, as the slot does, not with the wait for data that follows.
    _turn: Option<OwnedSemaphorePermit>,
}

tokio::task_local! {
    /// The slot the HTTP edge took for this request, until its first read.
    static FIRST: Cell<Option<Slot>>;
}

/// Run `f` (the handler) with `slot`, and the request's `turn` under memory
/// pressure if it took one, waiting for its first read.
pub async fn scoped<F: Future>(
    slot: OwnedSemaphorePermit,
    turn: Option<OwnedSemaphorePermit>,
    f: F,
) -> F::Output {
    let first = Slot {
        _slot: slot,
        _turn: turn,
    };
    FIRST.scope(Cell::new(Some(first)), f).await
}

/// `QUEEN_DATA_READS_MAX` (default 64): data-path reads (feed, fetch, Kafka
/// and S3 fetches) running at once on this node; more wait up to
/// [`crate::memguard::HEAVY_READ_WAIT`]. A pool apart from the console's
/// heavy reads (`QUEEN_HEAVY_READS_MAX`). The bytes they answer are bounded by
/// the answers budget, not by this count.
pub fn data_reads_max() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("QUEEN_DATA_READS_MAX")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(64)
    })
}

/// The node's data-read slots ([`data_reads_max`]).
pub fn data_reads() -> &'static std::sync::Arc<tokio::sync::Semaphore> {
    static S: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>> =
        std::sync::OnceLock::new();
    S.get_or_init(|| std::sync::Arc::new(tokio::sync::Semaphore::new(data_reads_max())))
}

/// A slot for one read: the request's own for its first read, else one
/// waited for up to [`crate::memguard::HEAVY_READ_WAIT`]. `None`: every slot
/// stayed busy.
pub async fn for_read() -> Option<Slot> {
    if let Ok(Some(first)) = FIRST.try_with(|c| c.take()) {
        return Some(first);
    }
    tokio::time::timeout(
        crate::memguard::HEAVY_READ_WAIT,
        data_reads().clone().acquire_owned(),
    )
    .await
    .ok()
    .and_then(|r| r.ok())
    .map(|slot| Slot {
        _slot: slot,
        _turn: None,
    })
}

/// The refusal of a first read that got no slot, for a caller without the
/// HTTP edge's own `503 busy` (the in-process ones).
pub fn busy() -> super::RsmError {
    crate::memguard::note_refused_busy();
    super::RsmError::Overloaded {
        retry_after_s: crate::memguard::retry_after_s(),
    }
}
