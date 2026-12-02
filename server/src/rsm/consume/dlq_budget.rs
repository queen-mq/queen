//! The dead-letter budget (`QUEEN_DLQ_MAX_BYTES_TOTAL`, default 512 MiB) and
//! the per-queue ceiling (twice `QUEEN_DLQ_MAX_ROWS_PER_QUEUE`), applied as a
//! dead letter is filed. `0` turns either off.
//!
//! A dead letter keeps a full copy of its message's body, in the RAM tables of
//! every node, reloaded at every boot. The per-queue caps
//! (`QUEEN_DLQ_MAX_ROWS_PER_QUEUE`, `QUEEN_DLQ_MAX_BYTES_PER_QUEUE`,
//! `QUEEN_DLQ_MAX_AGE_S`) are applied AFTERWARDS by the maintenance passes,
//! about a thousand deletes a second: consumers that dead-letter faster than
//! that (2026-12-01: 72,000 a second, 1,000-message batches acked `dlq`) grew
//! every node by 1.3 GB in 40 s and killed the leader. So the leader decides
//! here, as it plans the ack, and the entry carries what it decided: every
//! node stores the same rows, and a 2.11 follower applies the entry as a 2.12
//! one does (an ack whose dead letter was not filed is an ordinary ack entry).
//!
//! What a dead letter costs is counted as what it holds in memory: its stored
//! value (body included, [`stored_len`]) plus [`DLQ_ROW_OVERHEAD`] for its key,
//! its position index row and the tables' own nodes. Counting the values
//! alone (2.11) never reached the budget: a small dead letter stores about
//! 100 B and holds about 500.
//!
//! Three outcomes, per dead letter ([`filing`]):
//! - it fits whole: filed whole;
//! - it fits only without its body: filed WITHOUT its body. Its id,
//!   transaction id, partition, offset, retry count and error stay, the error
//!   saying why ([`BODY_NOT_KEPT`]), and a replay of it is refused
//!   ([`body_dropped`]);
//! - not even its bare row fits, or its queue already holds twice
//!   `QUEEN_DLQ_MAX_ROWS_PER_QUEUE` dead letters ([`queue_full`]: up to the cap
//!   the maintenance pass keeps the newest, between one and two caps it is
//!   catching up, past two a storm outruns it), or this node's memory is at
//!   the guard's hard level (where nothing new is kept: a push is refused
//!   there, and a dead letter is stored state like a push, in every node's
//!   memory; an ack cannot be refused, so its dead letter is what gives):
//!   NOT filed. The ack succeeds as
//!   ever (the cursor moves, the lease is released, the answer is the same);
//!   the message stays in the queue's log until its retention. Counted
//!   (`queen_dlq_not_filed_total`) and logged at most every
//!   [`WARN_EVERY_US`].
//!
//! What the dead letters hold, and each queue's count, are the store's own
//! (the dead-letter table's bytes and rows, the queue's `DlqCount`), read
//! again at most once a second, plus what the leader filed since. Timer dead
//! letters (a timer that could not fire) are not budgeted: they are rare, and
//! as small as a timer's message.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;

use super::{mono_us, Engine, SEC_US};
use crate::rsm::effect::Effect;
use crate::rsm::store::integrity::CHECKSUM_LEN;
use crate::rsm::store::keys::Counter;
use crate::rsm::store::{Keyspace, Reads, TypedReads};

/// The end of the error of a dead letter filed without its body.
pub(crate) const BODY_NOT_KEPT: &str =
    " (body not kept: the dead letters held QUEEN_DLQ_MAX_BYTES_TOTAL)";

/// What one dead letter holds in every node's memory beyond its stored value:
/// its key (tenant id, queue name, id: about 70 B, on the heap), the value's
/// shared allocation header, its slot in the dead-letter B-tree, its row in
/// the position index (`DlqByPos`: key, a list of one id, its slot) and the
/// allocator's rounding. Measured with the counting allocator
/// (`a_dead_letter_holds_about_its_row_overhead`, 2026-12-01): 611 B held per
/// small dead letter, 124 of them its value, 487 the rest, before the
/// allocator's own headers and size classes; rounded up to 500.
pub(crate) const DLQ_ROW_OVERHEAD: u64 = 500;

/// The bytes of a stored dead letter's value besides its strings and blobs:
/// version 1, pid 8, offset 8, message-id tag 1, retry count 4, failed-at 8,
/// four length prefixes (group, txn, payload, error) 16, and the checksum
/// (`rows::dlq_encode`, `HeedStore::trailer`).
const DLQ_VALUE_FIXED: u64 = 46 + CHECKSUM_LEN as u64;

/// A "not filed" warning is logged at most this often (µs).
const WARN_EVERY_US: i64 = 10 * SEC_US;

/// Whether a stored dead letter was filed without its body by the budget.
pub(crate) fn body_dropped(payload: &[u8], error: &str) -> bool {
    payload.is_empty() && error.ends_with(BODY_NOT_KEPT)
}

/// The bytes the store will hold for a dead letter's value, checksum included
/// (what [`crate::rsm::store::HeedStore::ram_value_bytes`] counts for it).
pub(crate) fn stored_len(
    has_message_id: bool,
    group: &str,
    txn: &str,
    payload: usize,
    error: usize,
    headers: usize,
) -> u64 {
    let id = if has_message_id { 16 } else { 0 };
    // Headers are stored only when there are some, behind their own length.
    let headers = if headers == 0 { 0 } else { 4 + headers };
    DLQ_VALUE_FIXED + id + (group.len() + txn.len() + payload + error + headers) as u64
}

/// What the budget does with one dead letter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Filing {
    Whole,
    WithoutBody,
    NotFiled,
}

/// One dead letter against the total budget: the dead letters hold `held`
/// bytes, the budget is `max` (0: off), the dead letter costs `whole` with its
/// body and `bare` without it; `droppable`: it has a body the budget may drop
/// (a message id to name it by). Whole when it fits whole, without its body
/// when only that fits, not filed when neither does.
pub(crate) fn filing(held: u64, max: u64, whole: u64, bare: u64, droppable: bool) -> Filing {
    let fits = |cost: u64| max == 0 || held.saturating_add(cost) <= max;
    if fits(whole) {
        Filing::Whole
    } else if droppable && fits(bare) {
        Filing::WithoutBody
    } else {
        Filing::NotFiled
    }
}

/// Whether a queue holding `count` dead letters is past the ceiling a new one
/// is not filed at: twice the row cap `max_rows` (0: no cap, never full).
pub(crate) fn queue_full(count: u64, max_rows: u64) -> bool {
    max_rows > 0 && count >= max_rows.saturating_mul(2)
}

/// Why a dead letter was not filed (the metric's `reason`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotFiled {
    Total,
    Queue,
    Memory,
}

/// A queue's dead letters as the leader counts them.
struct QueueCount {
    /// The store's `DlqCount` at the last read, plus the dead letters the
    /// leader filed since.
    count: u64,
    /// When the store was read ([`mono_us`]).
    read_us: i64,
}

/// The queues that filed a dead letter in the last second: tenant → queue →
/// count. An entry older than a second is read again from the store at its
/// next dead letter, so the sweep drops those (and so the queues back under
/// the cap that stopped filing): the map holds the queues filing now, never
/// every queue that ever did.
#[derive(Default)]
struct Queues {
    map: HashMap<String, HashMap<String, QueueCount>>,
    swept_us: i64,
}

/// The leader's view of what the dead letters hold, and what it dropped.
pub(crate) struct Budget {
    /// The budget in bytes (`Knobs::dlq_max_bytes`); 0: off.
    max: AtomicU64,
    /// `QUEEN_DLQ_MAX_ROWS_PER_QUEUE` (`Knobs::dlq_max_rows_per_queue`); 0:
    /// no per-queue ceiling.
    max_rows: AtomicU64,
    /// What the dead letters held at the last count (values plus rows times
    /// [`DLQ_ROW_OVERHEAD`]), plus what was filed since.
    held: AtomicU64,
    /// When the store last counted them ([`mono_us`]); `i64::MIN`: never.
    counted_us: AtomicI64,
    /// Each queue's count. Taken only to file a dead letter, never on an ack
    /// that files none.
    queues: Mutex<Queues>,
    /// When a "not filed" warning was last logged; `i64::MIN`: never.
    warned_us: AtomicI64,
    /// Dead letters filed without their body.
    pub(crate) not_kept: AtomicU64,
    /// Dead letters not filed: the total budget, the queue's ceiling, the
    /// memory guard's hard level.
    pub(crate) not_filed_total: AtomicU64,
    pub(crate) not_filed_queue: AtomicU64,
    pub(crate) not_filed_memory: AtomicU64,
}

impl Budget {
    pub(crate) fn new(max: u64, max_rows: u64) -> Budget {
        Budget {
            max: AtomicU64::new(max),
            max_rows: AtomicU64::new(max_rows),
            held: AtomicU64::new(0),
            counted_us: AtomicI64::new(i64::MIN),
            queues: Mutex::new(Queues::default()),
            warned_us: AtomicI64::new(i64::MIN),
            not_kept: AtomicU64::new(0),
            not_filed_total: AtomicU64::new(0),
            not_filed_queue: AtomicU64::new(0),
            not_filed_memory: AtomicU64::new(0),
        }
    }

    /// A facade test's budget: the facade builds its engine from the
    /// environment, which every test in the process shares.
    #[cfg(test)]
    pub(crate) fn set_max_for_test(&self, max: u64) {
        self.max.store(max, Ordering::Relaxed);
    }

    /// The first dead letter not filed in a while: one warning, at most every
    /// [`WARN_EVERY_US`].
    fn warn(&self, now: i64, why: NotFiled, tenant: &str, queue: &str) {
        let last = self.warned_us.load(Ordering::Relaxed);
        if now.saturating_sub(last) < WARN_EVERY_US
            || self
                .warned_us
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        match why {
            NotFiled::Total => tracing::warn!(
                target: "rsm",
                tenant,
                queue,
                max_bytes = self.max.load(Ordering::Relaxed),
                not_filed = self.not_filed_total.load(Ordering::Relaxed),
                "a dead letter was NOT filed: the dead letters hold QUEEN_DLQ_MAX_BYTES_TOTAL \
                 of this node's memory; the ack succeeded and the message stays in its queue \
                 until retention. Delete or replay dead letters, or raise \
                 QUEEN_DLQ_MAX_BYTES_TOTAL if every node has the memory"
            ),
            NotFiled::Queue => tracing::warn!(
                target: "rsm",
                tenant,
                queue,
                max_rows = self.max_rows.load(Ordering::Relaxed),
                not_filed = self.not_filed_queue.load(Ordering::Relaxed),
                "a dead letter was NOT filed: its queue holds twice \
                 QUEEN_DLQ_MAX_ROWS_PER_QUEUE dead letters, faster than maintenance trims \
                 them; the ack succeeded and the message stays in its queue until retention. \
                 Fix the consumer that dead-letters everything, or raise \
                 QUEEN_DLQ_MAX_ROWS_PER_QUEUE"
            ),
            NotFiled::Memory => tracing::warn!(
                target: "rsm",
                tenant,
                queue,
                not_filed = self.not_filed_memory.load(Ordering::Relaxed),
                "a dead letter was NOT filed: this node's memory is at the guard's hard \
                 level, where nothing new is kept; the ack succeeded and the message stays \
                 in its queue until retention. Free memory (delete queues, dead letters or \
                 keys) or give the nodes more"
            ),
        }
    }
}

impl Engine {
    /// Apply the dead-letter budget and the per-queue ceiling to the dead
    /// letters `effects` file ([`filing`], [`queue_full`]): each is kept
    /// whole, stripped of its body, or taken out of `effects`. `r` reads the
    /// queues' counts. An ack that files no dead letter returns at once.
    pub(crate) fn budget_dlq<R: Reads + ?Sized>(&self, r: &R, effects: &mut Vec<Effect>) {
        if !effects
            .iter()
            .any(|e| matches!(e, Effect::DlqInsert { .. }))
        {
            return;
        }
        let b = &self.dlq_budget;
        let now = mono_us();
        // At the hard level nothing new is kept, whatever the budgets say
        // (they bound the dead letters, not what else fills the node).
        if self.mem_level() >= crate::memguard::LEVEL_HARD {
            let mut first: Option<(String, String)> = None;
            let mut dropped = 0u64;
            effects.retain(|e| match e {
                Effect::DlqInsert {
                    tenant,
                    queue,
                    payload,
                    message_id,
                    ..
                } => {
                    // The unread placeholder is refused elsewhere, as below.
                    if payload.is_empty() && message_id.is_none() {
                        return true;
                    }
                    dropped += 1;
                    if first.is_none() {
                        first = Some((tenant.clone(), queue.clone()));
                    }
                    false
                }
                _ => true,
            });
            if dropped > 0 {
                b.not_filed_memory.fetch_add(dropped, Ordering::Relaxed);
            }
            if let Some((tenant, queue)) = first {
                b.warn(now, NotFiled::Memory, &tenant, &queue);
            }
            return;
        }
        let max = b.max.load(Ordering::Relaxed);
        let max_rows = b.max_rows.load(Ordering::Relaxed);
        if max == 0 && max_rows == 0 {
            return;
        }
        if max > 0 && now.saturating_sub(b.counted_us.load(Ordering::Relaxed)) >= SEC_US {
            let held = self.store.ram_value_bytes(Keyspace::Dlq).saturating_add(
                self.store
                    .ram_rows(Keyspace::Dlq)
                    .saturating_mul(DLQ_ROW_OVERHEAD),
            );
            b.held.store(held, Ordering::Relaxed);
            b.counted_us.store(now, Ordering::Relaxed);
        }
        let held0 = b.held.load(Ordering::Relaxed);
        let mut added = 0u64;
        let (mut stripped, mut by_total, mut by_queue) = (0u64, 0u64, 0u64);
        let mut first_refused: Option<(NotFiled, String, String)> = None;
        let mut queues = (max_rows > 0).then(|| b.queues.lock().unwrap_or_else(|p| p.into_inner()));
        if let Some(q) = queues.as_deref_mut() {
            if now.saturating_sub(q.swept_us) >= SEC_US {
                q.map.retain(|_, qs| {
                    qs.retain(|_, c| now.saturating_sub(c.read_us) < SEC_US);
                    !qs.is_empty()
                });
                q.swept_us = now;
            }
        }
        effects.retain_mut(|e| {
            let Effect::DlqInsert {
                tenant,
                queue,
                group,
                message_id,
                txn,
                payload,
                error,
                headers,
                ..
            } = e
            else {
                return true;
            };
            // The unread placeholder (`ack::files_unread`) is refused before
            // the budget runs; nothing of it to weigh.
            if payload.is_empty() && message_id.is_none() {
                return true;
            }
            let id = message_id.is_some();
            let whole = stored_len(id, group, txn, payload.len(), error.len(), headers.len())
                + DLQ_ROW_OVERHEAD;
            let bare = stored_len(
                id,
                group,
                txn,
                0,
                error.len() + BODY_NOT_KEPT.len(),
                headers.len(),
            ) + DLQ_ROW_OVERHEAD;
            // A body with no message id is never dropped: nothing would be
            // left to name the message by.
            let droppable = id && !payload.is_empty();
            let verdict = filing(held0.saturating_add(added), max, whole, bare, droppable);
            if verdict == Filing::NotFiled {
                by_total += 1;
                if first_refused.is_none() {
                    first_refused = Some((NotFiled::Total, tenant.clone(), queue.clone()));
                }
                return false;
            }
            if let Some(q) = queues.as_deref_mut() {
                // Looked up by `&str`: a tenant already filing allocates nothing.
                if !q.map.contains_key(tenant.as_str()) {
                    q.map.insert(tenant.clone(), HashMap::new());
                }
                let Some(qs) = q.map.get_mut(tenant.as_str()) else {
                    return true;
                };
                let fresh = qs
                    .get(queue.as_str())
                    .is_some_and(|c| now.saturating_sub(c.read_us) < SEC_US);
                if !fresh {
                    // A counter the store cannot read files the dead letter,
                    // as 2.11 did: an ack is never refused for it.
                    let count = r
                        .queue_counter(tenant, queue, Counter::DlqCount)
                        .map_or(0, |n| n.max(0) as u64);
                    qs.insert(
                        queue.clone(),
                        QueueCount {
                            count,
                            read_us: now,
                        },
                    );
                }
                if let Some(c) = qs.get_mut(queue.as_str()) {
                    if queue_full(c.count, max_rows) {
                        by_queue += 1;
                        if first_refused.is_none() {
                            first_refused = Some((NotFiled::Queue, tenant.clone(), queue.clone()));
                        }
                        return false;
                    }
                    c.count += 1;
                }
            }
            if verdict == Filing::WithoutBody {
                *payload = Vec::new();
                error.push_str(BODY_NOT_KEPT);
                stripped += 1;
                added += bare;
            } else {
                added += whole;
            }
            true
        });
        drop(queues);
        b.held.fetch_add(added, Ordering::Relaxed);
        if stripped > 0 {
            b.not_kept.fetch_add(stripped, Ordering::Relaxed);
        }
        if by_total > 0 {
            b.not_filed_total.fetch_add(by_total, Ordering::Relaxed);
        }
        if by_queue > 0 {
            b.not_filed_queue.fetch_add(by_queue, Ordering::Relaxed);
        }
        if let Some((why, tenant, queue)) = first_refused {
            b.warn(now, why, &tenant, &queue);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dead_letter_is_filed_whole_without_its_body_or_not_at_all() {
        use Filing::*;
        // Fits whole, to the byte.
        assert_eq!(filing(400, 1_000, 600, 300, true), Whole);
        // One byte over whole: without its body while the bare row fits, to
        // the byte.
        assert_eq!(filing(401, 1_000, 600, 300, true), WithoutBody);
        assert_eq!(filing(700, 1_000, 600, 300, true), WithoutBody);
        // Not even the bare row: not filed.
        assert_eq!(filing(701, 1_000, 600, 300, true), NotFiled);
        // A body the budget may not drop (no message id, or none at all):
        // whole or not filed.
        assert_eq!(filing(401, 1_000, 600, 300, false), NotFiled);
        assert_eq!(filing(400, 1_000, 600, 300, false), Whole);
        // A body smaller than the note that replaces it: never stripped to
        // something larger.
        assert_eq!(filing(500, 1_000, 500, 560, true), Whole);
        assert_eq!(filing(501, 1_000, 500, 560, true), NotFiled);
        // Off: everything whole, however much is held.
        assert_eq!(filing(u64::MAX, 0, 1 << 30, 1, true), Whole);
        assert_eq!(filing(u64::MAX, 1, 1, 1, true), NotFiled);
    }

    #[test]
    fn a_queue_is_full_at_twice_its_row_cap() {
        assert!(!queue_full(0, 100_000));
        assert!(!queue_full(199_999, 100_000));
        assert!(queue_full(200_000, 100_000));
        assert!(queue_full(u64::MAX, 100_000));
        assert!(!queue_full(u64::MAX, 0), "0: no cap");
        assert!(queue_full(u64::MAX, u64::MAX), "no overflow");
    }

    /// [`stored_len`] is the stored value's length, byte for byte: what the
    /// store's own count adds for it.
    #[test]
    fn the_stored_length_of_a_dead_letter_is_its_encoded_row_and_checksum() {
        use crate::rsm::store::rows::{dlq_encode, DlqRow};
        for (id, headers, payload) in [
            (Some([1u8; 16]), Vec::new(), b"{\"x\":1}".to_vec()),
            (None, Vec::new(), Vec::new()),
            (Some([2u8; 16]), b"h1=v1".to_vec(), vec![b'p'; 3000]),
        ] {
            let row = DlqRow {
                pid: 7,
                group: "billing".into(),
                offset: 42,
                message_id: id,
                txn: "receipt-000123".into(),
                payload,
                error: "handler failed".into(),
                retry_count: 3,
                failed_at_us: 9,
                headers,
            };
            assert_eq!(
                stored_len(
                    row.message_id.is_some(),
                    &row.group,
                    &row.txn,
                    row.payload.len(),
                    row.error.len(),
                    row.headers.len()
                ),
                (dlq_encode(&row).len() + CHECKSUM_LEN) as u64,
                "{row:?}"
            );
        }
    }

    /// What a dead letter holds in a node's memory beyond its value, measured:
    /// 20,000 small dead letters of one queue written as apply writes them
    /// (the row and its position index), then a durable cycle (a node's dirty
    /// sets are emptied by its checkpoints), with the counting allocator on
    /// this thread. The heap held, per dead letter, less its stored value, is
    /// the overhead; [`DLQ_ROW_OVERHEAD`] must stay near it. The counting
    /// allocator sees the sizes asked for, not the allocator's own headers
    /// and rounding (mimalloc in the broker), which add some more.
    #[test]
    fn a_dead_letter_holds_about_its_row_overhead() {
        use crate::rsm::store::rows::DlqRow;
        use crate::rsm::store::{HeedStore, Store, StoreOpts, TypedWrites, Writes};
        const N: u64 = 20_000;
        let dir = std::env::temp_dir().join(format!(
            "queen-dlq-row-cost-{}-{}",
            std::process::id(),
            crate::util::uuidv7_bytes()[15]
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = HeedStore::open(
            &dir,
            &StoreOpts {
                map_bytes: Some(256 << 20),
                ..Default::default()
            },
        )
        .expect("open");
        // A tenant id is a 36-character UUID.
        let tenant = "6f1c2a9e-4b7d-4e0a-9c3f-2d8b5e7a1c40";
        let (queue, group, error) = ("orders", "billing", "handler failed: timeout");
        let txn = |i: u64| format!("receipt-{i:016}");
        let value = stored_len(true, group, &txn(0), 0, error.len(), 0);
        let ((), held) = crate::test_alloc::held_during(|| {
            let mut w = store.write().expect("write");
            for i in 0..N {
                let row = DlqRow {
                    pid: 1 + i % 64,
                    group: group.into(),
                    offset: (i / 64) as i64,
                    message_id: Some([3; 16]),
                    txn: txn(i),
                    payload: Vec::new(),
                    error: error.into(),
                    retry_count: 0,
                    failed_at_us: 1,
                    headers: Vec::new(),
                };
                w.put_dlq(tenant, queue, &crate::util::uuidv7_bytes(), &row)
                    .expect("put");
            }
            w.durable_commit().expect("durable");
        });
        assert_eq!(store.ram_rows(Keyspace::Dlq), N);
        assert_eq!(store.ram_value_bytes(Keyspace::Dlq), N * value);
        if let Some(held) = held {
            let per = held as f64 / N as f64;
            let overhead = per - value as f64;
            eprintln!(
                "dead letter: {per:.0} B held each, {value} B of it its value, \
                 {overhead:.0} B overhead (DLQ_ROW_OVERHEAD {DLQ_ROW_OVERHEAD})"
            );
            let k = DLQ_ROW_OVERHEAD as f64;
            assert!(
                overhead > k * 0.6 && overhead < k * 1.4,
                "measured {overhead:.0} B, DLQ_ROW_OVERHEAD {DLQ_ROW_OVERHEAD}"
            );
        }
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
