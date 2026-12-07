//! The ephemeral engine's pure logic — EPHEMERAL_QUEUES.md §7.1, the half that
//! needs no HTTP stack.
//!
//! Every test here pins one sentence of the plan, and the sentence is quoted in
//! the doc comment so a later reader can tell an intentional rule from an
//! accident. What is deliberately NOT here is anything that needs a broker
//! process (route shapes, long-poll wake timing, cross-tenant HTTP isolation) —
//! that is `server/tests/ephemeral_semantics.rs`, a later phase.
//!
//! `#[path]` on a non-inline `mod` resolves relative to `src/`, and the module
//! is a child of `src/ephemeral.rs`, so `use super::*` reaches its private
//! items — the mechanism `src/tests_unit/README.md` documents.

use super::*;

const T: &str = "11111111-1111-1111-1111-111111111111";
const OTHER: &str = "22222222-2222-2222-2222-222222222222";

fn engine(k: Knobs) -> Arc<Ephemeral> {
    Ephemeral::new(k, Arc::new(Metrics::new()))
}

fn small() -> Knobs {
    Knobs {
        implicit_idle_ms: 1_000,
        ..Knobs::defaults()
    }
}

fn body(s: &str) -> Box<[u8]> {
    s.as_bytes().to_vec().into_boxed_slice()
}

fn bodies(n: usize) -> Vec<Box<[u8]>> {
    (0..n).map(|i| body(&format!("{{\"n\":{i}}}"))).collect()
}

fn payload_of(d: &Delivered) -> String {
    String::from_utf8(d.payload.to_vec()).unwrap()
}

// ===========================================================================
// §3.1 — message ids
// ===========================================================================

/// "Message id: `e:<owner_epoch_hex>:<partition>:<seq>` — opaque to clients,
/// self-describing to the broker."
#[test]
fn id_round_trips() {
    let id = mint_id(0xdead_beef, "Default", 42);
    assert_eq!(id, "e:deadbeef:Default:42");
    assert_eq!(parse_id(&id), Some((0xdead_beef, "Default", 42)));
}

/// A partition name may contain `:` (the durable engine forbids only control
/// characters), so the parse has to come from BOTH ends. A left-to-right split
/// would truncate `orders:eu` and attribute the ack to the wrong partition —
/// silently, because the truncated name is still a legal name.
#[test]
fn id_parses_a_partition_containing_colons() {
    let id = mint_id(1, "orders:eu:west", 7);
    assert_eq!(parse_id(&id), Some((1, "orders:eu:west", 7)));
}

#[test]
fn id_rejects_foreign_shapes() {
    // Not ours at all (a durable uuid), missing fields, non-hex epoch,
    // non-numeric seq, and an empty partition.
    for bad in [
        "0198b3f0-0000-7000-8000-000000000000",
        "e:1:2",
        "e:zz:p:1",
        "e:1:p:x",
        "e:1::1",
        "",
    ] {
        assert_eq!(parse_id(bad), None, "{bad} must not parse");
    }
}

// ===========================================================================
// §1.6 — budget arithmetic, charge before append with refund on failure
// ===========================================================================

/// "charge-before-append with refund on failure (the `quota.rs` discipline)".
/// A refused charge must leave the counter EXACTLY where it was: a charge that
/// half-applies is how a cell slowly stops accepting with no visible occupancy.
#[test]
fn budget_charges_refuses_and_refunds_exactly() {
    let b = Budget::new(100);
    assert!(b.charge(60));
    assert_eq!(b.used(), 60);
    assert!(!b.charge(50), "60 + 50 crosses the cap of 100");
    assert_eq!(b.used(), 60, "a refused charge changes nothing");
    assert!(b.charge(40), "the boundary itself is admissible");
    assert_eq!(b.used(), 100);
    b.refund(100);
    assert_eq!(b.used(), 0);
}

/// `cap <= 0` is UNLIMITED, and every rung whose limit has not landed carries
/// it — so an unwired rung is inert rather than a denial. Getting this backwards
/// would make every OSS cell refuse its first push against a grant table nobody
/// writes.
#[test]
fn budget_cap_zero_is_unlimited() {
    let b = Budget::new(0);
    assert!(b.charge(i64::MAX / 4));
    assert!(b.charge(i64::MAX / 4));
}

/// A double refund must clamp at zero. A NEGATIVE occupancy is worse than a
/// slightly high one: it grants unlimited room to everyone until the counter
/// climbs back, which is unbounded RAM on a bug that is otherwise cosmetic.
#[test]
fn budget_refund_saturates_at_zero() {
    let b = Budget::new(100);
    assert!(b.charge(10));
    b.refund(10);
    b.refund(10);
    assert_eq!(b.used(), 0);
    assert!(b.charge(100), "the cap is still honoured after the clamp");
}

/// The cell budget is charged by the ENGINE, not only by the leaf counter: a
/// push that lands moves `global_bytes`, and one that is refused leaves it
/// untouched (the refund path of §1.6).
#[test]
fn a_refused_push_refunds_every_rung() {
    // The cell pays the queue's own overhead and each message's: room for
    // the queue, one 10-byte message, and 40 bytes more.
    let e = engine(Knobs {
        global_max_bytes: QUEUE_OVERHEAD + 10 + MSG_OVERHEAD + 40,
        ..small()
    });
    assert!(e
        .push(T, "q", "Default", vec![body("0123456789")], 0)
        .is_ok());
    let after_one = e.global_bytes();
    assert_eq!(after_one, QUEUE_OVERHEAD + 10 + MSG_OVERHEAD);
    // 5 x (7 + overhead) bytes, against the 40 left.
    let r = e.push(T, "q", "Default", bodies(5), 0);
    assert_eq!(r, Err(Refusal::NoRoom));
    assert_eq!(
        e.global_bytes(),
        after_one,
        "the cell budget is back where it was"
    );
    assert_eq!(e.depth(T, "q"), Some((1, 10)), "and so is the queue's");
}

// ===========================================================================
// §1.4 / §1.5 — FIFO, group cursors, fan-out vs competing
// ===========================================================================

/// "FIFO per (queue, partition) within one ownership incarnation."
#[test]
fn ring_is_fifo() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(3), 0).unwrap();
    let got = e.pop(T, "q", None, Some("g"), 10, true, 0);
    let seen: Vec<String> = got.iter().map(payload_of).collect();
    assert_eq!(seen, vec!["{\"n\":0}", "{\"n\":1}", "{\"n\":2}"]);
}

/// "Fan-out = each subscriber pops with its OWN group; every group has its own
/// cursor over the one ring and receives everything."
#[test]
fn every_group_sees_everything() {
    let e = engine(small());
    // The subscribers park FIRST, which is the shape of every fan-out
    // workload this class targets (presence, typing, cache invalidation).
    for g in ["a", "b", "c"] {
        assert!(e.pop(T, "q", None, Some(g), 10, true, 0).is_empty());
    }
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    for g in ["a", "b", "c"] {
        let got = e.pop(T, "q", None, Some(g), 10, true, 0);
        assert_eq!(got.len(), 2, "group {g} must see the whole ring");
    }
    // ONE copy in RAM however many groups read it: three groups that each read
    // two messages must not cost six messages' worth of bytes.
    assert_eq!(
        e.depth(T, "q"),
        Some((0, 0)),
        "reclaimed once every cursor passed"
    );
}

/// "Competing consumers = the same `group`" — two pops of one group take
/// DISJOINT messages, which is what makes a work queue a work queue.
#[test]
fn one_group_competes() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(4), 0).unwrap();
    let a = e.pop(T, "q", None, Some("w"), 2, true, 0);
    let b = e.pop(T, "q", None, Some("w"), 2, true, 0);
    assert_eq!(a.len(), 2);
    assert_eq!(b.len(), 2);
    let mut all: Vec<String> = a.iter().chain(b.iter()).map(payload_of).collect();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 4, "no message may be handed to both pops");
}

/// "or no group at all — the group-less queue-mode, mirroring the durable
/// `__QUEUE_MODE__` sentinel". Observably: two group-less pops compete, and a
/// pop that names the sentinel explicitly lands on the same cursor.
#[test]
fn groupless_pops_share_one_cursor_like_queue_mode() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    let a = e.pop(T, "q", None, None, 1, true, 0);
    let b = e.pop(T, "q", None, Some(QUEUE_MODE), 1, true, 0);
    assert_eq!(payload_of(&a[0]), "{\"n\":0}");
    assert_eq!(
        payload_of(&b[0]),
        "{\"n\":1}",
        "the sentinel IS the group-less cursor"
    );
    assert!(e.pop(T, "q", None, None, 10, true, 0).is_empty());
}

/// A brand-new group starts at the ring's HEAD, not at its tail: the messages
/// still in RAM are the only history that exists (§1.2 — no replay, no
/// subscriptionMode), so a subscriber that arrives while a push is still
/// buffered gets what is buffered for it.
#[test]
fn a_new_group_starts_at_what_is_still_in_ram() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(3), 0).unwrap();
    let late = e.pop(T, "q", None, Some("late"), 10, true, 0);
    assert_eq!(late.len(), 3);
}

/// …and the corollary, which is the rule a fan-out user has to know: a group
/// that has NEVER popped is owed nothing, so a message every existing cursor
/// has passed is reclaimed and a group arriving afterwards does not see it.
/// There is no subscriptionMode here to ask for otherwise, and retaining "for
/// a subscriber who might turn up" has no bound anyone could name.
#[test]
fn a_group_that_arrives_after_the_reclaim_sees_nothing() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(3), 0).unwrap();
    assert_eq!(e.pop(T, "q", None, Some("early"), 10, true, 0).len(), 3);
    assert!(e.pop(T, "q", None, Some("late"), 10, true, 0).is_empty());
}

/// THE PARKING RACE, which is why `known_groups` exists. Two subscribers park
/// on an inbox that has no partition yet; the push creates the ring and wakes
/// both; the faster one takes the message. Without name pre-seeding the slower
/// one would register its cursor only AFTER the reclaim and miss a message for
/// being microseconds late — a fan-out bug with no symptom but a gap.
#[test]
fn a_parked_group_is_seeded_into_a_ring_created_after_it() {
    let e = engine(small());
    // Both park before the queue has any partition at all.
    assert!(e.pop(T, "q", None, Some("fast"), 10, true, 0).is_empty());
    assert!(e.pop(T, "q", None, Some("slow"), 10, true, 0).is_empty());
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    assert_eq!(e.pop(T, "q", None, Some("fast"), 10, true, 0).len(), 1);
    assert_eq!(
        e.pop(T, "q", None, Some("slow"), 10, true, 0).len(),
        1,
        "the slower subscriber must still get it"
    );
}

/// Every engine map key transits `tenant_queue_key` (§7.2), so two tenants may
/// hold the same queue NAME and never see each other's messages.
#[test]
fn two_tenants_may_share_a_queue_name() {
    let e = engine(small());
    e.push(T, "orders", "Default", vec![body("\"mine\"")], 0)
        .unwrap();
    assert!(e.pop(OTHER, "orders", None, None, 10, true, 0).is_empty());
    assert_eq!(e.pop(T, "orders", None, None, 10, true, 0).len(), 1);
}

/// The queue half of the key carries the `eph:` prefix, never the tenant half
/// (M5): the mesh splits the composite on the FIRST `\x1f` and a prefix in the
/// tenant half would not survive the round trip.
#[test]
fn qkey_namespaces_the_queue_half() {
    let k = Ephemeral::qkey(T, "orders");
    assert_eq!(k, format!("{T}\u{1f}eph:orders"));
    let (tenant, queue) = crate::handlers::split_tenant_queue(&k);
    assert_eq!(tenant, T);
    assert_eq!(queue, "eph:orders");
}

// ===========================================================================
// §1.3 — leases, redelivery, attempts, retry exhaustion
// ===========================================================================

/// "undelivered acks redeliver on lease expiry (`leaseSeconds`, default 30) …
/// `failed`/`retry` redeliver with `attempts+1`".
#[test]
fn an_expired_lease_redelivers_with_attempts_incremented() {
    let e = engine(Knobs {
        lease_ms: 1_000,
        ..small()
    });
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    let first = e.pop(T, "q", None, Some("g"), 10, false, 0);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].attempts, 1);
    // Before the deadline the message is nobody else's.
    assert!(e.pop(T, "q", None, Some("g"), 10, false, 500).is_empty());
    // After it, the same message comes back with the count advanced.
    let again = e.pop(T, "q", None, Some("g"), 10, false, 1_001);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].attempts, 2);
    assert_eq!(again[0].id, first[0].id, "redelivery keeps the id");
}

/// "`autoAck=true` → at-most-once. Cursor advances at delivery; no lease
/// bookkeeping at all." A message delivered with autoAck never comes back, so a
/// consumer that dies holding it has lost it — which is the contract.
#[test]
fn auto_ack_leaves_no_lease() {
    let e = engine(Knobs {
        lease_ms: 1_000,
        ..small()
    });
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    assert_eq!(e.pop(T, "q", None, Some("g"), 10, true, 0).len(), 1);
    assert!(e.pop(T, "q", None, Some("g"), 10, true, 10_000).is_empty());
    assert_eq!(
        e.depth(T, "q"),
        Some((0, 0)),
        "and the byte is reclaimed at once"
    );
}

/// A `completed` ack retires the message; a `failed` one puts it back with the
/// attempt spent — and the answer names which of the two happened.
#[test]
fn ack_outcomes_are_acked_and_redelivered() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    let got = e.pop(T, "q", None, Some("g"), 2, false, 0);
    let r = e.ack(
        T,
        "q",
        Some("g"),
        &[
            (got[0].id.clone(), AckStatus::Completed),
            (got[1].id.clone(), AckStatus::Failed),
        ],
        0,
    );
    assert_eq!(r[0].1, AckOutcome::Acked);
    assert_eq!(r[1].1, AckOutcome::Redelivered);
    // The redelivered one comes back IMMEDIATELY (no lease wait) with attempts 2.
    let back = e.pop(T, "q", None, Some("g"), 10, false, 0);
    assert_eq!(back.len(), 1);
    assert_eq!(back[0].attempts, 2);
    assert_eq!(back[0].id, got[1].id);
}

/// "attempts exhausted at `retryLimit` (default 5) → dropped and counted".
/// The closed outcome vocabulary has ONE terminal answer, so the exhausting ack
/// answers `acked` and `eph_dropped_retry` is where the drop is visible.
#[test]
fn retry_limit_exhaustion_drops_and_counts() {
    let e = engine(Knobs {
        retry_limit: 2,
        ..small()
    });
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    // attempt 1 -> nack, attempt 2 -> nack (now at the limit), attempt 3 -> gone
    let a = e.pop(T, "q", None, Some("g"), 1, false, 0);
    assert_eq!(a[0].attempts, 1);
    assert_eq!(
        e.ack(
            T,
            "q",
            Some("g"),
            &[(a[0].id.clone(), AckStatus::Failed)],
            0
        )[0]
        .1,
        AckOutcome::Redelivered
    );
    let b = e.pop(T, "q", None, Some("g"), 1, false, 0);
    assert_eq!(b[0].attempts, 2);
    let last = e.ack(
        T,
        "q",
        Some("g"),
        &[(b[0].id.clone(), AckStatus::Failed)],
        0,
    );
    assert_eq!(
        last[0].1,
        AckOutcome::Acked,
        "terminal: the message is retired"
    );
    assert!(e.pop(T, "q", None, Some("g"), 10, false, 0).is_empty());
    assert_eq!(e.metrics.eph_dropped_retry.load(Ordering::Relaxed), 1);
}

/// Exhaustion is PER GROUP: on a fan-out ring one group giving up must not take
/// the message away from another group that is still owed it.
#[test]
fn exhaustion_is_per_group() {
    let e = engine(Knobs {
        retry_limit: 1,
        ..small()
    });
    // Both groups are subscribers of this fan-out queue before the push.
    assert!(e.pop(T, "q", None, Some("a"), 1, false, 0).is_empty());
    assert!(e.pop(T, "q", None, Some("b"), 1, false, 0).is_empty());
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    let a = e.pop(T, "q", None, Some("a"), 1, false, 0);
    e.ack(
        T,
        "q",
        Some("a"),
        &[(a[0].id.clone(), AckStatus::Failed)],
        0,
    );
    assert!(
        e.pop(T, "q", None, Some("a"), 10, false, 0).is_empty(),
        "a gave up"
    );
    assert_eq!(
        e.pop(T, "q", None, Some("b"), 10, false, 0).len(),
        1,
        "b is still owed it"
    );
}

/// "An ack whose epoch is not the current owner's returns `stale`, never an
/// error — the fencing that survives restarts and ownership moves."
#[test]
fn a_foreign_epoch_answers_stale_and_ours_without_a_lease_answers_unknown() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    let got = e.pop(T, "q", None, Some("g"), 1, false, 0);
    // Same shape, another incarnation.
    let foreign = mint_id(e.epoch() ^ 0xffff_ffff, "Default", 0);
    let r = e.ack(
        T,
        "q",
        Some("g"),
        &[
            (foreign, AckStatus::Completed),
            (got[0].id.clone(), AckStatus::Completed),
            (got[0].id.clone(), AckStatus::Completed),
            ("not-an-eph-id".to_string(), AckStatus::Completed),
        ],
        0,
    );
    assert_eq!(r[0].1, AckOutcome::Stale);
    assert_eq!(r[1].1, AckOutcome::Acked);
    assert_eq!(
        r[2].1,
        AckOutcome::Unknown,
        "the lease was already released"
    );
    assert_eq!(r[3].1, AckOutcome::Unknown);
}

/// An ack that arrives for a queue that no longer exists still distinguishes
/// "your broker restarted" from "you are too late" — which is the whole reason
/// the epoch is in the id.
#[test]
fn acking_an_unknown_queue_still_reports_the_epoch_verdict() {
    let e = engine(small());
    let mine = mint_id(e.epoch(), "Default", 0);
    let theirs = mint_id(e.epoch().wrapping_add(1), "Default", 0);
    let r = e.ack(
        T,
        "gone",
        None,
        &[(mine, AckStatus::Completed), (theirs, AckStatus::Completed)],
        0,
    );
    assert_eq!(r[0].1, AckOutcome::Unknown);
    assert_eq!(r[1].1, AckOutcome::Stale);
}

// ===========================================================================
// §1.6 — bounds, both policies, and the cursor skip
// ===========================================================================

/// "policy `reject` (429 `queue_full` …)". A full queue under `reject` refuses
/// the arrival and keeps what it has — the opposite of `dropOldest`, and the
/// distinction is the whole knob.
#[test]
fn policy_reject_refuses_and_keeps_the_backlog() {
    let e = engine(small());
    e.set_config(
        T,
        "q",
        QueueOptions {
            max_length: Some(2),
            ..Default::default()
        },
        true,
    );
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    assert_eq!(
        e.push(T, "q", "Default", bodies(1), 0),
        Err(Refusal::QueueFull)
    );
    let got = e.pop(T, "q", None, None, 10, true, 0);
    assert_eq!(got.len(), 2);
    assert_eq!(payload_of(&got[0]), "{\"n\":0}", "the OLDEST survived");
}

/// "or `dropOldest` (feed semantics; `eph_dropped_bounds` counted)". The same
/// overflow keeps the NEWEST and counts what it threw away.
#[test]
fn policy_drop_oldest_evicts_the_head_and_counts_it() {
    let e = engine(small());
    e.set_config(
        T,
        "q",
        QueueOptions {
            max_length: Some(2),
            policy: Some(Policy::DropOldest),
            ..Default::default()
        },
        true,
    );
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    e.push(T, "q", "Default", vec![body("\"newest\"")], 0)
        .unwrap();
    let got = e.pop(T, "q", None, None, 10, true, 0);
    assert_eq!(got.len(), 2);
    assert_eq!(
        payload_of(&got[0]),
        "{\"n\":1}",
        "n:0 was dropped from the head"
    );
    assert_eq!(payload_of(&got[1]), "\"newest\"");
    assert_eq!(e.metrics.eph_dropped_bounds.load(Ordering::Relaxed), 1);
}

/// "a group parked below an evicted range skips forward and the skip is counted
/// per group" (§3.2). For a fan-out consumer this is the difference between
/// "slow" and "lost data", so it must never be silent.
#[test]
fn an_evicted_range_advances_the_cursor_and_counts_the_skip() {
    let e = engine(small());
    e.set_config(
        T,
        "q",
        QueueOptions {
            max_length: Some(2),
            policy: Some(Policy::DropOldest),
            ..Default::default()
        },
        true,
    );
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    // Register the group at the head WITHOUT consuming, then overflow under it.
    assert_eq!(e.pop(T, "q", None, Some("slow"), 0, true, 0).len(), 0);
    e.pop(T, "q", Some("Default"), Some("slow"), 1, true, 0);
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    assert!(
        e.skipped(T, "q", "Default", "slow") >= 1,
        "the skip must be counted"
    );
}

// ===========================================================================
// §1.7 — ttl and windowBuffer
// ===========================================================================

/// "`ttlSeconds`: head-drop of messages older than the limit, enforced lazily on
/// push/pop plus the sweeper backstop; `eph_dropped_ttl` counted."
#[test]
fn ttl_head_drops_on_the_next_touch() {
    let e = engine(small());
    e.set_config(
        T,
        "q",
        QueueOptions {
            ttl_ms: Some(1_000),
            ..Default::default()
        },
        true,
    );
    e.push(T, "q", "Default", bodies(2), 0).unwrap();
    // Still young.
    assert_eq!(e.pop(T, "q", None, Some("g"), 10, true, 500).len(), 2);
    e.push(T, "q", "Default", bodies(2), 2_000).unwrap();
    // The two pushed at t=2000 are young; nothing from t=0 survives, and the
    // ones already consumed were reclaimed rather than counted as ttl drops.
    let got = e.pop(T, "q", None, Some("g2"), 10, true, 2_500);
    assert_eq!(got.len(), 2);
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    let dropped_before = e.metrics.eph_dropped_ttl.load(Ordering::Relaxed);
    e.pop(T, "q", None, Some("g3"), 10, true, 10_000);
    assert!(
        e.metrics.eph_dropped_ttl.load(Ordering::Relaxed) > dropped_before,
        "an unconsumed message past its ttl must be dropped AND counted"
    );
}

/// The ttl drop reclaims the bytes it drops — an age limit that freed nothing
/// would bound the queue's length and not its memory, which is the resource.
#[test]
fn ttl_returns_the_bytes_to_every_budget() {
    let e = engine(small());
    e.set_config(
        T,
        "q",
        QueueOptions {
            ttl_ms: Some(1_000),
            ..Default::default()
        },
        true,
    );
    e.push(T, "q", "Default", bodies(4), 0).unwrap();
    assert!(e.global_bytes() > 0);
    // Any touch past the deadline runs the drop.
    e.pop(T, "q", Some("Default"), Some("g"), 1, true, 5_000);
    assert_eq!(
        e.global_bytes(),
        QUEUE_OVERHEAD,
        "only the queue itself is left"
    );
    assert_eq!(e.depth(T, "q"), Some((0, 0)));
}

/// "`windowBuffer {ms, count}`: a waiting pop returns when `count` messages are
/// ready or `ms` elapsed since the first, bounded by the pop's own `timeout`."
#[test]
fn window_buffer_decision() {
    let w = Window { ms: 50, count: 4 };
    // Nothing in hand keeps waiting — an empty early return would turn the long
    // poll back into a poll loop.
    assert!(!window_ready(0, 10, 1_000, w));
    // Under both thresholds: keep fattening.
    assert!(!window_ready(2, 10, 10, w));
    // Either threshold alone releases it.
    assert!(window_ready(4, 10, 0, w));
    assert!(window_ready(1, 10, 50, w));
    // A FULL batch always returns: the window fattens a batch, never caps one.
    assert!(window_ready(10, 10, 0, w));
    // Window off ⇒ the first message returns immediately (durable behaviour).
    assert!(window_ready(1, 10, 0, Window::OFF));
    // A count-only window ignores time, and a time-only window ignores count.
    assert!(!window_ready(1, 10, 10_000, Window { ms: 0, count: 3 }));
    assert!(window_ready(1, 10, 10_000, Window { ms: 5, count: 0 }));
}

// ===========================================================================
// §1.1 / §3.2 — implicit queues and the backstop
// ===========================================================================

/// "Implicit: created by the first `push`/`pop` that names it … garbage-
/// collected after `QUEEN_EPHEMERAL_IMPLICIT_IDLE_S` of being empty and
/// unpolled." A DECLARED queue is never collected: its configuration is durable
/// and its emptiness is normal.
#[test]
fn implicit_queues_are_collected_and_declared_ones_are_not() {
    let e = engine(small()); // implicit_idle_ms = 1000
    e.push(T, "implicit", "Default", bodies(1), 0).unwrap();
    e.pop(T, "implicit", None, None, 10, true, 0);
    e.set_config(T, "declared", QueueOptions::default(), true);
    assert_eq!(e.queue_count(), 2);

    // Too soon: the queue is empty but was touched at t=0.
    let s = e.sweep(500);
    assert_eq!(s.gc_queues, 0);
    // Past the idle window.
    let s = e.sweep(5_000);
    assert_eq!(s.gc_queues, 1);
    assert_eq!(e.queue_count(), 1);
    assert!(
        e.depth(T, "declared").is_some(),
        "the declared config survives"
    );
}

/// THE ABA HAZARD the seq base exists to close. An implicit queue is collected
/// while the process lives, so the epoch alone does not fence its ids: a client
/// flushing an ack it buffered before the collection would name `…:Default:0`,
/// which a ring restarting at 0 has just handed to somebody else — and a
/// `completed` would retire a message nobody processed. Silent loss, not the
/// duplication-or-loss §1.4 declares legal.
#[test]
fn a_recreated_ring_never_reuses_the_ids_of_the_one_it_replaced() {
    let e = engine(small());
    e.push(T, "inbox", "Default", bodies(1), 0).unwrap();
    let old = e.pop(T, "inbox", None, Some("g"), 1, true, 0);
    let old_id = old[0].id.clone();
    assert_eq!(
        e.sweep(5_000).gc_queues,
        1,
        "the emptied inbox is collected"
    );

    e.push(T, "inbox", "Default", bodies(1), 6_000).unwrap();
    let new = e.pop(T, "inbox", None, Some("g"), 1, false, 6_000);
    assert_ne!(new[0].id, old_id, "the recreated ring must mint a fresh id");
    // …and the stale ack lands on nothing rather than on the new message.
    let r = e.ack(
        T,
        "inbox",
        Some("g"),
        &[(old_id, AckStatus::Completed)],
        6_000,
    );
    assert_eq!(r[0].1, AckOutcome::Unknown);
    assert_eq!(
        e.pop(T, "inbox", None, Some("g"), 1, false, 40_000).len(),
        1,
        "the new message is still outstanding, not retired by the stale ack"
    );
}

/// A queue that still HOLDS something is never collected, however idle — the
/// contents are the reason it exists, and dropping them here would be a loss
/// that no bound and no policy asked for.
#[test]
fn a_non_empty_implicit_queue_survives_the_gc() {
    let e = engine(small());
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    assert_eq!(e.sweep(10_000).gc_queues, 0);
    assert_eq!(e.queue_count(), 1);
}

/// The backstop does on an UNTOUCHED ring what every touch does on a busy one:
/// expire the lease and hand the message back.
#[test]
fn the_backstop_expires_leases_nobody_touched() {
    let e = engine(Knobs {
        lease_ms: 1_000,
        ..small()
    });
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    e.pop(T, "q", None, Some("g"), 1, false, 0);
    let s = e.sweep(2_000);
    assert_eq!(s.redelivered, 1);
    assert_eq!(e.pop(T, "q", None, Some("g"), 10, false, 2_000).len(), 1);
}

/// The sweep reports the nearest lease deadline so the sweeper can ring
/// `hint_in_ms` for it instead of waiting out its own cadence (§3.2).
#[test]
fn the_backstop_reports_the_next_expiry() {
    let e = engine(Knobs {
        lease_ms: 5_000,
        ..small()
    });
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    e.pop(T, "q", None, Some("g"), 1, false, 1_000);
    assert_eq!(e.sweep(1_100).next_expiry_ms, Some(6_000));
}

// ===========================================================================
// Config clamping
// ===========================================================================

/// `configure` may not raise a queue above the broker's own knob: an operator
/// who lowers `QUEEN_EPHEMERAL_QUEUE_MAX_BYTES` under queues declared when it
/// was higher must actually get the lower number. This is why 030_ephemeral.sql
/// validates nothing — the clamp has to live here or the two authorities drift.
#[test]
fn options_are_clamped_against_the_knobs() {
    let k = Knobs {
        queue_max_bytes: 1_000,
        queue_max_length: 10,
        ..Knobs::defaults()
    };
    let c = QueueOptions {
        max_bytes: Some(i64::MAX),
        max_length: Some(1_000_000),
        ttl_ms: Some(-5),
        ..Default::default()
    }
    .apply(QueueConfig::from_knobs(&k), &k);
    assert_eq!(c.max_bytes, 1_000);
    assert_eq!(c.max_length, 10);
    assert_eq!(
        c.ttl_ms, 0,
        "a negative ttl is no ttl, never a drop-everything"
    );
}

// ===========================================================================
// §3.7 across raft nodes — placement and hand-over
// ===========================================================================

fn ids(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

/// "Every node computes the same owners from the same view": the pick must not
/// depend on the order the members arrive in, and must spread partitions.
#[test]
fn hrw_pick_ignores_member_order_and_spreads_partitions() {
    let a = ids(&["1", "2", "3"]);
    let b = ids(&["3", "1", "2"]);
    let mut per = HashMap::new();
    for i in 0..300 {
        let key = rendezvous_key(T, &format!("q{i}"), "Default");
        let x = hrw_pick(&key, &a).unwrap();
        assert_eq!(Some(x), hrw_pick(&key, &b));
        *per.entry(x.to_string()).or_insert(0) += 1;
    }
    for n in ["1", "2", "3"] {
        assert!(per[n] > 60, "node {n} owns {} of 300", per[n]);
    }
}

/// Removing a node moves ONLY the partitions it owned: everything else keeps
/// its owner, so a node leaving costs hand-overs for its share and no more.
#[test]
fn removing_a_node_moves_only_its_partitions() {
    let all = ids(&["1", "2", "3"]);
    let two = ids(&["1", "3"]);
    for i in 0..300 {
        let key = rendezvous_key(T, &format!("q{i}"), "p");
        let before = hrw_pick(&key, &all).unwrap();
        let after = hrw_pick(&key, &two).unwrap();
        if before != "2" {
            assert_eq!(before, after);
        }
    }
}

fn placement(me: &str, nodes: &[&str]) -> Placement {
    Placement {
        me: me.to_string(),
        nodes: ids(nodes),
        addrs: nodes
            .iter()
            .filter(|n| **n != me)
            .map(|n| (n.to_string(), format!("http://node-{n}")))
            .collect(),
    }
}

/// Option 2: a ring that moves takes its consumers' positions with it. A group
/// that consumed two messages resumes at the third; a leased, unacked message
/// is redelivered first; a group the old owner never saw reads everything.
#[test]
fn a_handed_over_ring_resumes_every_group_where_it_was() {
    let a = engine(small());
    let b = engine(small());
    a.push(T, "q", "Default", bodies(5), 0).unwrap();
    // g2 first: a group created after g1 had consumed would start past what
    // every existing group had consumed (the ring trims it).
    let leased = a.pop(T, "q", None, Some("g2"), 1, false, 0);
    assert_eq!(payload_of(&leased[0]), "{\"n\":0}");
    assert_eq!(a.pop(T, "q", None, Some("g1"), 2, true, 0).len(), 2);

    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    assert_eq!(a.reap_foreign(), 1);
    assert_eq!(
        a.global_bytes(),
        QUEUE_OVERHEAD,
        "the detached ring is refunded here; the queue itself stays"
    );
    let out = a.take_outbox();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].owner, "B");

    let ring = out.into_iter().next().unwrap().ring;
    assert_eq!(b.adopt(ring, 1).unwrap(), 5);
    // A group the old owner never saw reads everything still held.
    assert_eq!(b.pop(T, "q", None, Some("g3"), 10, true, 1).len(), 5);
    let g1: Vec<String> = b
        .pop(T, "q", None, Some("g1"), 10, true, 1)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(g1, ["{\"n\":2}", "{\"n\":3}", "{\"n\":4}"]);
    let g2 = b.pop(T, "q", None, Some("g2"), 10, true, 1);
    assert_eq!(
        payload_of(&g2[0]),
        "{\"n\":0}",
        "the leased message comes back first"
    );
    assert_eq!(g2[0].attempts, 2);
    assert_eq!(g2.len(), 5);
}

/// A ring that already took pushes while the nodes disagreed gets the handed
/// over messages AFTER its own: reordered, never lost (§1.4).
#[test]
fn a_hand_over_into_a_busy_ring_appends() {
    let a = engine(small());
    let b = engine(small());
    a.push(T, "q", "Default", bodies(2), 0).unwrap();
    b.push(T, "q", "Default", vec![body("{\"n\":100}")], 0)
        .unwrap();
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let ring = a.take_outbox().into_iter().next().unwrap().ring;
    b.adopt(ring, 1).unwrap();
    let got: Vec<String> = b
        .pop(T, "q", None, None, 10, true, 1)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(got, ["{\"n\":100}", "{\"n\":0}", "{\"n\":1}"]);
}

/// Jepsen W20 eph-restart (2026-11-16, and in every campaign since 11-14): in
/// a rolling restart the new owner takes a push before the old owner's ring
/// lands. Its ring knows only the group that pops there first, which takes the
/// message; the ring must keep it until the other group's cursor (on its way
/// in the old ring) has it, or that group never gets it.
#[test]
fn a_message_one_group_took_while_the_ring_moved_still_reaches_the_other() {
    let a = engine(small());
    let b = engine(small());
    // Both groups read the partition on A from the start (the Jepsen setup).
    for g in ["gl", "gc"] {
        assert!(a
            .pop(T, "q", Some("Default"), Some(g), 1, true, 0)
            .is_empty());
    }
    a.push(T, "q", "Default", bodies(2), 0).unwrap();
    assert_eq!(
        a.pop(T, "q", Some("Default"), Some("gl"), 1, true, 0).len(),
        1
    );
    assert_eq!(
        a.pop(T, "q", Some("Default"), Some("gc"), 1, true, 0).len(),
        1
    );
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let ring = a.take_outbox().into_iter().next().unwrap().ring;
    assert_eq!(ring.msgs.len(), 1, "both groups took n:0 on A; n:1 travels");

    // B heard A is leaving: its new rings wait for the old owner's ring.
    b.unsettle(10_000);
    b.push(T, "q", "Default", vec![body("{\"n\":100}")], 1)
        .unwrap();
    let gc_first = b.pop(T, "q", Some("Default"), Some("gc"), 10, true, 1);
    assert_eq!(
        gc_first.iter().map(payload_of).collect::<Vec<_>>(),
        ["{\"n\":100}"]
    );

    b.adopt(ring, 2).unwrap();
    let gl: Vec<String> = b
        .pop(T, "q", Some("Default"), Some("gl"), 10, true, 2)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(
        gl,
        ["{\"n\":100}", "{\"n\":1}"],
        "gl gets the push gc took on B"
    );
    let gc: Vec<String> = b
        .pop(T, "q", Some("Default"), Some("gc"), 10, true, 2)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(gc, ["{\"n\":1}"], "gc gets n:1, and n:100 not twice");
}

/// Jepsen W20 (every fault, every campaign since 11-14): a ring that lands in
/// one that already took pushes must not hand a group again what it took on
/// the old owner. A commitOnDelivery group got such messages twice; a leased,
/// unacked one still comes back, as before.
#[test]
fn a_group_does_not_get_again_what_it_took_before_the_ring_moved() {
    let a = engine(small());
    let b = engine(small());
    for g in ["gl", "gc"] {
        assert!(a
            .pop(T, "q", Some("Default"), Some(g), 1, true, 0)
            .is_empty());
    }
    a.push(T, "q", "Default", bodies(4), 0).unwrap();
    let gl_on_a = a.pop(T, "q", Some("Default"), Some("gl"), 1, false, 0);
    assert_eq!(
        payload_of(&gl_on_a[0]),
        "{\"n\":0}",
        "gl holds n:0, unacked"
    );
    let gc_on_a = a.pop(T, "q", Some("Default"), Some("gc"), 2, true, 0);
    assert_eq!(gc_on_a.len(), 2);
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let ring = a.take_outbox().into_iter().next().unwrap().ring;
    assert_eq!(ring.msgs.len(), 4);

    // B took a push nobody read yet: the ring that lands is appended.
    b.push(T, "q", "Default", vec![body("{\"n\":100}")], 1)
        .unwrap();
    b.adopt(ring, 2).unwrap();
    let gc: Vec<String> = b
        .pop(T, "q", Some("Default"), Some("gc"), 10, true, 2)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(
        gc,
        ["{\"n\":100}", "{\"n\":2}", "{\"n\":3}"],
        "n:0 and n:1 not twice"
    );
    let gl = b.pop(T, "q", Some("Default"), Some("gl"), 10, true, 2);
    let gl_payloads: Vec<String> = gl.iter().map(payload_of).collect();
    assert_eq!(
        gl_payloads,
        [
            "{\"n\":0}",
            "{\"n\":100}",
            "{\"n\":1}",
            "{\"n\":2}",
            "{\"n\":3}"
        ],
        "the unacked n:0 first, then the rest once"
    );
    assert_eq!(gl[0].attempts, 2, "n:0 is a redelivery");
}

/// A ring that moves on before a group caught up (a rolling restart: A, then
/// B) still does not hand it again what it took on A: the ranges move with it.
#[test]
fn a_ring_that_moves_twice_still_skips_what_a_group_took_first() {
    let (a, b, c) = (engine(small()), engine(small()), engine(small()));
    // gl reads nothing yet, so A keeps the messages gc took for it.
    for g in ["gl", "gc"] {
        assert!(a
            .pop(T, "q", Some("Default"), Some(g), 1, true, 0)
            .is_empty());
    }
    a.push(T, "q", "Default", bodies(3), 0).unwrap();
    assert_eq!(
        a.pop(T, "q", Some("Default"), Some("gc"), 2, true, 0).len(),
        2
    );
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let first = a.take_outbox().into_iter().next().unwrap().ring;

    b.push(T, "q", "Default", vec![body("{\"n\":100}")], 1)
        .unwrap();
    b.adopt(first, 1).unwrap();
    b.set_placement(Some(placement("B", &["B", "C"])));
    b.set_leaving();
    b.reap_foreign();
    let second = b.take_outbox().into_iter().next().unwrap().ring;
    let gc_out = second.groups.iter().find(|g| g.name == "gc").unwrap();
    assert_eq!(gc_out.skip, vec![(1, 3)], "n:0 and n:1, after n:100");

    c.adopt(second, 2).unwrap();
    let gc: Vec<String> = c
        .pop(T, "q", Some("Default"), Some("gc"), 10, true, 2)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(gc, ["{\"n\":100}", "{\"n\":2}"]);
    let gl: Vec<String> = c
        .pop(T, "q", Some("Default"), Some("gl"), 10, true, 2)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(gl, ["{\"n\":100}", "{\"n\":0}", "{\"n\":1}", "{\"n\":2}"]);
}

/// A partition this node owns stays local; one it does not is detached for
/// its owner the first time it is routed.
#[test]
fn routing_a_foreign_partition_detaches_it_for_the_owner() {
    let a = engine(small());
    a.push(T, "q", "Default", bodies(3), 0).unwrap();
    assert_eq!(a.route(T, "q", "Default"), Route::Local);
    a.set_placement(Some(placement("A", &["B"])));
    match a.route(T, "q", "Default") {
        Route::Remote { server_id, .. } => assert_eq!(server_id, "B"),
        Route::Local => panic!("B is the only candidate"),
    }
    let mine = a.take_handover(T, "q", Some("Default"));
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0].ring.msgs.len(), 3);
    assert!(a.take_outbox().is_empty());
}

fn members(
    view_age_ms: u64,
    acks: &[(u64, Option<u64>)],
) -> crate::rsm::replicator::ClusterMembers {
    use crate::rsm::replicator::{ClusterMembers, MemberSeen, MembersView};
    ClusterMembers {
        node_id: 1,
        leader: Some(1),
        term: 2,
        view: Some(MembersView {
            leader: 1,
            term: 2,
            members: acks
                .iter()
                .map(|(id, ack)| MemberSeen {
                    id: *id,
                    voter: true,
                    http: format!("127.0.0.1:{}", 6630 + id),
                    raft: String::new(),
                    last_ack_ms: *ack,
                    matched: None,
                    kinds: None,
                    held: None,
                })
                .collect(),
            hold_floor: None,
        }),
        view_age: Some(std::time::Duration::from_millis(view_age_ms)),
    }
}

/// The Kafka facade's rule: down past the ttl, back only within half of it,
/// nothing judged on a stale view, and alone means every partition is local.
#[test]
fn the_member_judge_has_hysteresis_and_ignores_stale_views() {
    let mut j = MemberJudge::new(4_000);
    let p = j
        .judge(&members(
            0,
            &[(1, Some(0)), (2, Some(100)), (3, Some(5_000))],
        ))
        .unwrap()
        .unwrap();
    assert_eq!(p.nodes, ids(&["1", "2"]));
    assert_eq!(p.addrs["2"], "http://127.0.0.1:6632");
    assert_eq!(j.down_ids(), ids(&["3"]));
    // Heard again at 3 s: inside the ttl, but it was down — not yet.
    let p = j
        .judge(&members(
            0,
            &[(1, Some(0)), (2, Some(100)), (3, Some(3_000))],
        ))
        .unwrap()
        .unwrap();
    assert_eq!(p.nodes, ids(&["1", "2"]));
    let p = j
        .judge(&members(
            0,
            &[(1, Some(0)), (2, Some(100)), (3, Some(1_000))],
        ))
        .unwrap()
        .unwrap();
    assert_eq!(p.nodes, ids(&["1", "2", "3"]));
    // A view older than half the ttl decides nothing.
    assert!(j.judge(&members(2_500, &[(1, Some(0))])).is_none());
    // Alone: no placement at all, the single-node path.
    assert_eq!(j.judge(&members(0, &[(1, Some(0))])), Some(None));
}

/// A member the leader has no figure for is not live until it has been heard
/// from — a partition placed on it would be handed over into the void — and
/// one already judged keeps its judgement while the figure is missing (a
/// leader that has just taken office).
#[test]
fn a_member_never_heard_from_takes_no_partition() {
    let mut j = MemberJudge::new(4_000);
    assert_eq!(
        j.judge(&members(0, &[(1, Some(0)), (2, None)])),
        Some(None),
        "never heard from: not live"
    );
    let p = j
        .judge(&members(0, &[(1, Some(0)), (2, Some(100))]))
        .unwrap()
        .unwrap();
    assert_eq!(p.nodes, ids(&["1", "2"]));
    let p = j
        .judge(&members(0, &[(1, Some(0)), (2, None)]))
        .unwrap()
        .unwrap();
    assert_eq!(p.nodes, ids(&["1", "2"]), "judged live: stays live");
}

/// Raft liveness is not enough: a restarted node answers raft before its
/// HTTP listener is up. A peer takes partitions only once its listener
/// answered, at the address the view names; until then it is named for a
/// probe, and alone means every partition is local.
#[test]
fn a_peer_takes_partitions_once_its_listener_answers() {
    let a = engine(small());
    let view = placement("1", &["1", "2", "3"]);
    let (p, probe) = a.admit(view.clone(), 0);
    assert_eq!(p, None, "nobody answered yet: alone");
    assert_eq!(
        probe,
        vec![
            ("2".to_string(), "http://node-2".to_string()),
            ("3".to_string(), "http://node-3".to_string())
        ]
    );

    assert!(a.start_probe("2"));
    assert!(!a.start_probe("2"), "one probe in flight per peer");
    assert!(a.probe_done("2", "http://node-2", Probe::Ready(Some(7))));
    assert!(a.start_probe("2"), "the probe is over");
    assert!(!a.probe_done("3", "http://node-3", Probe::NotReady));
    let (p, probe) = a.admit(view.clone(), 0);
    let p = p.unwrap();
    assert_eq!(p.nodes, ids(&["1", "2"]));
    assert_eq!(p.addrs.len(), 1);
    assert_eq!(probe, vec![("3".to_string(), "http://node-3".to_string())]);

    // A peer that answered at another address is probed at the new one.
    let mut moved = view.clone();
    moved.addrs.insert("2".into(), "http://node-2b".into());
    let (p, probe) = a.admit(moved, 0);
    assert_eq!(p, None);
    assert!(probe.contains(&("2".to_string(), "http://node-2b".to_string())));

    // Judged down (or leaving): it is probed again before it takes anything.
    a.forget_ready("2");
    assert_eq!(a.admit(view, 0).0, None);
}

/// A leaving notice keeps a live member out until it lapses, raft judges the
/// member down, or — when the notice named its incarnation — another
/// incarnation answers the probe: the restarted node is back without waiting
/// out the notice. The incarnation that left answering keeps it out.
#[test]
fn a_leaving_notice_ends_when_another_incarnation_answers() {
    let a = engine(small());
    let view = placement("1", &["1", "2", "3"]);
    assert!(a.probe_done("2", "http://node-2", Probe::Ready(Some(7))));
    assert!(a.probe_done("3", "http://node-3", Probe::Ready(None)));
    assert_eq!(
        a.admit(view.clone(), 0).0.unwrap().nodes,
        ids(&["1", "2", "3"])
    );

    a.exclude_peer("2", 30_000, Some(7));
    a.exclude_peer("3", 30_000, None);
    let (p, probe) = a.admit(view.clone(), 1);
    assert_eq!(p, None, "both leaving: every partition is local");
    assert_eq!(
        probe,
        vec![("2".to_string(), "http://node-2".to_string())],
        "only a notice that named its incarnation can end early"
    );
    assert!(!a.probe_done("2", "http://node-2", Probe::Ready(Some(7))));
    assert!(!a.probe_done("2", "http://node-2", Probe::Ready(None)));
    assert!(!a.probe_done("3", "http://node-3", Probe::Ready(Some(9))));
    assert!(a.excluded_peers(1).contains("2"));
    assert!(a.probe_done("2", "http://node-2", Probe::Ready(Some(8))));
    assert!(!a.excluded_peers(1).contains("2"));
    assert_eq!(a.admit(view.clone(), 1).0.unwrap().nodes, ids(&["1", "2"]));

    // A notice that lapsed lets the member back once its listener answers.
    let (_, probe) = a.admit(view.clone(), 30_001);
    assert!(probe.contains(&("3".to_string(), "http://node-3".to_string())));
    assert!(a.probe_done("3", "http://node-3", Probe::Ready(None)));
    assert_eq!(
        a.admit(view, 30_001).0.unwrap().nodes,
        ids(&["1", "2", "3"])
    );
}

/// A hand-over waiting for a peer that dropped out is the partition's again
/// wherever the placement now puts it: this node adopts it back — cursors and
/// all — when it is the owner again, and a leaving node, which owns nothing,
/// never does.
#[test]
fn a_hand_over_whose_partition_came_back_is_adopted_here() {
    let a = engine(small());
    a.push(T, "q", "Default", bodies(3), 0).unwrap();
    assert_eq!(a.pop(T, "q", None, Some("g"), 1, true, 0).len(), 1);
    a.set_placement(Some(placement("A", &["B"])));
    assert_eq!(a.reap_foreign(), 1);
    let h = a.take_outbox().pop().unwrap();
    assert_eq!(
        a.destination(T, "q", "Default", 0),
        Dest::Peer("B".to_string(), "http://node-B".to_string())
    );
    // B dropped out while the hand-over waited.
    a.set_placement(None);
    assert_eq!(a.destination(T, "q", "Default", 0), Dest::Here);
    assert!(a.take_back(h, 1));
    let got: Vec<String> = a
        .pop(T, "q", None, Some("g"), 10, true, 1)
        .iter()
        .map(payload_of)
        .collect();
    assert_eq!(
        got,
        ["{\"n\":1}", "{\"n\":2}"],
        "the group resumes where it was"
    );

    let b = engine(small());
    b.set_placement(Some(placement("A", &["A", "B"])));
    b.set_leaving();
    assert!(
        matches!(b.destination(T, "q", "anything", 0), Dest::Peer(..)),
        "a leaving node is never the owner"
    );
    b.set_placement(None);
    assert_eq!(
        b.destination(T, "q", "anything", 0),
        Dest::Nobody,
        "and with nobody else left, nobody is"
    );
}

/// A peer that said it is leaving takes no hand-over, even before the
/// placement catches up (a node that is leaving never re-judges): the next
/// owner does, and when every peer is leaving — a whole cluster stopping —
/// nobody does, at once, instead of after the drain's whole bound.
#[test]
fn a_hand_over_skips_the_peers_that_are_leaving() {
    let a = engine(small());
    a.set_placement(Some(placement("A", &["A", "B", "C"])));
    a.set_leaving();
    let first = match a.destination(T, "q", "p", 0) {
        Dest::Peer(id, _) => id,
        other => panic!("{other:?}"),
    };
    a.exclude_peer(&first, 30_000, None);
    let second = match a.destination(T, "q", "p", 1) {
        Dest::Peer(id, _) => id,
        other => panic!("{other:?}"),
    };
    assert_ne!(first, second);
    a.exclude_peer(&second, 30_000, None);
    assert_eq!(a.destination(T, "q", "p", 2), Dest::Nobody);
    // Notices lapse: the peers are candidates again.
    assert!(matches!(a.destination(T, "q", "p", 30_001), Dest::Peer(..)));

    // A 503 `leaving` (no incarnation) never erases the one a notice named.
    a.exclude_peer("B", 40_000, Some(7));
    a.exclude_peer("B", 35_000, None);
    assert!(!a.probe_done("B", "http://node-B", Probe::Ready(Some(7))));
    assert!(a.probe_done("B", "http://node-B", Probe::Ready(Some(8))));
}

/// Hand-overs that could not land go back in the queue, and the count of
/// rings on their way is what a drain waits on.
#[test]
fn a_requeued_hand_over_ships_again_and_in_flight_rings_are_counted() {
    let a = engine(small());
    a.push(T, "q", "Default", bodies(2), 0).unwrap();
    a.set_placement(Some(placement("A", &["B"])));
    a.reap_foreign();
    let out = a.take_outbox();
    assert_eq!(out.len(), 1);
    a.shipping_started(out.len());
    assert_eq!(a.shipping(), 1);
    a.requeue(out);
    a.shipping_done(1);
    assert_eq!(a.shipping(), 0);
    a.shipping_done(5);
    assert_eq!(a.shipping(), 0, "never below zero");
    assert_eq!(a.take_handover(T, "q", Some("Default")).len(), 1);
}

// ===========================================================================
// Bounded inboxes (broker hardening, 2026-10-30)
// ===========================================================================

/// An implicit queue nobody touched for `QUEEN_EPHEMERAL_IMPLICIT_TTL_S` goes
/// even with messages in it, and gives every byte back, its own included.
#[test]
fn an_idle_implicit_queue_past_its_ttl_goes_with_its_messages() {
    let e = engine(small());
    e.implicit_ttl_ms.store(5_000, Ordering::Relaxed);
    e.push(T, "q", "Default", bodies(3), 0).unwrap();
    assert_eq!(e.sweep(4_000).gc_queues, 0, "not idle long enough yet");
    let s = e.sweep(6_000);
    assert_eq!((s.gc_queues, s.gc_dropped), (1, 3));
    assert_eq!(e.queue_count(), 0);
    assert_eq!(e.global_bytes(), 0);
}

/// `QUEEN_EPHEMERAL_MAX_QUEUES`: a new queue past the cap is refused, an
/// existing one keeps working.
#[test]
fn the_queue_count_is_capped() {
    let e = engine(small());
    e.max_queues.store(2, Ordering::Relaxed);
    e.push(T, "a", "Default", bodies(1), 0).unwrap();
    e.push(T, "b", "Default", bodies(1), 0).unwrap();
    assert_eq!(
        e.push(T, "c", "Default", bodies(1), 0),
        Err(Refusal::TooManyQueues)
    );
    assert!(e.push(T, "a", "Default", bodies(1), 0).is_ok());
}

/// Group names come from clients: a ring keeps at most `RING_GROUPS_CAP`
/// cursors, and the backstop frees the slots of idle ones.
#[test]
fn groups_are_capped_per_ring_and_idle_ones_expire() {
    let e = engine(small()); // implicit_idle_ms = 1000
    for i in 0..RING_GROUPS_CAP {
        e.pop(T, "q", Some("Default"), Some(&format!("g{i}")), 1, true, 0);
    }
    e.push(T, "q", "Default", bodies(1), 0).unwrap();
    assert!(
        e.pop(T, "q", Some("Default"), Some("late"), 1, true, 0)
            .is_empty(),
        "past the cap a new group is served nothing"
    );
    assert_eq!(
        e.pop(T, "q", Some("Default"), Some("g0"), 1, true, 0).len(),
        1
    );
    let s = e.sweep(5_000);
    assert_eq!(s.gc_groups, RING_GROUPS_CAP as u64);
    assert_eq!(
        e.pop(T, "q", Some("Default"), Some("late"), 1, true, 5_000)
            .len(),
        1,
        "an expired group's slot is free again, and the message is still there"
    );
}

/// Prod 2026-12-04, `gate.reply.channel-go`: every pod pops its own partition
/// with its own group name, so the queue's name list filled with pods long
/// gone. A new pod's first pop created its ring with a cursor for each of
/// them, at the cap, and the pod's own group was served nothing from its own
/// partition until those cursors expired as idle (300 s in prod). A group that
/// pops takes the place of a cursor its group never used.
#[test]
fn a_new_partition_serves_its_own_group_after_the_queue_saw_256_others() {
    let e = engine(small());
    for i in 0..KNOWN_GROUPS_CAP {
        let pod = format!("pod{i}");
        e.pop(T, "inbox", Some(&pod), Some(&pod), 1, true, 0);
    }
    assert!(e
        .pop(T, "inbox", Some("new"), Some("new"), 64, true, 10)
        .is_empty());
    e.push(T, "inbox", "new", vec![body("\"reply\"")], 20)
        .unwrap();
    assert_eq!(
        e.pop(T, "inbox", Some("new"), Some("new"), 64, true, 30)
            .len(),
        1,
        "the reply reaches its pod on the next look, not after the idle window"
    );
}

/// The same prod case, second half: a cursor pre-filled for a group that left
/// long ago holds every message behind it until it expires. A name unseen for
/// `QUEEN_EPHEMERAL_IMPLICIT_IDLE_S` is not pre-filled, so the read of the one
/// live group frees the message at once.
#[test]
fn a_group_unseen_for_the_idle_window_is_not_pre_filled() {
    let e = engine(small()); // implicit_idle_ms = 1000
    assert!(e
        .pop(T, "inbox", Some("old"), Some("gone"), 1, true, 0)
        .is_empty());
    assert!(e
        .pop(T, "inbox", Some("new"), Some("pod"), 1, true, 5_000)
        .is_empty());
    e.push(T, "inbox", "new", vec![body("\"reply\"")], 5_001)
        .unwrap();
    assert_eq!(
        e.pop(T, "inbox", Some("new"), Some("pod"), 1, true, 5_002)
            .len(),
        1
    );
    assert_eq!(
        e.depth(T, "inbox"),
        Some((0, 0)),
        "read by the only live group: freed at once"
    );
}

/// The parking race on a queue whose name list is full of groups that left:
/// both subscribers' names must still be remembered, or the ring the push
/// creates has no cursor for the slower one and it misses the message. A full
/// list makes room by forgetting the names unseen for the idle window.
#[test]
fn a_list_full_of_departed_names_still_remembers_new_subscribers() {
    let e = engine(small()); // implicit_idle_ms = 1000
    for i in 0..KNOWN_GROUPS_CAP {
        e.pop(T, "q", Some("old"), Some(&format!("g{i}")), 1, true, 0);
    }
    // 5 s later none of them has popped again. Two subscribers park before
    // the partition they wait on exists.
    for g in ["fast", "slow"] {
        assert!(e.pop(T, "q", None, Some(g), 10, true, 5_000).is_empty());
    }
    e.push(T, "q", "Default", bodies(1), 5_001).unwrap();
    assert_eq!(e.pop(T, "q", None, Some("fast"), 10, true, 5_002).len(), 1);
    assert_eq!(
        e.pop(T, "q", None, Some("slow"), 10, true, 5_002).len(),
        1,
        "the slower subscriber must still get it"
    );
}

/// A ring that moves carries every cursor, each marked with whether its group
/// read the ring and when the group last popped the queue on the old owner.
/// Until 2026-12-07 every cursor travelled as a reader and every name landed
/// as just seen (prod 2026-12-03: seven minutes after a broker restart a node
/// again pre-filled 256 names of pods long gone).
#[test]
fn a_moving_ring_marks_each_cursor_with_whether_its_group_read_it() {
    let a = engine(small());
    // "gone" read another partition: its name is known, so the ring the push
    // below creates is born with a cursor for it.
    assert!(a
        .pop(T, "q", Some("other"), Some("gone"), 1, true, 0)
        .is_empty());
    a.push(T, "q", "Default", bodies(2), 0).unwrap();
    assert_eq!(
        a.pop(T, "q", Some("Default"), Some("pod"), 1, true, 300)
            .len(),
        1
    );
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let out = a.take_outbox();
    let moved = out
        .iter()
        .find(|h| h.ring.partition == "Default")
        .expect("the ring with messages is handed over");
    let marks: Vec<(&str, bool, Option<i64>)> = moved
        .ring
        .groups
        .iter()
        .map(|g| (g.name.as_str(), g.pre_filled, g.seen_ms))
        .collect();
    assert_eq!(marks, [("gone", true, Some(0)), ("pod", false, Some(300))]);
}

/// The parking race across a move: two subscribers wait on the queue before
/// the partition exists, the push creates it with a pre-filled place for each,
/// and the partition moves to another node before either looked. The slower
/// one must still get the message there.
#[test]
fn a_parked_subscribers_place_moves_with_a_partition_it_has_not_read() {
    let a = engine(small());
    let b = engine(small());
    for g in ["fast", "slow"] {
        assert!(a.pop(T, "q", None, Some(g), 10, true, 0).is_empty());
    }
    a.push(T, "q", "Default", bodies(1), 0).unwrap();
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let ring = a.take_outbox().into_iter().next().unwrap().ring;
    b.adopt(ring, 1).unwrap();
    assert_eq!(
        b.pop(T, "q", Some("Default"), Some("fast"), 10, true, 2)
            .len(),
        1
    );
    assert_eq!(
        b.pop(T, "q", Some("Default"), Some("slow"), 10, true, 2)
            .len(),
        1,
        "the slower subscriber must still get it"
    );
}

/// A partition that moves while full of pre-filled places keeps them as
/// pre-filled on its new owner: a group that pops it there still takes the
/// place of one, instead of being served nothing until they expire.
#[test]
fn a_moved_ring_full_of_pre_filled_places_still_serves_a_new_group() {
    let a = engine(small());
    let b = engine(small());
    for i in 0..KNOWN_GROUPS_CAP {
        let pod = format!("pod{i}");
        a.pop(T, "inbox", Some(&pod), Some(&pod), 1, true, 0);
    }
    a.push(T, "inbox", "new", vec![body("\"reply\"")], 10)
        .unwrap();
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let ring = a
        .take_outbox()
        .into_iter()
        .find(|h| h.ring.partition == "new")
        .expect("the ring with the reply moves")
        .ring;
    b.adopt(ring, 20).unwrap();
    assert_eq!(
        b.pop(T, "inbox", Some("new"), Some("new-pod"), 64, true, 30)
            .len(),
        1,
        "the reply reaches the group that pops, not after the idle window"
    );
}

/// A group gone for the idle window does not come back to life because a
/// partition holding a pre-filled place for it moves: the new owner keeps
/// neither the place nor the name, so the one live group's read frees the
/// message at once there.
#[test]
fn a_group_gone_for_the_idle_window_does_not_come_back_with_a_moving_partition() {
    let a = engine(small()); // implicit_idle_ms = 1000
    let b = engine(small());
    assert!(a
        .pop(T, "q", Some("other"), Some("gone"), 1, true, 0)
        .is_empty());
    a.push(T, "q", "Default", bodies(2), 0).unwrap();
    assert_eq!(
        a.pop(T, "q", Some("Default"), Some("pod"), 1, true, 4_500)
            .len(),
        1
    );
    a.set_placement(Some(placement("A", &["A", "B"])));
    a.set_leaving();
    a.reap_foreign();
    let ring = a
        .take_outbox()
        .into_iter()
        .find(|h| h.ring.partition == "Default")
        .expect("the ring with messages moves")
        .ring;
    b.adopt(ring, 5_000).unwrap();
    assert_eq!(
        b.pop(T, "q", Some("Default"), Some("pod"), 10, true, 5_000)
            .len(),
        1,
        "pod resumes where it was"
    );
    assert_eq!(
        b.depth(T, "q"),
        Some((0, 0)),
        "nothing holds what the one live group read"
    );
    let q = b.lookup(T, "q", false).expect("the queue exists on B");
    let known = q.known_groups.lock().unwrap();
    assert!(known.contains_key("pod"));
    assert!(
        !known.contains_key("gone"),
        "a name gone for the idle window stays gone"
    );
}

/// Empty idle rings inside a queue that stays busy are collected: a queue
/// that rotates partition names must not keep one ring per name.
#[test]
fn idle_empty_rings_go_inside_a_live_queue() {
    let e = engine(small());
    for i in 0..10 {
        e.push(T, "q", &format!("p{i}"), bodies(1), 0).unwrap();
    }
    assert_eq!(e.pop(T, "q", None, Some("g"), 100, true, 0).len(), 10);
    e.push(T, "q", "live", bodies(1), 4_000).unwrap();
    let s = e.sweep(5_000);
    assert_eq!(s.gc_rings, 10);
    assert_eq!(e.queue_count(), 1);
    assert_eq!(e.pop(T, "q", None, Some("g"), 10, true, 5_000).len(), 1);
}

/// `QUEEN_EPHEMERAL_POP_MAX_BYTES`: an answer stops at its byte budget, an
/// answer with nothing yet still takes one message, and nothing is skipped.
#[test]
fn a_pop_answer_stops_at_its_byte_budget_but_always_takes_one() {
    let e = engine(small());
    e.push(T, "q", "Default", vec![body("0123456789"); 5], 0)
        .unwrap();
    let got = e.pop_bounded(T, "q", None, Some("g"), 10, true, 0, 25, true);
    assert_eq!(got.len(), 2, "two 10-byte messages fit in 25 bytes");
    let got = e.pop_bounded(T, "q", None, Some("g"), 10, true, 0, 5, true);
    assert_eq!(got.len(), 1, "the first message goes whatever its size");
    let got = e.pop_bounded(T, "q", None, Some("g"), 10, true, 0, 5, false);
    assert!(got.is_empty(), "a later window leg does not take one over");
    assert_eq!(
        e.pop(T, "q", None, Some("g"), 10, true, 0).len(),
        2,
        "the messages left behind were not skipped"
    );
}
