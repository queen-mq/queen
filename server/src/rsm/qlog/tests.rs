//! The tests of `rsm/qlog/` (Phase A, `ALICE_PGLESS_NEWARCH.md` §3/§5).
//!
//! - the record codec on its own: what it encodes, what it refuses, and that a
//!   damaged byte is always caught — with and without the txn envelope;
//! - the `.qidx`: its two checksums, the staleness tie, the binary search and
//!   the five answers a probe can give;
//! - the writer: append → locate → read, `scan_from` ordering, roll → seal →
//!   reopen, `.qidx` rebuild-by-scan, unlink-dead;
//! - the crash contract: N records across ≥2 files, a torn tail dropped, the
//!   fsync'd records all readable, the index matching — for several tail shapes.
//!
//! Every test writes into a temporary directory of its own and removes it, and
//! every fixture is a few kilobytes.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

use super::{record, Fsync, Loc, QLog, QLogOptions, RecordInput, ScanEntry, TxnInput};

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// A directory that removes itself, named after its test.
struct TmpDir(PathBuf);

impl TmpDir {
    fn new(tag: &str) -> TmpDir {
        use std::sync::atomic::{AtomicU64, Ordering};
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "queen-rsm-qlog-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("temp dir");
        TmpDir(p)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TmpDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `count * 16` deterministic hash bytes.
fn hashes(seed: u64, count: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(count as usize * record::HASH_LEN);
    for i in 0..count as u64 {
        out.extend_from_slice(&(seed ^ (i.wrapping_mul(0x9E37_79B9_7F4A_7C15))).to_le_bytes());
        out.extend_from_slice(&(seed.wrapping_add(i)).to_le_bytes());
    }
    out
}

/// `len` deterministic payload bytes.
fn payload(seed: u64, len: usize) -> Vec<u8> {
    (0..len).map(|i| (seed as u8) ^ (i as u8)).collect()
}

/// Append a single one-message record and return where it landed.
fn append_one(q: &mut QLog, seq: u64, pid: u64, base: u64, created: i64) -> Loc {
    let h = hashes(seq, 1);
    let p = payload(seq, 96);
    let locs = q
        .append_group(&[RecordInput {
            seq,
            pid,
            base_offset: base,
            count: 1,
            created_at_us: created,
            txn: None,
            hashes: &h,
            payload: &p,
        }])
        .expect("append");
    locs[0]
}

// ---------------------------------------------------------------------------
// Record codec
// ---------------------------------------------------------------------------

#[test]
fn codec_roundtrip_no_txn() {
    let h = hashes(7, 3);
    let p = payload(7, 200);
    let mut buf = Vec::new();
    let n = record::encode_into(&mut buf, 42, 9, 1000, 3, 1_700_000_000_000, None, &h, &p)
        .expect("encode");
    assert_eq!(n, buf.len());
    assert_eq!(n, record::encoded_len(3, 0, p.len()));

    let rr = record::decode(&buf).expect("decode");
    assert_eq!(rr.header.seq, 42);
    assert_eq!(rr.header.pid, 9);
    assert_eq!(rr.header.base_offset, 1000);
    assert_eq!(rr.header.count, 3);
    assert_eq!(rr.header.created_at_us, 1_700_000_000_000);
    assert_eq!(rr.header.end_offset(), 1003);
    assert_eq!(rr.header.txn_kind, record::TXN_NONE);
    assert!(rr.txn.is_none());
    assert_eq!(rr.hashes, &h[..]);
    assert_eq!(rr.payload, &p[..]);
}

#[test]
fn codec_roundtrip_with_txn() {
    let h = hashes(3, 2);
    let p = payload(3, 50);
    let parts: [u64; 3] = [11, 22, 33];
    let gtid: u128 = 0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210;
    let mut buf = Vec::new();
    let n = record::encode_into(&mut buf, 5, 4, 8, 2, -12345, Some((gtid, &parts)), &h, &p)
        .expect("encode");
    assert_eq!(n, buf.len());
    assert_eq!(n, record::encoded_len(2, parts.len(), p.len()));

    let rr = record::decode(&buf).expect("decode");
    assert_eq!(rr.header.txn_kind, record::TXN_CROSS_QUEUE);
    let txn = rr.txn.expect("txn present");
    assert_eq!(txn.gtid, gtid);
    assert_eq!(txn.n(), 3);
    assert_eq!(txn.participants(), vec![11, 22, 33]);
    assert_eq!(rr.header.created_at_us, -12345);
    assert_eq!(rr.hashes, &h[..]);
    assert_eq!(rr.payload, &p[..]);
}

#[test]
fn codec_roundtrip_zero_count_empty_payload() {
    let mut buf = Vec::new();
    let n = record::encode_into(&mut buf, 1, 1, 0, 0, 0, None, &[], &[]).expect("encode");
    assert_eq!(n, record::FIXED_PREFIX); // minimal record
    let rr = record::decode(&buf).expect("decode");
    assert_eq!(rr.header.count, 0);
    assert!(rr.hashes.is_empty());
    assert!(rr.payload.is_empty());
    assert_eq!(rr.header.end_offset(), 0);
}

#[test]
fn codec_rejects_hash_stride_on_write() {
    let mut buf = Vec::new();
    // count says 2 (32 hash bytes) but only 16 given.
    let err = record::encode_into(&mut buf, 1, 1, 0, 2, 0, None, &hashes(1, 1), &[]).unwrap_err();
    assert!(matches!(
        err,
        record::RecordError::HashStride {
            count: 2,
            hashes: 16
        }
    ));
    assert!(buf.is_empty(), "nothing is written on a rejected encode");
}

#[test]
fn codec_parse_header_bounds_are_anti_oom() {
    // A believable prefix, then tamper the len field. parse_header must refuse
    // an impossible or oversized length BEFORE anything is allocated.
    let h = hashes(1, 1);
    let p = payload(1, 32);
    let mut buf = Vec::new();
    record::encode_into(&mut buf, 1, 1, 0, 1, 0, None, &h, &p).expect("encode");

    // len below the fixed body.
    let mut low = buf.clone();
    low[0..4].copy_from_slice(&1u32.to_le_bytes());
    assert!(matches!(
        record::parse_header(&low),
        Err(record::RecordError::BadLength(1))
    ));

    // len above the cap.
    let mut high = buf.clone();
    high[0..4].copy_from_slice(&(record::MAX_RECORD_BODY + 1).to_le_bytes());
    assert!(matches!(
        record::parse_header(&high),
        Err(record::RecordError::BadLength(_))
    ));

    // A buffer shorter than the fixed prefix is Truncated, not a panic.
    assert!(matches!(
        record::parse_header(&buf[..10]),
        Err(record::RecordError::Truncated { .. })
    ));
}

#[test]
fn codec_checksum_catches_every_flip() {
    let h = hashes(9, 2);
    let p = payload(9, 64);
    let parts: [u64; 1] = [77];
    let mut base = Vec::new();
    record::encode_into(&mut base, 100, 3, 500, 2, 999, Some((5, &parts)), &h, &p).expect("encode");

    // Flip one byte at every checksum-covered position (everything after the
    // checksum field, offset 12): each must be caught as a checksum failure,
    // because the checksum covers the whole rest of the record.
    for at in record::UNCHECKED_PREFIX..base.len() {
        let mut bad = base.clone();
        bad[at] ^= 0x01;
        match record::decode(&bad) {
            Err(record::RecordError::Checksum { .. }) => {}
            other => panic!("flip at {at} not caught: {other:?}"),
        }
    }
}

#[test]
fn codec_rejects_unknown_txn_kind() {
    // A record with a valid checksum but a txn_kind this build does not know is
    // refused, never interpreted.
    let mut buf = Vec::new();
    record::encode_into(&mut buf, 1, 1, 0, 1, 0, None, &hashes(1, 1), &payload(1, 8))
        .expect("encode");
    buf[48] = 0x7F; // an unknown txn_kind (2 is REC_ENTRY since 8c9e0c4e)
    let sum = xxhash_rust::xxh3::xxh3_64(&buf[record::UNCHECKED_PREFIX..]);
    buf[4..12].copy_from_slice(&sum.to_le_bytes());
    assert!(matches!(
        record::decode(&buf),
        Err(record::RecordError::BadTxnKind(0x7F))
    ));
}

#[test]
fn codec_decode_split_is_bounded_even_if_checksum_passed() {
    // Hand-build a record whose header claims a count whose hashes cannot fit,
    // with a CORRECT checksum, to prove the split refuses it (Stride) rather
    // than indexing out of the frame.
    let mut buf = vec![0u8; record::FIXED_PREFIX];
    let body_len = (record::FIXED_PREFIX - 4) as u32; // minimal legal body
    buf[0..4].copy_from_slice(&body_len.to_le_bytes());
    // seq/pid/base at their offsets do not matter; set a large count.
    buf[36..40].copy_from_slice(&1_000u32.to_le_bytes()); // count
    buf[48] = record::TXN_NONE;
    let sum = xxhash_rust::xxh3::xxh3_64(&buf[record::UNCHECKED_PREFIX..]);
    buf[4..12].copy_from_slice(&sum.to_le_bytes());
    match record::decode(&buf) {
        Err(record::RecordError::Stride { count: 1000, .. }) => {}
        other => panic!("expected Stride, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// The .qidx index
// ---------------------------------------------------------------------------

fn rec(pid: u64, base: u64, count: u32, offset: u64) -> super::index::Record {
    super::index::Record {
        pid,
        base_offset: base,
        end: base + count as u64,
        created_at_us: 1_000 + offset as i64,
        offset,
        count,
        len: 128,
    }
}

#[test]
fn qidx_encode_open_probe() {
    use super::index::{self, Probe};
    let td = TmpDir::new("qidx");
    // pid 1: [0,2),[2,5) ; a hole [5,8) ; [8,9). pid 3: [0,1).
    let mut records = vec![
        rec(1, 0, 2, 100),
        rec(1, 2, 3, 300),
        rec(1, 8, 1, 900),
        rec(3, 0, 1, 40),
    ];
    index::sort_records(&mut records);
    let bytes = index::encode(77, 4096, &records);
    let path = td.path().join("x.qidx");
    std::fs::write(&path, &bytes).unwrap();

    let v = index::View::open(&path, Some(4096)).expect("open");
    assert_eq!(v.file_id(), 77);
    assert_eq!(v.len(), 4);
    v.check_identity(77).expect("identity");
    assert!(v.check_identity(78).is_err());

    assert!(matches!(v.probe(1, 0), Probe::Hit(_)));
    assert!(matches!(v.probe(1, 1), Probe::Hit(_)));
    assert!(matches!(v.probe(1, 4), Probe::Hit(_)));
    assert!(matches!(v.probe(1, 6), Probe::Hole)); // in [5,8) hole
    assert!(matches!(v.probe(1, 9), Probe::After)); // past the last
    assert!(matches!(v.probe(3, 0), Probe::Hit(_)));
    assert!(matches!(v.probe(3, 5), Probe::After));
    assert!(matches!(v.probe(9, 0), Probe::Missing)); // no such partition
                                                      // An offset below a partition's first record -> Before (older file).
    let below = index::encode(1, 4096, &[rec(1, 100, 1, 0)]);
    let p2 = td.path().join("b.qidx");
    std::fs::write(&p2, &below).unwrap();
    let v2 = index::View::open(&p2, Some(4096)).unwrap();
    assert!(matches!(v2.probe(1, 50), Probe::Before));
}

/// A small index is read into the heap and a large one mapped (the kernel
/// caps a process's maps, and a node with many quiet queues holds far more
/// small sealed files than that): both answer every probe alike.
#[test]
fn a_small_index_is_read_and_a_large_one_mapped_and_both_answer_alike() {
    use super::index::{self, Probe, SMALL_INDEX};
    let td = TmpDir::new("qidx-small");
    for n in [1u64, 40, 84, 85, 86, 400, 3_000] {
        // Three partitions, appends of two messages, a hole every seventh.
        let mut records = Vec::new();
        for i in 0..n {
            let (pid, k) = (1 + i % 3, i / 3);
            if k % 7 == 6 {
                continue;
            }
            records.push(rec(pid, k * 2, 2, 1_000 + i));
        }
        index::sort_records(&mut records);
        let bytes = index::encode(5, 1 << 20, &records);
        let path = td.path().join(format!("n{n}.qidx"));
        std::fs::write(&path, &bytes).unwrap();
        let v = index::View::open(&path, Some(1 << 20)).expect("open");
        assert_eq!(
            v.is_mapped(),
            bytes.len() > SMALL_INDEX,
            "{n} records, {} bytes",
            bytes.len()
        );
        assert_eq!(v.len(), records.len());
        assert_eq!(v.records().collect::<Vec<_>>(), records);
        for r in &records {
            for off in [r.base_offset, r.base_offset + 1] {
                match v.probe(r.pid, off) {
                    Probe::Hit(hit) => assert_eq!(hit, *r),
                    other => panic!("pid {} offset {off}: {other:?}", r.pid),
                }
            }
        }
        assert!(matches!(v.probe(9, 0), Probe::Missing));
    }
}

/// A roll that cannot write or open the outgoing file's index changes
/// nothing: the file stays active, every message in it is still found, and
/// the log takes appends. It used to return with the active index already
/// taken and the file marked sealed, so the file's messages could not be
/// found; the next roll then wrote the file's index again from what little
/// the active index held, and a restart trusted that index.
#[test]
fn a_roll_that_fails_leaves_the_file_active_and_every_message_found() {
    let td = TmpDir::new("roll-fails");
    let dir = td.path().join("log");
    let opts = QLogOptions::testing(64 * 1024);
    let (mut q, _) = QLog::open(&dir, 9, opts).unwrap();
    let mut seq = 0u64;
    let mut push = |q: &mut QLog, n: u64| {
        for _ in 0..n {
            seq += 1;
            append_one(q, seq, 3, seq - 1, 10_000 + seq as i64);
        }
        seq
    };
    let read_all = |q: &QLog, upto: u64, when: &str| {
        for i in 0..upto {
            assert_eq!(
                q.read_payload(3, i).unwrap(),
                Some(payload(i + 1, 96)),
                "offset {i} {when}"
            );
        }
    };
    let written = push(&mut q, 40);
    let active = q.active_index.file_id().expect("an active file");
    // Something sits where the index must go: the roll cannot write it.
    let blocker = super::qidx_path(&super::queue_dir(&dir, 9), active);
    std::fs::create_dir(&blocker).unwrap();
    assert!(q.seal_active(written + 1).is_err(), "the roll fails");
    assert_eq!(
        q.active_index.file_id(),
        Some(active),
        "the file is still active"
    );
    assert_eq!(q.file_count(), 1);
    read_all(&q, written, "after the failed roll");
    // The log goes on in the same file, and a second failed roll loses nothing.
    let written = push(&mut q, 25);
    assert!(q.seal_active(written + 1).is_err());
    read_all(&q, written, "after appends and a second failed roll");

    // The obstacle goes: the roll succeeds and the sealed index holds
    // everything the file does, here and after a reopen.
    std::fs::remove_dir(&blocker).unwrap();
    assert!(q.seal_active(written + 1).unwrap());
    assert_eq!(q.file_count(), 2);
    let after = push(&mut q, 10);
    read_all(&q, after, "after the roll that succeeded");
    assert_eq!(q.sealed.get(&active).expect("sealed").len() as u64, written);
    drop(q);
    let (q, _) = QLog::open(&dir, 9, opts).unwrap();
    read_all(&q, after, "after a reopen");
}

/// At `vm.max_map_count` the kernel refuses the next map. The index is then
/// held in memory, and the log goes on: it seals, reads and reopens. Failing
/// there left the sealed file without an index (its messages unreadable until
/// a restart) and then failed every start the same way, since a start opens
/// every sealed file's index.
#[test]
fn an_index_the_kernel_refuses_to_map_is_held_in_memory_and_the_log_goes_on() {
    use super::index::{self, Probe, REFUSE_MAPS, SMALL_INDEX};
    struct Refuse;
    impl Drop for Refuse {
        fn drop(&mut self) {
            REFUSE_MAPS.with(|r| r.set(false));
        }
    }
    let td = TmpDir::new("qidx-refused");
    // A large index, mapped; the same one with maps refused: held in memory.
    let mut records: Vec<_> = (0..500u64).map(|i| rec(7, i * 2, 2, 1_000 + i)).collect();
    index::sort_records(&mut records);
    let bytes = index::encode(5, 1 << 20, &records);
    assert!(bytes.len() > SMALL_INDEX);
    let path = td.path().join("big.qidx");
    std::fs::write(&path, &bytes).unwrap();
    assert!(index::View::open(&path, Some(1 << 20)).unwrap().is_mapped());
    let refused_before = index::refused_maps();
    let _reset = Refuse;
    REFUSE_MAPS.with(|r| r.set(true));
    let v = index::View::open(&path, Some(1 << 20)).expect("a refused map is not an error");
    assert!(!v.is_mapped());
    assert!(index::refused_maps() > refused_before);
    assert_eq!(v.records().collect::<Vec<_>>(), records);
    for r in &records {
        assert!(matches!(v.probe(7, r.base_offset + 1), Probe::Hit(hit) if hit == *r));
    }

    // A log whose every map is refused: it rolls, reads back and reopens.
    let dir = td.path().join("log");
    let opts = QLogOptions::testing(64 * 1024);
    let (mut q, _) = QLog::open(&dir, 9, opts).unwrap();
    let n = 2_000u64;
    for i in 0..n {
        append_one(&mut q, i + 1, 3, i, 10_000 + i as i64);
    }
    assert!(q.file_count() >= 3, "{} files", q.file_count());
    let read_all = |q: &QLog| {
        for i in 0..n {
            assert_eq!(
                q.read_payload(3, i).unwrap(),
                Some(payload(i + 1, 96)),
                "offset {i}"
            );
        }
    };
    read_all(&q);
    drop(q);
    let (q, _) = QLog::open(&dir, 9, opts).unwrap();
    read_all(&q);
}

#[test]
fn timestamp_predecessors_match_a_scan_in_active_and_sealed_indexes() {
    use super::index::{self, ActiveIndex};
    let td = TmpDir::new("time-predecessor");
    let mut records = Vec::new();
    // Sparse offsets, repeated timestamps, multi-message appends and several
    // partitions exercise both exclusive bounds without assuming dense keys.
    for pid in [1, 3, 9] {
        for i in 0..40 {
            let mut r = rec(pid, i * 7 + 2, 3, i * 10);
            r.created_at_us = (i / 3) as i64 * 100;
            records.push(r);
        }
    }
    let path = td.path().join("time.qidx");
    std::fs::write(&path, index::encode(1, 4096, &records)).unwrap();
    let sealed = index::View::open(&path, Some(4096)).unwrap();
    let mut active = ActiveIndex::new();
    active.open(1);
    for r in &records {
        active.insert(*r);
    }
    for pid in 0..=10 {
        for high in [0, 1, 2, 3, 9, 10, 11, 150, 275, 999, u64::MAX] {
            for before in [-1, 0, 1, 100, 101, 600, 1300, i64::MAX] {
                let expected = records
                    .iter()
                    .rev()
                    .find(|r| r.pid == pid && r.base_offset < high && r.created_at_us < before)
                    .copied();
                assert_eq!(
                    sealed.record_before(pid, high, before),
                    expected,
                    "sealed: pid={pid}, high={high}, before={before}"
                );
                assert_eq!(
                    active.record_before(pid, high, before),
                    expected,
                    "active: pid={pid}, high={high}, before={before}"
                );
            }
        }
    }
}

#[test]
fn timestamp_predecessor_merges_rolled_files_and_replayed_appends() {
    let td = TmpDir::new("time-replay");
    let opts = QLogOptions::testing(4096);
    let (mut q, _) = QLog::open(td.path(), 1, opts.clone()).unwrap();
    for i in 0..5 {
        append_one(&mut q, i + 1, 1, i * 2, 100 + i as i64 * 10);
        q.seal_active(i + 2).unwrap();
    }
    // Recovery can replay an older append into the active file. It must not
    // hide newer records still present in sealed indexes.
    append_one(&mut q, 6, 1, 2, 110);
    for high in 0..12 {
        for before in [100, 110, 111, 130, 141] {
            let expected = (0..5)
                .rev()
                .find(|i| i * 2 < high && 100 + *i as i64 * 10 < before);
            assert_eq!(
                q.record_before(1, high, before).map(|r| r.base_offset),
                expected.map(|i| i * 2)
            );
        }
    }
    drop(q);
    let (q, _) = QLog::open(td.path(), 1, opts).unwrap();
    assert_eq!(q.record_before(1, 9, 141).unwrap().base_offset, 8);
    assert_eq!(q.record_before(1, 9, 130).unwrap().base_offset, 4);
    assert!(q.record_before(2, 9, 141).is_none());
}

#[test]
fn qidx_staleness_and_checksums() {
    use super::index::{self, IndexError};
    let td = TmpDir::new("qidx-stale");
    let records = vec![rec(1, 0, 1, 100)];
    let bytes = index::encode(3, 4096, &records);
    let path = td.path().join("s.qidx");
    std::fs::write(&path, &bytes).unwrap();

    // A recorded length that disagrees with file_bytes is stale.
    let err = index::View::open(&path, Some(9999)).unwrap_err();
    assert!(err.to_string().contains("indexes"), "{err}");

    // Flip a header byte -> HeaderChecksum.
    let mut bad_head = bytes.clone();
    bad_head[10] ^= 0xFF;
    std::fs::write(&path, &bad_head).unwrap();
    let e = index::View::open(&path, None).unwrap_err().to_string();
    assert!(e.contains("header checksum"), "{e}");

    // Flip a record byte -> RecordChecksum.
    let mut bad_rec = bytes.clone();
    let at = index::HEADER_LEN + 4;
    bad_rec[at] ^= 0xFF;
    std::fs::write(&path, &bad_rec).unwrap();
    let e2 = index::View::open(&path, None).unwrap_err().to_string();
    assert!(e2.contains("record checksum"), "{e2}");

    let _ = IndexError::Magic; // keep the variant referenced
}

// ---------------------------------------------------------------------------
// The writer: append / locate / read / scan
// ---------------------------------------------------------------------------

#[test]
fn write_locate_read() {
    let td = TmpDir::new("wlr");
    let (mut q, rep) = QLog::open(td.path(), 1, QLogOptions::testing(1 << 20)).unwrap();
    assert_eq!(rep.files, 0);
    assert_eq!(q.active_file_id(), None);

    // A group with three records across two partitions.
    let h0 = hashes(1, 1);
    let p0 = payload(1, 100);
    let h1 = hashes(2, 2);
    let p1 = payload(2, 40);
    let h2 = hashes(3, 1);
    let p2 = payload(3, 10);
    let locs = q
        .append_group(&[
            RecordInput {
                seq: 1,
                pid: 10,
                base_offset: 0,
                count: 1,
                created_at_us: 1000,
                txn: None,
                hashes: &h0,
                payload: &p0,
            },
            RecordInput {
                seq: 2,
                pid: 20,
                base_offset: 0,
                count: 2,
                created_at_us: 1001,
                txn: None,
                hashes: &h1,
                payload: &p1,
            },
            RecordInput {
                seq: 3,
                pid: 10,
                base_offset: 1,
                count: 1,
                created_at_us: 1002,
                txn: None,
                hashes: &h2,
                payload: &p2,
            },
        ])
        .unwrap();
    assert_eq!(locs.len(), 3);
    assert_eq!(q.active_file_id(), Some(1));
    assert!(locs.iter().all(|l| l.file_id == 1));
    assert!(locs[0].offset < locs[1].offset && locs[1].offset < locs[2].offset);

    // read_record by position.
    let r0 = q.read_record(locs[0].file_id, locs[0].offset).unwrap();
    assert_eq!(r0.seq, 1);
    assert_eq!(r0.pid, 10);
    assert_eq!(r0.payload, p0);
    assert_eq!(r0.hashes, h0);

    // locate + read_payload / read_hashes.
    let l = q.locate(20, 1).expect("pid 20 offset 1 (within [0,2))");
    assert_eq!(
        (l.file_id, l.offset, l.count),
        (locs[1].file_id, locs[1].offset, 2)
    );
    assert_eq!(q.read_payload(20, 0).unwrap(), Some(p1.clone()));
    assert_eq!(q.read_hashes(20, 1).unwrap(), Some(h1.clone()));
    assert_eq!(q.read_payload(10, 1).unwrap(), Some(p2.clone()));

    // A partition/offset nobody wrote locates to nothing.
    assert_eq!(q.locate(10, 5), None);
    assert_eq!(q.read_payload(999, 0).unwrap(), None);
}

#[test]
fn writer_txn_record_roundtrips() {
    let td = TmpDir::new("wtxn");
    let (mut q, _) = QLog::open(td.path(), 2, QLogOptions::testing(1 << 20)).unwrap();
    let h = hashes(1, 1);
    let p = payload(1, 32);
    let parts = [7u64, 8, 9];
    let locs = q
        .append_group(&[RecordInput {
            seq: 1,
            pid: 1,
            base_offset: 0,
            count: 1,
            created_at_us: 5,
            txn: Some(TxnInput {
                gtid: 0xDEAD_BEEF,
                participants: &parts,
            }),
            hashes: &h,
            payload: &p,
        }])
        .unwrap();
    let r = q.read_record(locs[0].file_id, locs[0].offset).unwrap();
    let txn = r.txn.expect("txn round-trips through the writer");
    assert_eq!(txn.gtid, 0xDEAD_BEEF);
    assert_eq!(txn.participants, vec![7, 8, 9]);
    assert_eq!(r.payload, p);
}

#[test]
fn scan_from_ordering() {
    let td = TmpDir::new("scan");
    // Small files so the partition's records spread across several files.
    let (mut q, _) = QLog::open(td.path(), 1, QLogOptions::testing(300)).unwrap();
    // pid 5, offsets 0..8 (one message each); interleave a second partition.
    for i in 0..8u64 {
        append_one(&mut q, 100 + i, 5, i, 2000 + i as i64);
        append_one(&mut q, 200 + i, 6, i, 3000 + i as i64);
    }
    assert!(q.file_count() >= 2, "the fixture did not roll");

    let mut seen: Vec<u64> = Vec::new();
    q.scan_from(5, 0, |e: &ScanEntry| {
        assert_eq!(e.pid, 5);
        seen.push(e.base_offset);
        true
    })
    .unwrap();
    assert_eq!(seen, (0..8).collect::<Vec<_>>());

    // From a later offset skips the earlier records.
    let mut seen2: Vec<u64> = Vec::new();
    q.scan_from(5, 4, |e| {
        seen2.push(e.base_offset);
        true
    })
    .unwrap();
    assert_eq!(seen2, vec![4, 5, 6, 7]);

    // The callback can stop early.
    let mut n = 0;
    q.scan_from(5, 0, |_| {
        n += 1;
        n < 3
    })
    .unwrap();
    assert_eq!(n, 3);
}

// ---------------------------------------------------------------------------
// Roll, seal, reopen; .qidx rebuild
// ---------------------------------------------------------------------------

/// Append `n` one-message records for one partition and return their locs.
fn fill(q: &mut QLog, pid: u64, n: u64) -> Vec<Loc> {
    (0..n)
        .map(|i| append_one(q, i, pid, i, 1_000 + i as i64))
        .collect()
}

#[test]
fn roll_seal_reopen_reads_everything() {
    let td = TmpDir::new("roll");
    let opts = QLogOptions::testing(300);
    let locs;
    {
        let (mut q, _) = QLog::open(td.path(), 42, opts).unwrap();
        locs = fill(&mut q, 7, 12);
        assert!(
            q.file_count() >= 3,
            "expected several files, got {}",
            q.file_count()
        );
        // At least one sealed file has a .qidx.
        let sealed = q.files().iter().filter(|f| f.sealed).count();
        assert!(sealed >= 2);
    }

    let (q, rep) = QLog::open(td.path(), 42, opts).unwrap();
    assert!(!rep.truncated_tail);
    assert_eq!(
        rep.rebuilt_indexes, 0,
        "every .qidx was written at the seal"
    );
    assert_eq!(rep.records, 12);

    for (i, l) in locs.iter().enumerate() {
        let want = payload(i as u64, 96);
        assert_eq!(
            q.read_payload(7, i as u64).unwrap(),
            Some(want),
            "offset {i} did not read back after reopen"
        );
        // read_record by the original position agrees.
        let r = q.read_record(l.file_id, l.offset).unwrap();
        assert_eq!(r.base_offset, i as u64);
    }
}

#[test]
fn prealloc_zero_run_is_cut_at_roll_and_reopen() {
    // Small synced appends switch the zero-filled run on (past the
    // sustained-traffic gate's syncs); it must never leak into a sealed file,
    // a reopen, or a read.
    let td = TmpDir::new("prealloc");
    let opts = QLogOptions::testing_durable(64 * 1024, Fsync::Data);
    let qid = 5;
    let n = 600u64;
    let warm = super::PREALLOC_MIN_SYNCS + 6;
    {
        let (mut q, _) = QLog::open(td.path(), qid, opts).unwrap();
        fill(&mut q, 3, warm);
        let active = *q.files().last().unwrap();
        let phys = std::fs::metadata(qlog_file(td.path(), qid, active.id))
            .unwrap()
            .len();
        assert!(
            phys > active.bytes,
            "no zero run ahead ({phys} <= {})",
            active.bytes
        );
        for i in warm..n {
            append_one(&mut q, i, 3, i, 1_000 + i as i64);
        }
        assert!(q.file_count() >= 2, "fixture did not roll");
        for f in q.files().iter().filter(|f| f.sealed) {
            let len = std::fs::metadata(qlog_file(td.path(), qid, f.id))
                .unwrap()
                .len();
            assert_eq!(len, f.bytes, "sealed file {} keeps a zero tail", f.id);
        }
    }
    let (mut q, rep) = QLog::open(td.path(), qid, opts).unwrap();
    assert!(!rep.truncated_tail, "a zero run is not a torn tail");
    assert_eq!(rep.records, n);
    assert_eq!(rep.rebuilt_indexes, 0);
    let active = *q.files().last().unwrap();
    let phys = std::fs::metadata(qlog_file(td.path(), qid, active.id))
        .unwrap()
        .len();
    assert_eq!(phys, active.bytes, "reopen must cut the zero run");
    for i in n..n + 50 {
        append_one(&mut q, i, 3, i, 1_000 + i as i64);
    }
    for i in 0..n + 50 {
        assert_eq!(
            q.read_payload(3, i).unwrap(),
            Some(payload(i, 96)),
            "offset {i}"
        );
    }
}

#[test]
fn zstd_records_read_back_raw_and_survive_reopen() {
    // A codec-compressed record (WriteRecord::Zstd) is flagged on disk and
    // decompressed at the one decode point: every read sees the raw frames.
    use super::{codec, WriteRecord};
    let td = TmpDir::new("zstd");
    let opts = QLogOptions::testing(1 << 20);
    let raws: Vec<Vec<u8>> = (0..6u64)
        .map(|i| {
            let mut v = Vec::new();
            for j in 0..40 {
                v.extend_from_slice(
                    format!("{{\"n\":{i},\"j\":{j},\"kind\":\"order.created\"}}").as_bytes(),
                );
            }
            v
        })
        .collect();
    let hs: Vec<Vec<u8>> = (0..6u64).map(|i| hashes(i, 40)).collect();
    {
        let (mut q, _) = QLog::open(td.path(), 9, opts).unwrap();
        for i in 0..6u64 {
            let z = codec::compress_one(&raws[i as usize]);
            let stored = z.as_deref().unwrap_or(&raws[i as usize]);
            let r = RecordInput {
                seq: i + 1,
                pid: 4,
                base_offset: i * 40,
                count: 40,
                created_at_us: 1_000 + i as i64,
                txn: None,
                hashes: &hs[i as usize],
                payload: stored,
            };
            // Alternate compressed and raw records in one file.
            let w = if i % 2 == 0 && z.is_some() {
                WriteRecord::Zstd(r)
            } else {
                WriteRecord::Msg(RecordInput {
                    payload: &raws[i as usize],
                    ..r
                })
            };
            q.write_mixed(&[w]).unwrap();
        }
        q.sync().unwrap();
        for i in 0..6u64 {
            let got = q.read_owned(4, i * 40 + 3).unwrap().expect("record");
            assert_eq!(got.payload, raws[i as usize], "record {i}");
            assert_eq!(q.read_hashes(4, i * 40).unwrap().unwrap(), hs[i as usize]);
        }
    }
    let (q, rep) = QLog::open(td.path(), 9, opts).unwrap();
    assert!(!rep.truncated_tail);
    assert_eq!(rep.records, 6);
    for i in 0..6u64 {
        assert_eq!(
            q.read_payload(4, i * 40).unwrap().unwrap(),
            raws[i as usize]
        );
    }
}

#[test]
fn qidx_rebuild_by_scan_equals_the_written_one() {
    let td = TmpDir::new("rebuild");
    let opts = QLogOptions::testing(300);
    let sealed_id;
    let before: Vec<Option<Vec<u8>>>;
    {
        let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
        fill(&mut q, 3, 12);
        sealed_id = q
            .files()
            .iter()
            .find(|f| f.sealed)
            .expect("a sealed file")
            .id;
        before = (0..12u64).map(|o| q.read_payload(3, o).unwrap()).collect();
    }

    // Delete a sealed .qidx: recovery must rebuild it by scanning the .qlog.
    let qidx = super::qidx_path(&super::queue_dir(td.path(), 1), sealed_id);
    assert!(qidx.exists());
    std::fs::remove_file(&qidx).unwrap();

    let (q, rep) = QLog::open(td.path(), 1, opts).unwrap();
    assert_eq!(rep.rebuilt_indexes, 1, "the deleted .qidx was rebuilt");
    assert!(qidx.exists(), "the rebuilt .qidx is on disk");

    // Every read is identical to before the .qidx was deleted.
    let after: Vec<Option<Vec<u8>>> = (0..12u64).map(|o| q.read_payload(3, o).unwrap()).collect();
    assert_eq!(before, after);

    // A stale .qidx (wrong file_bytes) is also rebuilt.
    drop(q);
    let good = std::fs::read(&qidx).unwrap();
    let mut stale = good.clone();
    // Corrupt the file_bytes field (offset 24..32 of the qidx header) and fix
    // the header checksum so it passes its OWN checks but disagrees with the
    // .qlog length.
    stale[24..32].copy_from_slice(&(u64::MAX - 1).to_le_bytes());
    let sum = xxhash_rust::xxh3::xxh3_64(&stale[..super::index::HEADER_LEN - 8]);
    let hc = super::index::HEADER_LEN - 8;
    stale[hc..hc + 8].copy_from_slice(&sum.to_le_bytes());
    std::fs::write(&qidx, &stale).unwrap();
    let (_q2, rep2) = QLog::open(td.path(), 1, opts).unwrap();
    assert_eq!(rep2.rebuilt_indexes, 1, "a stale .qidx is rebuilt too");
}

// ---------------------------------------------------------------------------
// The crash contract: torn-tail truncation
// ---------------------------------------------------------------------------

/// The active file's path for queue `qid`, file `id`.
fn qlog_file(root: &Path, qid: u64, id: u64) -> PathBuf {
    super::file_path(&super::queue_dir(root, qid), id)
}

/// Encode one standalone record the way the writer would.
fn encoded_record(seq: u64, pid: u64, base: u64, count: u32) -> Vec<u8> {
    let mut b = Vec::new();
    record::encode_into(
        &mut b,
        seq,
        pid,
        base,
        count,
        7,
        None,
        &hashes(seq, count),
        &payload(seq, 96),
    )
    .expect("encode");
    b
}

/// Append raw bytes to a file, as an un-fsync'd write the OS flushed would.
fn append_raw(path: &Path, bytes: &[u8]) {
    let mut f = OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open active");
    f.write_all(bytes).expect("write raw tail");
    f.sync_all().expect("sync raw tail"); // make the torn bytes really present
}

/// The spec's crash test: N records across ≥2 files, a torn tail dropped on
/// reopen, every fsync'd record still readable, the index matching. Runs the
/// same body for several shapes of torn tail.
fn crash_body(tag: &str, make_tail: impl Fn() -> Vec<u8>) {
    let td = TmpDir::new(tag);
    let opts = QLogOptions::testing(300);
    let locs;
    let active_id;
    {
        let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
        locs = fill(&mut q, 9, 12);
        assert!(q.file_count() >= 2, "{tag}: fixture did not roll");
        active_id = q.active_file_id().expect("an active file");
    }
    let active_path = qlog_file(td.path(), 1, active_id);
    // The clean, fsync'd length of the active file: what recovery must return.
    let clean_len = std::fs::metadata(&active_path).unwrap().len();

    // The un-fsync'd tail of a group the crash cut off, made really present on
    // disk (as the OS's writeback of a kill -9 would leave it).
    append_raw(&active_path, &make_tail());
    let torn_len = std::fs::metadata(&active_path).unwrap().len();
    assert!(torn_len > clean_len, "{tag}: the torn tail is on disk");

    let (q, rep) = QLog::open(td.path(), 1, opts).unwrap();
    assert!(
        rep.truncated_tail,
        "{tag}: the torn tail should be reported"
    );

    // The torn tail is PHYSICALLY gone: the file is truncated back to exactly
    // its last good record boundary.
    let recovered_len = std::fs::metadata(&active_path).unwrap().len();
    assert_eq!(
        recovered_len, clean_len,
        "{tag}: torn tail not truncated ({recovered_len} != {clean_len})"
    );

    // Every fsync'd record is still readable and unchanged.
    for i in 0..locs.len() as u64 {
        assert_eq!(
            q.read_payload(9, i).unwrap(),
            Some(payload(i, 96)),
            "{tag}: offset {i} lost after the crash"
        );
    }
    // The index matches: a forward scan yields exactly the 12 offsets, no
    // phantom record from the truncated bytes.
    let mut seen = Vec::new();
    q.scan_from(9, 0, |e| {
        seen.push(e.base_offset);
        true
    })
    .unwrap();
    assert_eq!(
        seen,
        (0..12).collect::<Vec<_>>(),
        "{tag}: index does not match"
    );

    // The queue keeps working: a fresh append lands cleanly at the next offset
    // and reads back, and the scan then yields exactly 0..13.
    let mut q = q;
    let l = append_one(&mut q, 999, 9, 12, 5000);
    assert_eq!(
        q.read_record(l.file_id, l.offset).unwrap().base_offset,
        12,
        "{tag}"
    );
    assert_eq!(
        q.read_payload(9, 12).unwrap(),
        Some(payload(999, 96)),
        "{tag}"
    );
    let mut seen2 = Vec::new();
    q.scan_from(9, 0, |e| {
        seen2.push(e.base_offset);
        true
    })
    .unwrap();
    assert_eq!(
        seen2,
        (0..13).collect::<Vec<_>>(),
        "{tag}: phantom or missing record after recovery+append"
    );
}

#[test]
fn crash_short_partial_record_is_truncated() {
    // A record cut off partway through: the classic torn write.
    crash_body("crash-short", || {
        let mut r = encoded_record(500, 9, 12, 1);
        r.truncate(r.len() - 7); // drop the last 7 bytes
        r
    });
}

#[test]
fn crash_checksum_flipped_record_is_truncated() {
    // A whole record reached the platter but one byte is wrong: checksum fails.
    crash_body("crash-flip", || {
        let mut r = encoded_record(500, 9, 12, 1);
        let last = r.len() - 1;
        r[last] ^= 0xFF;
        r
    });
}

#[test]
fn crash_bad_length_prefix_is_truncated() {
    // Only a header reached disk, with a plausible length but no body.
    crash_body("crash-lenprefix", || {
        let r = encoded_record(500, 9, 12, 1);
        r[..record::FIXED_PREFIX].to_vec() // header only, body missing
    });
}

#[test]
fn crash_valid_record_after_a_torn_one_is_also_dropped() {
    // A torn record followed by a WHOLE valid one: recovery must stop at the
    // torn record and drop everything after it, never accept data that sits
    // beyond a gap. Both go.
    crash_body("crash-torn-then-valid", || {
        let mut torn = encoded_record(500, 9, 12, 1);
        torn.truncate(torn.len() - 5); // torn record
        torn.extend_from_slice(&encoded_record(501, 9, 13, 1)); // a valid one after it
        torn
    });
}

#[test]
fn crash_fully_present_valid_record_is_kept() {
    // A record that reached the platter WHOLE and valid, even though its group
    // was never acked, is kept: recovery accepts present-and-untorn bytes (the
    // propose simply never returned; a retry is swallowed by dedup later). It
    // is readable, and nothing is truncated.
    let td = TmpDir::new("crash-keep");
    let opts = QLogOptions::testing(300);
    let active_id;
    {
        let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
        fill(&mut q, 9, 12);
        active_id = q.active_file_id().unwrap();
    }
    // Append a well-formed record for the next offset directly.
    append_raw(
        &qlog_file(td.path(), 1, active_id),
        &encoded_record(500, 9, 12, 1),
    );

    let (q, rep) = QLog::open(td.path(), 1, opts).unwrap();
    assert!(
        !rep.truncated_tail,
        "a valid tail record is not a torn tail"
    );
    assert_eq!(rep.records, 13, "the extra valid record is kept");
    assert_eq!(q.read_payload(9, 12).unwrap(), Some(payload(500, 96)));
}

#[test]
fn crash_header_short_newest_file_is_dropped() {
    // A roll interrupted after create but before the 32-byte header: the newest
    // file is shorter than a header and is dropped, falling back to the
    // previous file as active.
    let td = TmpDir::new("crash-hdr");
    let opts = QLogOptions::testing(300);
    let last_good;
    {
        let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
        fill(&mut q, 9, 8);
        last_good = q.active_file_id().unwrap();
    }
    // Simulate the half-created next file.
    let next = last_good + 1;
    std::fs::write(qlog_file(td.path(), 1, next), b"QNQ").unwrap(); // < 32 bytes

    let (mut q, rep) = QLog::open(td.path(), 1, opts).unwrap();
    assert!(rep.truncated_tail);
    assert!(
        !qlog_file(td.path(), 1, next).exists(),
        "the stub file was dropped"
    );
    // The queue keeps working from the previous active file.
    let l = append_one(&mut q, 100, 9, 8, 1);
    assert_eq!(q.read_record(l.file_id, l.offset).unwrap().base_offset, 8);
}

// ---------------------------------------------------------------------------
// Retention: unlink dead files
// ---------------------------------------------------------------------------

#[test]
fn unlink_dead_drops_whole_files_never_the_active() {
    let td = TmpDir::new("unlink");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    fill(&mut q, 4, 16);
    let files_before = q.file_count();
    assert!(files_before >= 3);
    let active_id = q.active_file_id().unwrap();

    // Mark the two lowest-id sealed files dead.
    let mut sealed_ids: Vec<u64> = q
        .files()
        .iter()
        .filter(|f| f.sealed)
        .map(|f| f.id)
        .collect();
    sealed_ids.sort_unstable();
    let dead: Vec<u64> = sealed_ids.iter().copied().take(2).collect();

    let dropped = q
        .unlink_dead_files(|m| dead.contains(&m.id))
        .expect("unlink");
    assert_eq!(dropped, 2);
    assert_eq!(q.file_count(), files_before - 2);
    for id in &dead {
        assert!(
            !qlog_file(td.path(), 1, *id).exists(),
            "file {id} still on disk"
        );
        assert!(!super::qidx_path(&super::queue_dir(td.path(), 1), *id).exists());
    }

    // The offsets that lived in the dropped files now locate to nothing; the
    // survivors still read.
    let mut any_gone = false;
    let mut any_live = false;
    for o in 0..16u64 {
        match q.read_payload(4, o).unwrap() {
            None => any_gone = true,
            Some(p) => {
                assert_eq!(p, payload(o, 96));
                any_live = true;
            }
        }
    }
    assert!(any_gone, "some offsets were dropped");
    assert!(any_live, "some offsets survive");

    // The active file is never a candidate, even if the predicate says dead.
    let dropped2 = q.unlink_dead_files(|_| true).expect("unlink all");
    assert!(!q.files().is_empty(), "the active file survives unlink-all");
    assert_eq!(q.active_file_id(), Some(active_id));
    // Only sealed files were dropped by the unlink-all.
    assert!(dropped2 >= 1);
    assert_eq!(q.file_count(), 1, "only the active file remains");
}

#[test]
fn unlink_dead_by_created_at_window() {
    let td = TmpDir::new("unlink-time");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    // created_at climbs with the offset.
    for i in 0..16u64 {
        append_one(&mut q, i, 4, i, 10_000 + i as i64);
    }
    // Drop every sealed file whose newest record is older than a cutoff.
    let cutoff = 10_006;
    let dropped = q
        .unlink_dead_files(|m| m.sealed && m.max_created_at_us < cutoff)
        .expect("unlink");
    assert!(dropped >= 1);
    // Nothing above the cutoff was dropped.
    assert!(q.files().iter().all(|f| f.max_created_at_us >= 10_000));
}

#[test]
fn reclaim_below_txns_compacts_mixed_sealed_files() {
    let td = TmpDir::new("unlink-watermarks");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    for i in 0..20u64 {
        append_one(&mut q, i + 1, 10 + (i % 2), i / 2, 10_000 + i as i64);
    }
    let before = q.file_count();
    assert!(before >= 3);

    let mut starts = std::collections::HashMap::new();
    starts.insert(10, u64::MAX);
    starts.insert(11, 0);
    let bytes_before = q.bytes();
    let mut changed = 0;
    loop {
        let step = q.unlink_below_txns_bounded(&starts, 1).unwrap();
        assert!(step.examined <= 1, "the local-GC file budget was exceeded");
        changed += step.changed;
        if !step.more {
            break;
        }
    }
    assert!(changed > 0, "mixed files are compacted");
    assert_eq!(q.file_count(), before, "partial compaction keeps file ids");
    assert!(
        q.bytes() < bytes_before,
        "expired records release disk bytes"
    );
    let mut expired_gone = 0;
    for offset in 0..10 {
        if q.read_payload(10, offset).unwrap().is_none() {
            expired_gone += 1;
        }
        assert!(
            q.read_payload(11, offset).unwrap().is_some(),
            "live pid 11 offset {offset} survives"
        );
    }
    assert!(expired_gone > 0, "sealed expired records are gone");
    let cached = q.unlink_below_txns_bounded(&starts, 1).unwrap();
    assert_eq!(cached.examined, 0, "unchanged files were scanned again");

    drop(q);
    let (mut q, recovery) = QLog::open(td.path(), 1, opts).unwrap();
    assert!(!recovery.truncated_tail, "compacted files reopen cleanly");
    // Retention judges a reopened file once its index has been read.
    q.check_all_indexes().unwrap();
    for offset in 0..10 {
        assert!(q.read_payload(11, offset).unwrap().is_some());
    }

    starts.insert(11, u64::MAX);
    let mut dropped = 0;
    loop {
        let step = q.unlink_below_txns_bounded(&starts, 1).unwrap();
        assert!(step.examined <= 1);
        dropped += step.changed;
        if !step.more {
            break;
        }
    }
    assert!(dropped > 0);
    assert_eq!(q.file_count(), 1, "the active file is never reclaimed");
}

// ---------------------------------------------------------------------------
// Empty / degenerate
// ---------------------------------------------------------------------------

#[test]
fn empty_open_then_use() {
    let td = TmpDir::new("empty");
    let opts = QLogOptions::testing(1 << 20);
    let (mut q, rep) = QLog::open(td.path(), 77, opts).unwrap();
    assert_eq!(rep.files, 0);
    assert_eq!(q.bytes(), 0);
    assert_eq!(q.locate(1, 0), None);
    assert_eq!(q.read_payload(1, 0).unwrap(), None);
    let mut scanned = 0;
    q.scan_from(1, 0, |_| {
        scanned += 1;
        true
    })
    .unwrap();
    assert_eq!(scanned, 0);

    // First append creates the first file with the real first seq in its header.
    let l = append_one(&mut q, 123, 1, 0, 1);
    assert_eq!(l.file_id, 1);
    assert_eq!(q.files()[0].first_seq, 123);

    // Reopen an empty-but-created queue: no torn tail, one file, one record.
    drop(q);
    let (q, rep) = QLog::open(td.path(), 77, opts).unwrap();
    assert!(!rep.truncated_tail);
    assert_eq!(rep.files, 1);
    assert_eq!(rep.records, 1);
    assert_eq!(q.read_payload(1, 0).unwrap(), Some(payload(123, 96)));
}

#[test]
fn prealloc_waits_for_sustained_traffic_and_sizes_the_run_to_it() {
    use super::prealloc_run as run;
    const MIB: u64 = 1 << 20;
    // No gate (today): the whole chunk once bytes-per-sync is known and small.
    assert_eq!(run(MIB, 0, 1, 2048), Some(MIB));
    assert_eq!(run(MIB, 0, 1, 0), None, "no estimate yet");
    assert_eq!(run(MIB, 0, 1, 40 << 10), None, "big syncs need no run");
    assert_eq!(
        run(0, 64, 1000, 2048),
        None,
        "QUEEN_RAFT_QLOG_PREALLOC_KB=0"
    );
    // Gated: nothing before the 64th sync (a queue's create + first contact)…
    assert_eq!(run(MIB, 64, 63, 2048), None);
    // …then about 64 syncs' worth: 64 × 2 KiB.
    assert_eq!(run(MIB, 64, 64, 2048), Some(128 << 10));
    // Clamped to [64 KiB, chunk].
    assert_eq!(run(MIB, 64, 64, 100), Some(64 << 10));
    assert_eq!(run(MIB, 64, 1000, 30 << 10), Some(MIB));
    assert_eq!(
        run(32 << 10, 64, 1000, 100),
        Some(32 << 10),
        "a chunk under the floor wins"
    );
}

/// Jepsen P5 (`repro/qlog-bitflip-hole.sh`): one damaged byte in the middle of
/// the active file. With verified records at or below the store's durable
/// index after it, the open refuses and leaves the file as it was; with only
/// records above it after the damage (a crash's torn, un-fsync'd group) it
/// cuts the tail as before. Both the record's body and its length word.
#[test]
fn damage_inside_durable_records_refuses_the_open() {
    let td = TmpDir::new("bitflip");
    let opts = QLogOptions::testing_durable(64 << 20, Fsync::Data);
    let qid = 7;
    let locs = {
        let (mut q, _) = QLog::open(td.path(), qid, opts).unwrap();
        fill(&mut q, 3, 100)
    };
    let path = qlog_file(td.path(), qid, locs[50].file_id);
    let clean = std::fs::read(&path).unwrap();
    // A byte of record 50's body, then a byte of its length word.
    for at in [locs[50].offset + 60, locs[50].offset + 2] {
        let mut bytes = clean.clone();
        bytes[at as usize] ^= 0x5A;
        std::fs::write(&path, &bytes).unwrap();

        let err = QLog::open_guarded(td.path(), qid, opts, 99)
            .err()
            .expect("a damaged durable record must refuse the open");
        assert!(
            err.to_string()
                .contains("corruption inside acknowledged data"),
            "{err}"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "the refusal cut nothing"
        );

        // Only the records after the damage are above the durable index: the
        // torn-tail rule, as before.
        let (_q, rep) = QLog::open_guarded(td.path(), qid, opts, 40).unwrap();
        assert!(rep.truncated_tail);
        assert_eq!(rep.records, 50);
        std::fs::write(&path, &clean).unwrap();
    }
    let (_q, rep) = QLog::open_guarded(td.path(), qid, opts, 99).unwrap();
    assert!(!rep.truncated_tail);
    assert_eq!(rep.records, 100);
}

// ---------------------------------------------------------------------------
// Shared logs, the rewrite threshold, sealing quiet files (2026-09-25)
// ---------------------------------------------------------------------------

/// Twenty one-message records, pid 10 and pid 11 alternating, over several
/// small files: half of every sealed file's bytes belong to each pid.
fn mixed_log(tag: &str) -> (TmpDir, QLog, QLogOptions) {
    let td = TmpDir::new(tag);
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    for i in 0..20u64 {
        append_one(&mut q, i + 1, 10 + (i % 2), i / 2, 10_000 + i as i64);
    }
    assert!(q.file_count() >= 3);
    (td, q, opts)
}

fn reclaim_all(q: &mut QLog, starts: &std::collections::HashMap<u64, u64>) -> usize {
    let mut changed = 0;
    loop {
        let step = q.unlink_below_txns_bounded(starts, 1).unwrap();
        changed += step.changed;
        if !step.more {
            return changed;
        }
    }
}

#[test]
fn compact_threshold_waits_for_enough_dead_bytes() {
    let (_td, mut q, _) = mixed_log("compact-threshold");
    let mut starts = std::collections::HashMap::new();
    starts.insert(10, u64::MAX); // pid 10 expired: half of each mixed file
    starts.insert(11, 0);
    // 90% required, ~50% dead: nothing is rewritten.
    q.set_compact_min_dead_pct(90);
    let bytes_before = q.bytes();
    assert_eq!(
        reclaim_all(&mut q, &starts),
        0,
        "below the threshold nothing is rewritten"
    );
    assert_eq!(q.bytes(), bytes_before);
    // A lower threshold rewrites them, once the watermarks move again.
    q.set_compact_min_dead_pct(40);
    starts.insert(12, 0); // a new generation: the files are examined again
    assert!(
        reclaim_all(&mut q, &starts) > 0,
        "above the threshold mixed files are rewritten"
    );
    assert!(q.bytes() < bytes_before);
    for offset in 0..10 {
        assert!(
            q.read_payload(11, offset).unwrap().is_some(),
            "live pid 11 survives"
        );
    }
}

#[test]
fn compact_threshold_zero_keeps_the_first_dead_message_rule() {
    let (_td, mut q, _) = mixed_log("compact-zero");
    q.set_compact_min_dead_pct(0);
    let mut starts = std::collections::HashMap::new();
    starts.insert(10, u64::MAX);
    starts.insert(11, 0);
    assert!(reclaim_all(&mut q, &starts) > 0);
}

#[test]
fn seal_active_lets_retention_drop_a_quiet_file() {
    let td = TmpDir::new("seal-quiet");
    let opts = QLogOptions::testing(1 << 20); // never rolls on size here
    let (mut q, _) = QLog::open(td.path(), 7, opts).unwrap();
    for i in 0..5u64 {
        append_one(&mut q, i + 1, 10, i, 1_000);
    }
    assert_eq!(q.file_count(), 1);
    let age = q
        .active_age_us(1_000 + 60_000_000)
        .expect("an active file with data");
    assert!(age >= 60_000_000, "age runs from the oldest message");
    // Without a seal, retention cannot touch the active file.
    let mut starts = std::collections::HashMap::new();
    starts.insert(10, u64::MAX);
    assert_eq!(
        reclaim_all(&mut q, &starts),
        0,
        "the active file is never a candidate"
    );
    assert!(q.seal_active(6).unwrap(), "a file with data rolls");
    assert_eq!(q.file_count(), 2, "sealed file + a new empty active file");
    assert!(
        q.active_age_us(i64::MAX).is_none(),
        "the new active file holds nothing"
    );
    assert!(
        !q.seal_active(7).unwrap(),
        "an empty active file does not roll"
    );
    starts.insert(11, 0); // new generation
    assert!(
        reclaim_all(&mut q, &starts) > 0,
        "the sealed quiet file is reclaimed"
    );
    assert!(q.is_empty_log(), "nothing left but an empty active file");
    // Reopen: the empty active file carries first_seq 6, the tail bound.
    drop(q);
    let (q, rec) = QLog::open(td.path(), 7, opts).unwrap();
    assert!(!rec.truncated_tail);
    assert!(q.is_empty_log());
    assert!(rec.max_seq >= 5);
}

#[test]
fn shared_logs_route_every_queue_to_one_of_k_logs() {
    use super::set::{shard_log_id, QLogSet, SYSTEM_QUEUE_ID};
    let td = TmpDir::new("shard-route");
    let set = QLogSet::new(td.path().join("qlog"), QLogOptions::testing(1 << 20));
    let qa = QLogSet::queue_id_of("t", "a");
    let qb = QLogSet::queue_id_of("t", "b");
    // Default: one log per queue (lane 0 = the queue id).
    assert_eq!(set.log_id_for(qa, 5), qa);
    assert_eq!(set.log_id_for_queue(qa), qa);
    set.set_shards(4);
    let reader = set.reader();
    for pid in [1u64, 2, 3, 99] {
        assert_eq!(
            set.log_id_for(qa, pid),
            shard_log_id(qa % 4),
            "one queue, one shared log"
        );
        assert_eq!(
            reader.log_id_for(qa, pid),
            set.log_id_for(qa, pid),
            "the reader routes alike"
        );
    }
    assert_eq!(set.log_id_for_queue(qb), shard_log_id(qb % 4));
    for q in [qa, qb] {
        let id = set.log_id_for(q, 1);
        assert!((2..6).contains(&id), "shared log ids are 2..2+K");
        assert_ne!(id, SYSTEM_QUEUE_ID);
    }
}

#[test]
fn shards_file_fixes_the_layout_of_a_directory() {
    use super::set::{QLogSet, SHARDS_FILE};
    // A new directory whose SHARDS file says 8 keeps 8.
    let td = TmpDir::new("shards-file");
    let root = td.path().join("qlog");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join(SHARDS_FILE), "8\n").unwrap();
    let mut set = QLogSet::new(root.clone(), QLogOptions::testing(1 << 20));
    set.reopen_all().unwrap();
    assert_eq!(set.shards(), 8);
    // An existing per-queue directory without the file keeps per-queue logs.
    let td2 = TmpDir::new("shards-legacy");
    let root2 = td2.path().join("qlog");
    std::fs::create_dir_all(root2.join("q12345")).unwrap();
    let mut set2 = QLogSet::new(root2.clone(), QLogOptions::testing(1 << 20));
    set2.reopen_all().unwrap();
    assert_eq!(set2.shards(), 0);
    assert!(
        !root2.join(SHARDS_FILE).exists(),
        "no file = one log per queue"
    );
}

/// Write one one-message record into `log` through the set (no fsync).
fn write_one(set: &mut super::set::QLogSet, log: u64, seq: u64, pid: u64, base: u64, created: i64) {
    let h = hashes(seq, 1);
    let p = payload(seq, 64);
    set.write_group_for_qid(
        log,
        &[RecordInput {
            seq,
            pid,
            base_offset: base,
            count: 1,
            created_at_us: created,
            txn: None,
            hashes: &h,
            payload: &p,
        }],
    )
    .unwrap();
}

/// What a node does with log `log` once every partition in it is gone and its
/// data has aged: retention asks for the active file, the idle pass seals it,
/// retention frees it. The idle pass after this one removes the empty log.
fn drain_gone(set: &mut super::set::QLogSet, log: u64, now: i64) -> usize {
    let reader = set.reader();
    reader.forget_active_rests();
    let gone = std::collections::HashMap::new();
    let mut asked = Vec::new();
    per_file_pass(&reader, log, &gone, &mut asked, true);
    set.idle_pass(now, std::time::Duration::from_secs(600))
        .unwrap();
    let mut changed = 0;
    loop {
        let p = per_file_pass(&reader, log, &gone, &mut asked, true);
        changed += p.changed;
        if !p.more {
            break;
        }
    }
    changed
}

#[test]
fn idle_pass_seals_quiet_logs_and_removes_empty_ones() {
    use super::set::QLogSet;
    let td = TmpDir::new("idle-pass");
    let root = td.path().join("qlog");
    let mut set = QLogSet::new(root.clone(), QLogOptions::testing(1 << 20));
    set.reopen_all().unwrap(); // per-queue layout
    set.set_recovery_floor(u64::MAX);
    let q = QLogSet::queue_id_of("t", "quiet");
    let log = set.log_id_for(q, 10);
    for i in 0..3u64 {
        write_one(&mut set, log, i + 1, 10, i, 1_000);
    }
    set.sync().unwrap();
    assert!(root.join(format!("q{log}")).is_dir());
    let files = |set: &QLogSet| set.log(log).unwrap().read().unwrap().file_count();
    // The data is an hour old, the file is small and nothing in it is dead:
    // sealing it would only make a file. It stays, pass after pass.
    let now = 1_000 + 3_600_000_000;
    let age = std::time::Duration::from_secs(600);
    set.idle_pass(now, age).unwrap();
    assert_eq!(
        files(&set),
        1,
        "nothing to free: the aged file is not sealed"
    );
    let reader = set.reader();
    let alive: std::collections::HashMap<u64, u64> = [(10, 0)].into();
    let mut asked = Vec::new();
    per_file_pass(&reader, log, &alive, &mut asked, true);
    assert_eq!(asked, vec![10], "retention looked at the active file");
    set.idle_pass(now, age).unwrap();
    assert_eq!(files(&set), 1, "its messages are live: still not sealed");
    // A look that found nothing rests: the next pass asks nothing.
    let mut asked = Vec::new();
    per_file_pass(&reader, log, &alive, &mut asked, true);
    assert!(asked.is_empty(), "{asked:?}");
    // The queue's partition is gone: retention asks for the file, the idle
    // pass seals it, retention frees it.
    assert!(
        drain_gone(&mut set, log, now) > 0,
        "the sealed file was reclaimed"
    );
    // Nothing left: the next pass closes the log and removes its directory.
    set.idle_pass(now, age).unwrap();
    assert!(
        !root.join(format!("q{log}")).exists(),
        "the empty queue log is removed"
    );
    assert!(!reader.log_ids().contains(&log));
    assert_eq!(retired_dirs(&root), 0, "and nothing of it is left behind");
    // A later write re-creates it.
    write_one(&mut set, log, 9, 10, 3, now);
    assert!(root.join(format!("q{log}")).is_dir());
}

/// An aged active file is sealed for retention when one of its messages is
/// dead, and without that once it holds an eighth of a full file. Age alone
/// seals nothing: a queue that got a message now and then made 144 files a
/// day, and one without retention kept them all.
#[test]
fn an_aged_file_is_sealed_for_retention_or_for_its_size_never_for_its_age() {
    use super::set::{QLogSet, SEAL_MIN_FRACTION};
    use std::collections::HashMap;
    let td = TmpDir::new("seal-helps");
    let root = td.path().join("qlog");
    let full = 64 * 1024u64;
    let mut set = QLogSet::new(root.clone(), QLogOptions::testing(full));
    set.reopen_all().unwrap();
    set.set_recovery_floor(u64::MAX);
    let log = set.log_id_for(QLogSet::queue_id_of("t", "trickle"), 10);
    let files = |set: &QLogSet, log: u64| set.log(log).unwrap().read().unwrap().file_count();
    let age = std::time::Duration::from_secs(600);
    let hour = 3_600_000_000i64;
    let reader = set.reader();
    let look = |reader: &super::set::QLogReader, starts: &HashMap<u64, u64>| {
        reader.forget_active_rests();
        let mut asked = Vec::new();
        per_file_pass(reader, log, starts, &mut asked, true);
        asked
    };
    let (mut seq, mut next) = (0u64, HashMap::<u64, u64>::new());
    let mut push = |set: &mut QLogSet, log: u64, pid: u64, at: i64| {
        seq += 1;
        let base = next.entry(pid).or_insert(0u64);
        write_one(set, log, seq, pid, *base, at);
        *base += 1;
        set.sync().unwrap();
    };

    // A message now and then over ten "hours", three partitions, all live:
    // a retention pass and an idle pass after each, as on a node.
    let live: HashMap<u64, u64> = [(10, 0), (11, 0), (12, 0)].into();
    for h in 0..10i64 {
        push(&mut set, log, 10 + (h as u64 % 3), 1_000 + h * hour);
        look(&reader, &live);
        set.idle_pass(1_000 + (h + 1) * hour, age).unwrap();
    }
    assert_eq!(files(&set, log), 1, "ten quiet hours made no file");

    // Partition 11's first message expires: its watermark passes the record.
    let mut starts = live.clone();
    starts.insert(11, 1);
    let asked = look(&reader, &starts);
    assert!(asked.contains(&11), "{asked:?}");
    set.idle_pass(1_000 + 11 * hour, age).unwrap();
    assert_eq!(
        files(&set, log),
        2,
        "one dead message: sealed for retention"
    );
    // The request went with the file: the new active one is not sealed for it.
    push(&mut set, log, 12, 1_000 + 11 * hour);
    look(&reader, &live);
    set.idle_pass(1_000 + 13 * hour, age).unwrap();
    assert_eq!(files(&set, log), 2, "a new file, nothing dead in it");

    // Size, on a log of its own: live messages of one instant, until the
    // file holds an eighth of a full one. Young, it is never sealed; aged, it
    // is sealed once it has that much, and not before.
    let steady = set.log_id_for(QLogSet::queue_id_of("t", "steady"), 20);
    let at = 1_000 + 20 * hour;
    let bytes = |set: &QLogSet| set.log(steady).unwrap().read().unwrap().bytes();
    let mut small_and_aged_stayed = false;
    loop {
        push(&mut set, steady, 20, at);
        set.idle_pass(at + 1_000_000, age).unwrap();
        assert_eq!(files(&set, steady), 1, "a young file is never sealed");
        if bytes(&set) >= full / SEAL_MIN_FRACTION {
            break;
        }
        if !small_and_aged_stayed {
            set.idle_pass(at + hour, age).unwrap();
            assert_eq!(files(&set, steady), 1, "aged, small, nothing dead");
            small_and_aged_stayed = true;
        }
    }
    assert!(small_and_aged_stayed);
    set.idle_pass(at + hour, age).unwrap();
    assert_eq!(files(&set, steady), 2, "aged, an eighth of a file: sealed");
    // And the trickle log next to it, still small, was left alone.
    assert_eq!(files(&set, log), 2);
}

/// How many retired log directories (`q<id>.dead...`) `root` holds.
fn retired_dirs(root: &std::path::Path) -> usize {
    std::fs::read_dir(root)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().contains(".dead"))
        .count()
}

/// An empty log's directory leaves its name in one step, so a stop between
/// that and the deletion leaves nothing a start can take for a log that lost
/// its records. (Jepsen, rows matrix, power loss: the deletion in place
/// stopped half-way on the test's filesystem, the directory stayed with no
/// file in it, and every node refused to start: "it ends at seq 0, below seq
/// 5, which this node fsync'd and applied".)
#[test]
fn a_stop_in_the_middle_of_removing_an_empty_log_leaves_a_node_that_starts() {
    use super::set::QLogSet;
    let td = TmpDir::new("idle-retire");
    let root = td.path().join("qlog");
    let q = QLogSet::queue_id_of("t", "quiet");
    let other = QLogSet::queue_id_of("t", "busy");
    let (log, keep) = {
        let mut set = QLogSet::new(root.clone(), QLogOptions::testing(1 << 20));
        set.reopen_all().unwrap();
        set.set_recovery_floor(u64::MAX);
        let log = set.log_id_for(q, 10);
        let keep = set.log_id_for(other, 11);
        for i in 0..3u64 {
            write_one(&mut set, log, i + 1, 10, i, 1_000);
        }
        write_one(&mut set, keep, 4, 11, 0, 1_000);
        set.sync().unwrap();
        let now = 1_000 + 3_600_000_000;
        assert!(drain_gone(&mut set, log, now) > 0);
        (log, keep)
    };
    // The process stops right after the rename: the directory has its
    // retired name and still holds its (empty) active file.
    let dir = root.join(format!("q{log}"));
    assert!(dir.is_dir(), "the empty log is still there");
    std::fs::rename(&dir, root.join(format!("q{log}.dead"))).unwrap();

    // The store recorded seq 3 for that log at its last durable point.
    let recorded =
        |id: u64| -> std::io::Result<Option<u64>> { Ok(if id == log { Some(3) } else { None }) };
    let mut set = QLogSet::new(root.clone(), QLogOptions::testing(1 << 20));
    set.reopen_all().unwrap();
    set.check_tails(recorded)
        .expect("a retired log is not a truncated one");
    assert_eq!(retired_dirs(&root), 0, "the start swept it");
    let ids = set.reader().log_ids();
    assert!(!ids.contains(&log) && ids.contains(&keep), "{ids:?}");

    // The queue is written again, goes quiet again, and its log is retired
    // while an older retired directory of it is still on disk.
    set.set_recovery_floor(u64::MAX);
    write_one(&mut set, log, 9, 10, 3, 2_000);
    set.sync().unwrap();
    std::fs::create_dir(root.join(format!("q{log}.dead"))).unwrap();
    let now = 2_000 + 3_600_000_000;
    assert!(drain_gone(&mut set, log, now) > 0);
    let reader = set.reader();
    set.idle_pass(now, std::time::Duration::from_secs(600))
        .unwrap();
    assert!(!root.join(format!("q{log}")).exists());
    assert!(!reader.log_ids().contains(&log));
    drop(set);

    // A directory emptied IN PLACE is not one of these: it is what a log
    // that lost its files looks like, and the guard still refuses it.
    std::fs::create_dir(root.join(format!("q{log}"))).unwrap();
    let mut set = QLogSet::new(root.clone(), QLogOptions::testing(1 << 20));
    set.reopen_all().unwrap();
    let err = set
        .check_tails(recorded)
        .expect_err("an emptied log is refused");
    assert!(err.to_string().contains("it ends at seq 0"), "{err}");
}

#[test]
fn idle_pass_never_removes_shared_logs() {
    use super::set::QLogSet;
    let td = TmpDir::new("idle-shared");
    let root = td.path().join("qlog");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join(super::set::SHARDS_FILE), "2\n").unwrap();
    let mut set = QLogSet::new(root.clone(), QLogOptions::testing(1 << 20));
    set.reopen_all().unwrap();
    set.set_recovery_floor(u64::MAX);
    let q = QLogSet::queue_id_of("t", "x");
    let log = set.log_id_for(q, 1);
    write_one(&mut set, log, 1, 1, 0, 1_000);
    set.sync().unwrap();
    // The queue is gone and its data aged: sealed, reclaimed, the log empty.
    assert!(drain_gone(&mut set, log, 1_000 + 3_600_000_000) > 0);
    let reader = set.reader();
    set.idle_pass(1_000 + 3_600_000_000, std::time::Duration::from_secs(1))
        .unwrap();
    assert!(root.join(format!("q{log}")).is_dir(), "a shared log stays");
    // remove() of a queue in a shared directory leaves the log alone.
    set.remove("t", "x");
    assert!(reader.log_ids().contains(&log));
}

#[test]
fn pooled_sync_covers_many_logs() {
    use super::set::QLogSet;
    let td = TmpDir::new("pooled-sync");
    let root = td.path().join("qlog");
    let mut set = QLogSet::new(root, QLogOptions::testing_durable(1 << 20, Fsync::Data));
    // Eight logs: one fsynced inline, seven through the pool (kept small, the
    // parallel test run shares one fd limit).
    for q in 0..8u64 {
        let qid = QLogSet::queue_id_of("t", &format!("q{q}"));
        let log = set.log_id_for(qid, 1);
        write_one(&mut set, log, q + 1, 1, 0, 1_000);
    }
    set.sync().unwrap();
    assert_eq!(set.durable_seq(), 8);
}

#[test]
fn reclaim_step_unlinks_every_dead_file_and_caps_rewrites() {
    // Many sealed files: pid 10 fills the first half, pid 11 the second, and
    // a few files mix both.
    let td = TmpDir::new("reclaim-step");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    for i in 0..40u64 {
        let pid = if i < 20 { 10 } else { 11 };
        append_one(&mut q, i + 1, pid, i % 20, 10_000 + i as i64);
    }
    let before = q.file_count();
    assert!(before >= 6);
    // pid 10 expired, pid 11 live: the pid-10 files are wholly dead.
    let mut starts = std::collections::HashMap::new();
    starts.insert(10, u64::MAX);
    starts.insert(11, 0);
    // One step, no rewrites allowed: every wholly dead file goes at once.
    let step = q.reclaim_step(&starts, usize::MAX, false).unwrap();
    assert_eq!(step.compacted, 0, "no rewrite without the budget");
    assert!(step.changed >= 2, "several dead files unlinked in one step");
    assert!(q.file_count() < before);
    for offset in 0..20 {
        assert!(
            q.read_payload(11, offset).unwrap().is_some(),
            "live pid 11 survives"
        );
    }
}

// ---------------------------------------------------------------------------
// Per-file retention (2026-09-28): a file is judged by the partitions in it
// ---------------------------------------------------------------------------

/// A per-queue set of small files: `n` one-message records into one log, the
/// pids cycling through `pids`, each pid's offsets counting up from 0.
fn per_file_set(
    tag: &str,
    file_bytes: u64,
    pids: &[u64],
    n: u64,
) -> (TmpDir, super::set::QLogSet, u64) {
    use super::set::QLogSet;
    let td = TmpDir::new(tag);
    let mut set = QLogSet::new(td.path().join("qlog"), QLogOptions::testing(file_bytes));
    set.reopen_all().unwrap();
    set.set_recovery_floor(u64::MAX);
    let log = set.log_id_for(QLogSet::queue_id_of("t", "per-file"), pids[0]);
    // Stamped now: the active file is young, so a retention pass looks only
    // at the sealed files (an aged active file is looked at as well,
    // `QLogReader::judge_active`), and these tests count its lookups.
    let now = super::wall_now_us();
    let mut next = std::collections::HashMap::new();
    for i in 0..n {
        let pid = pids[i as usize % pids.len()];
        let base = next.entry(pid).or_insert(0u64);
        write_one(&mut set, log, i + 1, pid, *base, now + i as i64);
        *base += 1;
    }
    set.sync().unwrap();
    (td, set, log)
}

fn unlimited_budget() -> super::set::ReclaimBudget {
    super::set::ReclaimBudget {
        files: usize::MAX,
        lookups: usize::MAX,
        deadline: std::time::Instant::now() + std::time::Duration::from_secs(60),
        rewrites: 1,
        rewrite_grace: std::time::Duration::ZERO,
    }
}

/// One pass over `log`, the watermarks from `starts` (a pid absent is gone);
/// every pid the pass asks about is appended to `asked`. `rewrite`: whether the
/// pass may rewrite a mixed file (and so sample live files to find one).
fn per_file_pass(
    reader: &super::set::QLogReader,
    log: u64,
    starts: &std::collections::HashMap<u64, u64>,
    asked: &mut Vec<u64>,
    rewrite: bool,
) -> super::ReclaimProgress {
    let mut live_start = |pid: u64| -> std::io::Result<Option<u64>> {
        asked.push(pid);
        Ok(starts.get(&pid).copied())
    };
    let mut budget = super::set::ReclaimBudget {
        rewrites: usize::from(rewrite),
        ..unlimited_budget()
    };
    reader
        .reclaim_log(log, &mut live_start, &mut budget)
        .unwrap()
}

fn sealed_files(set: &super::set::QLogSet, log: u64) -> usize {
    set.log(log).unwrap().read().unwrap().file_count() - 1
}

#[test]
fn per_file_retention_asks_only_for_the_partitions_in_its_files() {
    use std::collections::HashMap;
    let (_td, set, log) = per_file_set("per-file-ask", 300, &[1, 2, 3], 24);
    let reader = set.reader();
    let before = sealed_files(&set, log);
    assert!(before >= 4, "several sealed files, got {before}");

    // All live: each file stops at its first partition run, one lookup each.
    let live: HashMap<u64, u64> = [(1, 0), (2, 0), (3, 0)].into();
    let mut asked = Vec::new();
    let p = per_file_pass(&reader, log, &live, &mut asked, false);
    assert_eq!((p.changed, p.examined), (0, before));
    assert_eq!(asked.len(), before, "one lookup per live file");
    assert!(
        asked.iter().all(|pid| [1, 2, 3].contains(pid)),
        "only partitions with records in the files are looked up: {asked:?}"
    );
    // A pass that may rewrite also samples each live file for dead bytes: a
    // few more lookups per file (at most its distinct partitions here), still
    // only partitions that are in the files.
    let mut asked = Vec::new();
    let p = per_file_pass(&reader, log, &live, &mut asked, true);
    assert_eq!(p.changed, 0);
    assert!(
        asked.len() <= before * 4,
        "{} lookups for {before} files",
        asked.len()
    );
    assert!(asked.iter().all(|pid| [1, 2, 3].contains(pid)));

    // pid 1 expired: files holding only pid 1 go, the others move past it.
    let mut one_gone = live.clone();
    one_gone.insert(1, u64::MAX);
    let mut asked = Vec::new();
    let p = per_file_pass(&reader, log, &one_gone, &mut asked, false);
    assert!(asked.iter().filter(|pid| **pid == 1).count() <= before);
    let left = sealed_files(&set, log);
    assert_eq!(left, before - p.changed);

    // Nothing changed since: every file resumes at its first live record, so
    // the pass asks one partition per file and never pid 1 again.
    let mut asked = Vec::new();
    let p = per_file_pass(&reader, log, &one_gone, &mut asked, false);
    assert_eq!((p.changed, p.examined), (0, left));
    assert_eq!(asked.len(), left, "one lookup per file: {asked:?}");
    assert!(!asked.contains(&1), "a dead run is never looked up again");

    // Every partition gone: every sealed file goes, the active file stays.
    let mut asked = Vec::new();
    let mut changed = 0;
    loop {
        let p = per_file_pass(&reader, log, &HashMap::new(), &mut asked, true);
        changed += p.changed;
        if !p.more {
            break;
        }
    }
    assert_eq!(changed, left);
    assert_eq!(sealed_files(&set, log), 0);
}

#[test]
fn per_file_retention_rewrites_mixed_files_and_keeps_their_live_records() {
    use std::collections::HashMap;
    // Bigger files, so every sealed file mixes pid 10 and pid 11.
    let (_td, set, log) = per_file_set("per-file-rewrite", 1200, &[10, 11], 40);
    let reader = set.reader();
    assert!(sealed_files(&set, log) >= 2);
    let bytes_before = set.log(log).unwrap().read().unwrap().bytes();
    let starts: HashMap<u64, u64> = [(10, u64::MAX), (11, 0)].into();
    let mut rewrites = 0;
    let mut passes = 0;
    loop {
        let p = per_file_pass(&reader, log, &starts, &mut Vec::new(), true);
        assert!(p.compacted <= 1, "one rewrite per pass");
        rewrites += p.compacted;
        passes += 1;
        if p.changed == 0 && !p.more {
            break;
        }
        assert!(passes < 64, "retention never settled");
    }
    assert!(
        rewrites >= 2,
        "the mixed files were rewritten, got {rewrites}"
    );
    let q = set.log(log).unwrap();
    let q = q.read().unwrap();
    assert!(
        q.bytes() < bytes_before,
        "the expired records released bytes"
    );
    for offset in 0..20 {
        assert!(
            q.read_payload(11, offset).unwrap().is_some(),
            "live pid 11 offset {offset} survives"
        );
    }
    let active = q.files().last().unwrap().id;
    let sealed_pid10 = (0..20)
        .filter_map(|offset| q.locate(10, offset))
        .filter(|loc| loc.file_id != active)
        .count();
    assert_eq!(
        sealed_pid10, 0,
        "no expired pid 10 record is left in a sealed file"
    );
}

/// 2026-12-18: a mixed file is copied forward only once it has stayed worth
/// rewriting for the budget's `rewrite_grace`. Where partitions expire by the
/// same clock (segment mode's dedup window), a file is mixed only for the
/// seconds their watermarks take to pass it, then dies whole: the copy read
/// and wrote tens of MiB of records dead moments later (VM run fixA300, ~1.2
/// GB/min read on every node from the minute retention started).
fn grace_pass(
    reader: &super::set::QLogReader,
    log: u64,
    starts: &std::collections::HashMap<u64, u64>,
    grace: std::time::Duration,
) -> (usize, usize) {
    let mut live_start =
        |pid: u64| -> std::io::Result<Option<u64>> { Ok(starts.get(&pid).copied()) };
    let mut budget = super::set::ReclaimBudget {
        rewrites: 64,
        rewrite_grace: grace,
        ..unlimited_budget()
    };
    let (mut changed, mut compacted) = (0, 0);
    for _ in 0..256 {
        let p = reader
            .reclaim_log(log, &mut live_start, &mut budget)
            .unwrap();
        changed += p.changed;
        compacted += p.compacted;
        if !p.more {
            break;
        }
    }
    (changed, compacted)
}

#[test]
fn a_file_mixed_for_less_than_the_grace_dies_whole_without_a_copy() {
    use std::collections::HashMap;
    let (_td, set, log) = per_file_set("per-file-grace", 1200, &[10, 11], 40);
    let reader = set.reader();
    assert!(sealed_files(&set, log) >= 2);
    let grace = std::time::Duration::from_secs(30);
    // pid 10 expired, pid 11 live: every sealed file is mixed, just now.
    let half: HashMap<u64, u64> = [(10, u64::MAX), (11, 0)].into();
    let (_, compacted) = grace_pass(&reader, log, &half, grace);
    assert_eq!(
        compacted, 0,
        "a file mixed for less than the grace was copied"
    );
    // pid 11 expires inside the grace: the files die whole, nothing copied.
    let (_, compacted) = grace_pass(&reader, log, &HashMap::new(), grace);
    assert_eq!(compacted, 0);
    assert_eq!(sealed_files(&set, log), 0, "the files that died whole went");
}

#[test]
fn a_file_still_mixed_after_the_grace_is_rewritten() {
    use std::collections::HashMap;
    let (_td, set, log) = per_file_set("per-file-grace-past", 1200, &[10, 11], 40);
    let reader = set.reader();
    let grace = std::time::Duration::from_millis(300);
    let half: HashMap<u64, u64> = [(10, u64::MAX), (11, 0)].into();
    assert_eq!(grace_pass(&reader, log, &half, grace).1, 0);
    std::thread::sleep(grace + std::time::Duration::from_millis(50));
    let (_, compacted) = grace_pass(&reader, log, &half, grace);
    assert!(
        compacted >= 1,
        "a file mixed past the grace was never rewritten"
    );
    let q = set.log(log).unwrap();
    let q = q.read().unwrap();
    for offset in 0..20 {
        assert!(
            q.read_payload(11, offset).unwrap().is_some(),
            "live pid 11 offset {offset} survives"
        );
    }
}

/// A pass under a backlog may rewrite several files: one per `reclaim_log`
/// call, called again while it has rewrites left, as `reclaim_qlogs` does. A
/// call that picked its rewrite stops judging there, so the next call starts
/// at the next file and no candidate is passed over.
#[test]
fn a_boosted_pass_rewrites_several_mixed_files_one_call_each() {
    use std::collections::HashMap;
    let (_td, set, log) = per_file_set("per-file-boost", 1200, &[10, 11], 80);
    let reader = set.reader();
    let sealed = sealed_files(&set, log);
    assert!(sealed >= 3, "several mixed sealed files, got {sealed}");
    let bytes_before = set.log(log).unwrap().read().unwrap().bytes();
    let starts: HashMap<u64, u64> = [(10, u64::MAX), (11, 0)].into();
    let mut live_start =
        |pid: u64| -> std::io::Result<Option<u64>> { Ok(starts.get(&pid).copied()) };
    let mut budget = super::set::ReclaimBudget {
        rewrites: 3,
        ..unlimited_budget()
    };
    let (mut calls, mut rewritten) = (0, 0);
    loop {
        let p = reader
            .reclaim_log(log, &mut live_start, &mut budget)
            .unwrap();
        assert!(p.compacted <= 1, "one rewrite a call");
        rewritten += p.compacted;
        calls += 1;
        if p.compacted == 0 || budget.rewrites == 0 || budget.spent() {
            break;
        }
        assert!(calls < 16, "the pass never stopped");
    }
    assert_eq!(
        rewritten, 3,
        "the pass used its three rewrites in {calls} calls"
    );
    assert_eq!(budget.rewrites, 0);
    let q = set.log(log).unwrap();
    let q = q.read().unwrap();
    assert!(q.bytes() < bytes_before, "the rewrites released bytes");
    for offset in 0..40 {
        assert!(
            q.read_payload(11, offset).unwrap().is_some(),
            "live pid 11 offset {offset} survives"
        );
    }
}

/// A per-queue log (rewrite threshold 0, the first dead message) of 12
/// entries, each one live message of pid 7 (`msg` bytes of payload) and its
/// entry record (`entry` bytes of state) under one seq, as the writer groups
/// them. Answers the set, the log, and how many rewrites one pass with a
/// budget of 64 made over the sealed files with every message live.
fn entries_beside_live_messages(
    tag: &str,
    msg: usize,
    entry: usize,
) -> (TmpDir, super::set::QLogSet, u64, usize) {
    use super::{EntryInput, WriteRecord};
    let td = TmpDir::new(tag);
    let mut set = super::set::QLogSet::new(td.path().join("qlog"), QLogOptions::testing(4_000));
    set.reopen_all().unwrap();
    set.set_recovery_floor(u64::MAX);
    let log = set.log_id_for(super::set::QLogSet::queue_id_of("t", "per-file"), 7);
    let now = super::wall_now_us();
    let state = vec![0xE5u8; entry];
    for i in 0..12u64 {
        let seq = i + 1;
        // Noise (xorshift), so the payload codec stores it at its size.
        let mut x = seq.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let p: Vec<u8> = (0..msg)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x >> 24) as u8
            })
            .collect();
        let h = hashes(seq, 1);
        set.write_mixed_for_qid(
            log,
            &[
                WriteRecord::Msg(RecordInput {
                    seq,
                    pid: 7,
                    base_offset: i,
                    count: 1,
                    created_at_us: now + i as i64,
                    txn: None,
                    hashes: &h,
                    payload: &p,
                }),
                WriteRecord::Entry(EntryInput {
                    seq,
                    now_us: now + i as i64,
                    copies: 1,
                    term: 0,
                    entry: &state,
                }),
            ],
        )
        .unwrap();
    }
    set.sync().unwrap();
    let reader = set.reader();
    let starts: std::collections::HashMap<u64, u64> = [(7, 0)].into();
    let mut live_start =
        |pid: u64| -> std::io::Result<Option<u64>> { Ok(starts.get(&pid).copied()) };
    let mut budget = super::set::ReclaimBudget {
        rewrites: 64,
        ..unlimited_budget()
    };
    let mut rewritten = 0;
    for _ in 0..64 {
        let p = reader
            .reclaim_log(log, &mut live_start, &mut budget)
            .unwrap();
        rewritten += p.compacted;
        if p.compacted == 0 {
            break;
        }
    }
    (td, set, log, rewritten)
}

/// A file of raft entries beside a few live messages is worth a rewrite: under
/// the recovery floor its entries are dead, and a rewrite keeps none. Prod,
/// 2026-10-22: a stream query wrote its whole 15 MB state on every commit, and
/// most of a shard's 67 MB files were those entries, held for days by the few
/// messages of a queue kept 2 days beside them, their entries counted as
/// nothing.
#[test]
fn a_file_of_entries_beside_live_messages_is_rewritten() {
    let (_td, set, log, rewritten) = entries_beside_live_messages("per-file-entries", 64, 3_000);
    let q = set.log(log).unwrap();
    let q = q.read().unwrap();
    let sealed = q.file_count() - 1;
    assert!(sealed >= 4, "several sealed files, got {sealed}");
    assert_eq!(rewritten, sealed, "every sealed file was rewritten");
    // Sealed files of ~6.4 KB each kept ~290 bytes; the active one is whole.
    assert!(
        q.bytes() < 2 * 6_400 + sealed as u64 * 400,
        "the entries are gone: {} bytes left",
        q.bytes()
    );
    for offset in 0..12 {
        assert!(
            q.read_payload(7, offset).unwrap().is_some(),
            "live pid 7 offset {offset} survives"
        );
    }
}

/// The other side: a file of live messages with a few entries, as every file of
/// a per-queue log is, stays as it is. Counted alone, its entries would have
/// it copied once for them.
#[test]
fn a_file_of_live_messages_and_a_few_entries_is_left_alone() {
    let (_td, set, log, rewritten) =
        entries_beside_live_messages("per-file-few-entries", 1_500, 100);
    assert!(sealed_files(&set, log) >= 3, "several sealed files");
    assert_eq!(rewritten, 0, "no file was copied for its entries");
}

#[test]
fn per_file_retention_stops_at_its_lookup_budget_and_resumes() {
    let (_td, set, log) = per_file_set("per-file-budget", 300, &[1, 2, 3], 24);
    let reader = set.reader();
    let before = sealed_files(&set, log);
    let mut passes = 0;
    let mut changed = 0;
    loop {
        let mut budget = super::set::ReclaimBudget {
            lookups: 2,
            ..unlimited_budget()
        };
        let mut asked = 0;
        let mut gone = |_pid: u64| -> std::io::Result<Option<u64>> {
            asked += 1;
            Ok(None)
        };
        let p = reader.reclaim_log(log, &mut gone, &mut budget).unwrap();
        assert!(asked <= 2, "the lookup budget was exceeded: {asked}");
        changed += p.changed;
        passes += 1;
        if !p.more {
            break;
        }
        assert!(passes < 200, "retention never finished");
    }
    assert!(passes > 1, "the budget split the work over passes");
    assert_eq!(changed, before);
    assert_eq!(sealed_files(&set, log), 0);
}

// ---------------------------------------------------------------------------
// Drop-behind: the page cache keeps the hot tail
// ---------------------------------------------------------------------------

/// Every byte of `[0, end)` of every file, as `(file id, from, to)` runs
/// merged per file.
fn merged(ranges: &[(u64, u64, u64)]) -> std::collections::BTreeMap<u64, Vec<(u64, u64)>> {
    let mut out: std::collections::BTreeMap<u64, Vec<(u64, u64)>> = Default::default();
    for (id, from, to) in ranges {
        let runs = out.entry(*id).or_default();
        match runs.last_mut() {
            Some(last) if last.1 == *from => last.1 = *to,
            _ => runs.push((*from, *to)),
        }
    }
    out
}

#[test]
fn drop_behind_hands_out_each_cold_byte_once_and_keeps_the_hot_tail() {
    let td = TmpDir::new("drop-behind");
    let (mut q, _) = QLog::open(td.path(), 9, QLogOptions::testing(1024)).unwrap();
    let hot = 1500u64;

    // A log shorter than the hot tail: nothing is cold.
    fill(&mut q, 1, 4);
    let total: u64 = q.files().iter().map(|f| f.bytes).sum();
    assert!(total <= hot, "{total}");
    assert!(q.take_cold_ranges(hot, 0).is_empty());

    // Grow it across several files, taking the cold ranges as a syncer
    // would after each group.
    let mut taken: Vec<(u64, u64, u64)> = Vec::new();
    for i in 4..60u64 {
        append_one(&mut q, i, 1, i, 1_000 + i as i64);
        taken.extend(q.take_cold_ranges(hot, 0));
        // Asked again with nothing new: nothing.
        assert!(q.take_cold_ranges(hot, 0).is_empty());
    }
    assert!(q.file_count() >= 4, "{} files", q.file_count());

    // What was handed out is exactly the log minus its last `hot` bytes:
    // contiguous from the first byte of the first file, never overlapping.
    let files = q.files().to_vec();
    let mut left = hot;
    let mut boundary = (0u64, 0u64);
    for m in files.iter().rev() {
        if m.bytes <= left {
            left -= m.bytes;
            continue;
        }
        boundary = (m.id, m.bytes - left);
        break;
    }
    let runs = merged(&taken);
    for m in &files {
        let want: Vec<(u64, u64)> = if m.id < boundary.0 {
            vec![(0, m.bytes)]
        } else if m.id == boundary.0 {
            vec![(0, boundary.1)]
        } else {
            Vec::new()
        };
        assert_eq!(
            runs.get(&m.id).cloned().unwrap_or_default(),
            want,
            "file {} ({} bytes), boundary {boundary:?}",
            m.id,
            m.bytes
        );
    }

    // Dropping them (a no-op off Linux) never changes what reads return.
    for (id, from, to) in &taken {
        let fd = q.read_fd(*id).unwrap();
        super::fadvise_dontneed(&fd, *from, *to).unwrap();
    }
    for i in 0..60u64 {
        assert_eq!(q.read_payload(1, i).unwrap(), Some(payload(i, 96)));
    }
}

/// 2026-12-22: a sealed file stays in the page cache until its hash sidecar is
/// built, within a bound, and the builder takes the files still there first.
/// Without it a builder that fell behind once read the log from the disk for
/// good.
#[test]
fn drop_behind_waits_for_the_hash_sidecars_within_its_bound() {
    let td = TmpDir::new("drop-behind-side");
    let (mut q, _) = QLog::open(td.path(), 9, QLogOptions::testing(1024)).unwrap();
    let (hot, hold) = (1500u64, 6000u64);
    let len = |q: &QLog| q.files().iter().map(|f| f.bytes).sum::<u64>();
    let mut n = 0u64;
    let mut grow = |q: &mut QLog, to: u64| {
        while len(q) < to {
            append_one(q, n, 1, n, 1_000 + n as i64);
            n += 1;
        }
    };

    // Past the hot tail, every sealed file owes its sidecar: nothing goes.
    grow(&mut q, hot + 3000);
    let first = q.files()[0];
    assert!(first.sealed);
    assert!(q.take_cold_ranges(hot, hold).is_empty(), "dropped unread");

    // Still nothing while the first is being read; it goes once that ends.
    let plan = q.hashside_plan().expect("a file is owed");
    assert!(
        q.take_cold_ranges(hot, hold).is_empty(),
        "dropped under its read"
    );
    plan.run().expect("sidecar");
    drop(plan);
    assert_eq!(
        q.take_cold_ranges(hot, hold),
        vec![(first.id, 0, first.bytes)]
    );

    // No builder: the hold ends `hold` bytes behind the hot tail.
    grow(&mut q, hot + hold + 5000);
    let gone: u64 = q
        .take_cold_ranges(hot, hold)
        .iter()
        .map(|(_, from, to)| to - from)
        .sum();
    assert_eq!(first.bytes + gone, len(&q) - hot - hold);

    // The next file built is one still in the page cache, not the oldest.
    let mark = *q.drop_mark.lock().unwrap();
    let next = q.hashside_plan().expect("files are owed").file_id;
    assert!((next, 0) >= mark, "file {next}, dropped up to {mark:?}");

    // Every one is built in the end, and the usual tail is all that stays.
    while let Some(plan) = q.hashside_plan() {
        plan.run().expect("sidecar");
    }
    q.take_cold_ranges(hot, hold);
    let (id, at) = *q.drop_mark.lock().unwrap();
    let kept: u64 = q
        .files()
        .iter()
        .filter(|m| m.id >= id)
        .map(|m| m.bytes)
        .sum();
    assert_eq!(kept - at, hot);
}

// ---------------------------------------------------------------------------
// Seq points: an entry read starts near its first seq
// ---------------------------------------------------------------------------

fn entry_bytes(seq: u64) -> Vec<u8> {
    payload(seq ^ 0xAB, 150 + (seq % 50) as usize)
}

/// Every window's entry records are exactly the entries in it, whole.
fn check_windows(q: &QLog, last: u64, windows: &[(u64, u64)]) {
    for &(a, b) in windows {
        let got = q.entry_records_between(a, b).unwrap();
        let want: Vec<u64> = (a..b.min(last + 1)).collect();
        assert_eq!(
            got.iter().map(|r| r.seq).collect::<Vec<_>>(),
            want,
            "window {a}..{b}"
        );
        for r in &got {
            assert_eq!(r.entry, entry_bytes(r.seq), "entry {}", r.seq);
            assert_eq!(r.term, 3);
        }
    }
}

#[test]
fn entry_reads_start_at_seq_points_and_agree_with_a_full_scan() {
    use super::{EntryInput, WriteRecord};
    let td = TmpDir::new("seq-points");
    let opts = QLogOptions::testing(512 * 1024);
    const LAST: u64 = 6000;
    {
        let (mut q, _) = QLog::open(td.path(), 5, opts).unwrap();
        for seq in 1..=LAST {
            let h = hashes(seq, 1);
            let p = payload(seq, 100);
            let e = entry_bytes(seq);
            q.write_mixed(&[
                WriteRecord::Msg(RecordInput {
                    seq,
                    pid: 1,
                    base_offset: seq,
                    count: 1,
                    created_at_us: 1,
                    txn: None,
                    hashes: &h,
                    payload: &p,
                }),
                WriteRecord::Entry(EntryInput {
                    seq,
                    now_us: seq as i64,
                    copies: 1,
                    term: 3,
                    entry: &e,
                }),
            ])
            .unwrap();
        }
        q.sync().unwrap();
        assert!(q.file_count() >= 3, "{} files", q.file_count());
        let points: usize = q
            .seq_points
            .lock()
            .unwrap()
            .files
            .values()
            .map(Vec::len)
            .sum();
        assert!(
            points > q.file_count(),
            "the writes noted points ({points})"
        );
    }
    let windows = [
        (1, 65),
        (700, 764),
        (2500, 2501),
        (4096, 4160),
        (5990, 6100),
        (1, LAST + 1),
    ];
    // Reopened: no point yet; the first reads fill them in.
    let (q, _) = QLog::open(td.path(), 5, opts).unwrap();
    assert!(q.seq_points.lock().unwrap().files.is_empty());
    check_windows(&q, LAST, &windows);
    assert!(
        !q.seq_points.lock().unwrap().files.is_empty(),
        "reads filled points"
    );
    check_windows(&q, LAST, &windows);

    // Points that no longer hold (a rewrite this log missed) are caught and
    // the files read from their start.
    {
        let mut p = q.seq_points.lock().unwrap();
        for v in p.files.values_mut() {
            for pt in v.iter_mut() {
                pt.1 += 7;
            }
        }
    }
    check_windows(&q, LAST, &windows);
    {
        let mut p = q.seq_points.lock().unwrap();
        for v in p.files.values_mut() {
            for pt in v.iter_mut() {
                pt.0 += 1;
            }
        }
    }
    check_windows(&q, LAST, &windows);
}

// ---------------------------------------------------------------------------
// The next file, created ahead of its roll
// ---------------------------------------------------------------------------

/// The `first_seq` a file's header records.
fn header_first_seq(root: &Path, qid: u64, id: u64) -> u64 {
    let b = std::fs::read(qlog_file(root, qid, id)).unwrap();
    u64::from_le_bytes(b[16..24].try_into().unwrap())
}

#[test]
fn a_roll_takes_the_file_created_ahead_and_writes_its_first_seq() {
    let td = TmpDir::new("precreate");
    let opts = QLogOptions::testing(4096);
    let (mut q, _) = QLog::open(td.path(), 11, opts).unwrap();
    // Past half of the first file: its successor is created in the background.
    let mut seq = 0u64;
    while q.files().last().map_or(0, |f| f.bytes) < 2100 {
        append_one(&mut q, seq, 1, seq, 1_000);
        seq += 1;
    }
    let active = q.active_file_id().unwrap();
    if let Some(j) = q.next_job.take() {
        j.join().unwrap();
    }
    assert!(
        qlog_file(td.path(), 11, active + 1).exists(),
        "created ahead"
    );
    assert_eq!(
        header_first_seq(td.path(), 11, active + 1),
        super::PRECREATED
    );
    // Fill it: the roll takes that file and records the real first seq.
    while q.active_file_id() == Some(active) {
        append_one(&mut q, seq, 1, seq, 1_000);
        seq += 1;
    }
    assert_eq!(q.active_file_id(), Some(active + 1));
    assert_eq!(
        header_first_seq(td.path(), 11, active + 1),
        seq - 1,
        "the roll wrote the seq of the record it was made for"
    );
    for i in 0..seq {
        assert_eq!(q.read_payload(1, i).unwrap(), Some(payload(i, 96)));
    }
    // Several rolls later, a reopen reads everything and keeps no file ahead.
    for _ in 0..200 {
        append_one(&mut q, seq, 1, seq, 1_000);
        seq += 1;
    }
    drop(q);
    let (q, rep) = QLog::open(td.path(), 11, opts).unwrap();
    assert!(!rep.truncated_tail);
    assert_eq!(rep.records, seq);
    assert!(q.files().iter().all(|f| f.first_seq != super::PRECREATED));
    for i in 0..seq {
        assert_eq!(q.read_payload(1, i).unwrap(), Some(payload(i, 96)));
    }
}

#[test]
fn open_drops_a_newest_file_that_was_never_taken() {
    for zeros in [false, true] {
        let td = TmpDir::new("precreated-left");
        let opts = QLogOptions::testing(1 << 20);
        let locs;
        {
            let (mut q, _) = QLog::open(td.path(), 12, opts).unwrap();
            locs = fill(&mut q, 3, 5);
        }
        // A crash left the file created ahead (or one whose header never
        // reached the disk) behind the active one.
        let next = locs.last().unwrap().file_id + 1;
        let mut h = [0u8; 32];
        if !zeros {
            h[0..8].copy_from_slice(b"QNQLOG1\0");
            h[8..16].copy_from_slice(&next.to_le_bytes());
            h[16..24].copy_from_slice(&super::PRECREATED.to_le_bytes());
        }
        std::fs::write(qlog_file(td.path(), 12, next), h).unwrap();
        let (mut q, rep) = QLog::open(td.path(), 12, opts).unwrap();
        assert!(!qlog_file(td.path(), 12, next).exists(), "dropped");
        assert_eq!(q.active_file_id(), Some(next - 1));
        assert_eq!(rep.records, 5);
        assert_eq!(rep.max_seq, 4, "the durable tail is the real one");
        // The log goes on where it was.
        append_one(&mut q, 5, 3, 5, 1_005);
        for i in 0..6u64 {
            assert_eq!(q.read_payload(3, i).unwrap(), Some(payload(i, 96)));
        }
    }
}

/// A retention pass drops a dead file from the log under the lock and unlinks
/// it after: in between it is renamed out of the log's names, so an open (a
/// live truncation reopens the log) never reads it back, and open removes it.
#[test]
fn a_dropped_file_waits_for_its_unlink_out_of_the_logs_names() {
    let td = TmpDir::new("graveyard");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    fill(&mut q, 4, 16);
    let mut sealed: Vec<u64> = q
        .files()
        .iter()
        .filter(|f| f.sealed)
        .map(|f| f.id)
        .collect();
    sealed.sort_unstable();
    let victim = sealed[0];
    let dir = super::queue_dir(td.path(), 1);
    let (n, doomed) = q.take_dead_files(|m| m.id == victim);
    assert_eq!(n, 1);
    assert!(
        !qlog_file(td.path(), 1, victim).exists(),
        "renamed out of the log's names"
    );
    assert!(
        doomed
            .iter()
            .any(|p| p.to_string_lossy().ends_with(".qlog.dead")),
        "{doomed:?}"
    );
    // A reopen before the unlink: the file is not read back, and it is gone.
    drop(q);
    let (q2, _) = QLog::open(td.path(), 1, opts).unwrap();
    assert!(!q2.files().iter().any(|f| f.id == victim), "not read back");
    let left: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| n.ends_with(".dead"))
        .collect();
    assert!(left.is_empty(), "open removed the graveyard: {left:?}");
    // The deferred unlink of what is already gone is a no-op.
    QLog::remove_reclaimed(&dir, &doomed, true).unwrap();
}

// ---------------------------------------------------------------------------
// The cross-file directory (`dirx`)
// ---------------------------------------------------------------------------

/// Run directory maintenance on `q` until nothing is due; the steps taken.
fn dirx_settle(q: &mut QLog) -> usize {
    let mut steps = 0;
    while let Some(plan) = q.dirx_plan() {
        let built = plan.run().expect("directory step");
        q.dirx_install(super::dirx::Run::open(&built.path).expect("open the run"));
        steps += 1;
        assert!(steps < 10_000, "directory maintenance never settles");
    }
    if q.dirx_has_dead_runs() {
        q.dirx_gc();
    }
    steps
}

/// What a log answers for every offset of `pids` up to `upto`, plus its
/// answers to a grid of searches by time, a claim walk of each partition, and
/// the dedup reads of its committed records (whole and by band).
#[allow(clippy::type_complexity)]
fn dirx_answers(
    q: &QLog,
    pids: &[u64],
    upto: u64,
) -> (
    Vec<Option<Vec<u8>>>,
    Vec<Option<(u64, u64)>>,
    Vec<Vec<(u64, u64, i64)>>,
    Vec<Vec<(u64, u64, i64, Vec<u8>)>>,
) {
    let mut reads = Vec::new();
    let mut befores = Vec::new();
    let mut walks = Vec::new();
    let mut dedup = Vec::new();
    for &pid in pids {
        for (from, end) in [
            (0, u64::MAX),
            (0, upto / 2),
            (2, upto),
            (upto / 3, u64::MAX),
            (upto, u64::MAX),
        ] {
            let frames = q.committed_frames(pid, from, end, true).expect("frames");
            dedup.push(
                frames
                    .into_iter()
                    .map(|f| (f.base_offset, f.end, f.created_at_us, f.hashes))
                    .collect(),
            );
        }
        for bands in [
            vec![(0, 0)],
            vec![(3, 9), (upto / 2, upto / 2 + 5)],
            vec![(upto / 3, u64::MAX - 1)],
        ] {
            for end in [upto, u64::MAX] {
                let frames = q
                    .committed_hashes_in_bands(pid, &bands, end)
                    .expect("bands");
                dedup.push(
                    frames
                        .into_iter()
                        .map(|f| (f.base_offset, f.end, f.created_at_us, f.hashes.to_vec()))
                        .collect(),
                );
            }
        }
    }
    for &pid in pids {
        for off in 0..upto {
            reads.push(q.read_payload(pid, off).expect("read"));
            let loc = q.locate(pid, off);
            let rec = q.locate_record(pid, off);
            assert_eq!(loc.is_some(), rec.is_some());
        }
        for high in [0, 1, 3, upto / 2, upto, u64::MAX] {
            for before in [0i64, 10_050, 10_200, 10_390, i64::MAX] {
                befores.push(
                    q.record_before(pid, high, before)
                        .map(|r| (r.base_offset, r.end)),
                );
            }
        }
        for from in [0, 2, upto / 3] {
            let mut walk = Vec::new();
            q.claim_walk(pid, from, u64::MAX, false, &mut |base, end, created, _| {
                walk.push((base, end, created));
                true
            })
            .expect("walk");
            walks.push(walk);
        }
    }
    hints_agree(q, pids, upto);
    candidates_agree(q, pids, upto);
    (reads, befores, walks, dedup)
}

/// The committed records of `pid` as a walk found them before 2026-12-18:
/// every sealed file's index asked, newest first, as `(base, end, file)`.
fn committed_by_every_file(q: &QLog, pid: u64, from: u64, end: u64) -> Vec<(u64, u64, u64)> {
    let mut cand = std::collections::BTreeMap::new();
    if let Some(active) = q.active_index.file_id() {
        for r in q.active_index.records_of_from(pid, from) {
            if r.end <= end {
                cand.entry(r.base_offset).or_insert((r.end, active));
            }
        }
    }
    for (file_id, view) in q.sealed.iter().rev() {
        let recs = view.records_of(pid);
        let all_below = !recs.is_empty() && recs.iter().all(|r| r.end <= from);
        for r in recs {
            if r.end > from && r.end <= end {
                cand.entry(r.base_offset).or_insert((r.end, *file_id));
            }
        }
        if all_below {
            break;
        }
    }
    cand.into_iter().map(|(b, (e, f))| (b, e, f)).collect()
}

/// The walk that asks only the files the directory names finds every record,
/// in the same file, that asking every file found.
fn candidates_agree(q: &QLog, pids: &[u64], upto: u64) {
    for &pid in pids {
        for from in [0, 1, 2, upto / 3, upto / 2, upto] {
            for end in [0, 1, upto / 2, upto, u64::MAX] {
                let got: Vec<(u64, u64, u64)> = q
                    .committed_candidates(pid, from, end)
                    .into_iter()
                    .map(|(b, (f, r))| (b, r.end, f))
                    .collect();
                assert_eq!(
                    got,
                    committed_by_every_file(q, pid, from, end),
                    "pid {pid} from {from} end {end}"
                );
            }
        }
    }
}

/// A hint only says where to look first: from every sealed file, from the
/// active one and from ids no file has, a hinted lookup of every offset
/// answers what the plain one does (a walk's forward search through the
/// directory, [`QLog::locate_forward`], decides nothing by itself).
fn hints_agree(q: &QLog, pids: &[u64], upto: u64) {
    // Every fourth sealed file and the two at each end: the fixture has more
    // than a hundred, and the walk's hint is any of them.
    let sealed: Vec<u64> = q.sealed.keys().copied().collect();
    let newest = sealed.last().copied().unwrap_or(0);
    let mut hints: Vec<u64> = sealed
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 4 == 0 || *i < 2 || *i + 2 >= sealed.len())
        .map(|(_, id)| *id)
        .collect();
    hints.extend([0, newest + 1, newest + 1_000]);
    hints.extend(q.active_index.file_id());
    for &pid in pids {
        for off in 0..upto {
            let plain = q
                .locate_record(pid, off)
                .map(|(file, r)| (file, r.base_offset, r.end));
            for &hint in &hints {
                let hinted = q
                    .locate_record_hinted(pid, off, Some(hint))
                    .map(|(file, r)| (file, r.base_offset, r.end));
                assert_eq!(hinted, plain, "pid {pid} offset {off} from file {hint}");
            }
        }
    }
}

/// The directory only ever says WHICH file to ask: every lookup answers what
/// the per-file probes answered, before a run exists, with runs, after they
/// are merged, after a reopen, with a run lost, and after retention has
/// removed and rewritten files.
#[test]
fn the_directory_answers_exactly_what_the_files_answer() {
    let td = TmpDir::new("dirx");
    let opts = QLogOptions::testing(300);
    let pids = [3u64, 4, 5, 6, 9];
    let (mut q, _) = QLog::open(td.path(), 77, opts).unwrap();
    // 3 and 4 are written all the time, 5 in bursts, 6 once in a while, 9
    // twice in the whole log.
    let mut next = std::collections::HashMap::<u64, u64>::new();
    for i in 0..420u64 {
        let pid = match i {
            _ if i == 17 || i == 401 => 9,
            _ if i % 41 == 0 => 6,
            _ if (i / 30) % 3 == 1 && i % 2 == 0 => 5,
            _ if i % 2 == 0 => 3,
            _ => 4,
        };
        let base = *next.entry(pid).and_modify(|b| *b += 1).or_insert(0);
        append_one(&mut q, i + 1, pid, base, 10_000 + i as i64);
    }
    let upto = 220;
    let files = q.file_count();
    assert!(files > 100, "the fixture needs many files, got {files}");
    assert_eq!(q.dirx_stats().0, 0, "no run before maintenance");

    let truth = dirx_answers(&q, &pids, upto);
    assert!(truth.0.iter().filter(|r| r.is_some()).count() >= 400);

    // Runs for the sealed files, merged as they pile up.
    let steps = dirx_settle(&mut q);
    let (runs, uncovered) = q.dirx_stats();
    assert!(steps > files / super::dirx::BUILD_MAX, "{steps} steps");
    assert!(runs >= 1 && runs < super::dirx::FANOUT + 2, "{runs} runs");
    assert!(
        uncovered < super::dirx::BATCH,
        "{uncovered} files outside any run"
    );
    assert_eq!(dirx_answers(&q, &pids, upto), truth, "with the directory");

    // More appends: the new files are outside every run until the next pass.
    for i in 420..440u64 {
        let base = *next.entry(3).and_modify(|b| *b += 1).or_insert(0);
        append_one(&mut q, i + 1, 3, base, 10_000 + i as i64);
    }
    let truth = dirx_answers(&q, &pids, upto);
    dirx_settle(&mut q);
    assert_eq!(dirx_answers(&q, &pids, upto), truth, "after more files");
    let runs_before = q.dirx_stats().0;
    drop(q);

    // A reopen finds the runs; a damaged one is dropped and built again.
    let (q, _) = QLog::open(td.path(), 77, opts).unwrap();
    assert_eq!(q.dirx_stats().0, runs_before);
    assert_eq!(dirx_answers(&q, &pids, upto), truth, "after a reopen");
    let victim = q.dirx[0].path().to_path_buf();
    drop(q);
    let mut bytes = std::fs::read(&victim).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0x5A;
    std::fs::write(&victim, &bytes).unwrap();
    let (mut q, _) = QLog::open(td.path(), 77, opts).unwrap();
    q.check_all_indexes().unwrap();
    assert!(!victim.exists(), "a damaged run is removed at open");
    assert_eq!(q.dirx_stats().0, runs_before - 1);
    assert_eq!(dirx_answers(&q, &pids, upto), truth, "with a run lost");
    assert!(dirx_settle(&mut q) >= 1, "the hole is filled");
    assert_eq!(q.dirx_stats().1 < super::dirx::BATCH, true);
    assert_eq!(dirx_answers(&q, &pids, upto), truth, "with the run rebuilt");

    // Retention: partition 4 is gone entirely, partition 3 below offset 60,
    // the rest stays. Files die and are rewritten under the runs; a lookup
    // still answers what the files hold.
    let mut starts = std::collections::HashMap::new();
    starts.insert(4, u64::MAX);
    starts.insert(3, 60);
    for pid in [5u64, 6, 9] {
        starts.insert(pid, 0);
    }
    assert!(reclaim_all(&mut q, &starts) > 0);
    // Runs built before retention name files it removed or rewrote since.
    candidates_agree(&q, &pids, upto);
    for off in 0..upto {
        assert_eq!(q.read_payload(4, off).unwrap(), None, "pid 4 offset {off}");
        let want = truth.0[off as usize].clone();
        let got = q.read_payload(3, off).unwrap();
        if off >= 60 {
            assert_eq!(got, want, "pid 3 offset {off} is retained");
        } else {
            assert_eq!(got, None, "pid 3 offset {off} is below its watermark");
        }
    }
    for (i, pid) in pids.iter().enumerate().skip(2) {
        for off in 0..upto {
            assert_eq!(
                q.read_payload(*pid, off).unwrap(),
                truth.0[i * upto as usize + off as usize],
                "pid {pid} offset {off}"
            );
        }
    }
    dirx_settle(&mut q);
    assert!(!q.dirx_has_dead_runs());
    candidates_agree(&q, &pids, upto);
    for off in 60..upto {
        assert_eq!(
            q.read_payload(3, off).unwrap(),
            truth.0[off as usize],
            "pid 3 offset {off} after the directory caught up"
        );
    }
}

/// 2026-12-18: a partition written long ago is read from the files that hold
/// it, not from every sealed file. A dedup seed reads a partition's committed
/// records (`segment` mode seeds each partition its filter forgot, when a push
/// touches it again), and each asked every sealed file's index: 30,000 seeds a
/// second over 700 files took 60% of the planner and stalled the pushes (VMs,
/// 10M partitions at 3M msg/s). A "maybe" of its filter reads by band, the
/// same walk.
#[test]
fn a_partition_written_long_ago_is_read_only_from_the_files_that_hold_it() {
    use super::index::SPANS_ASKED;
    let td = TmpDir::new("dirx-seed");
    let (mut q, _) = QLog::open(td.path(), 77, QLogOptions::testing(300)).unwrap();
    // Partition 9 is written once, first; partition 3 then fills the files.
    append_one(&mut q, 1, 9, 0, 10_000);
    for i in 0..400u64 {
        append_one(&mut q, i + 2, 3, i, 10_001 + i as i64);
    }
    let files = q.file_count();
    assert!(files > 100, "the fixture needs many files, got {files}");
    dirx_settle(&mut q);
    let (runs, uncovered) = q.dirx_stats();
    let asked = |read: &dyn Fn() -> usize| {
        SPANS_ASKED.with(|n| n.set(0));
        let frames = read();
        (frames, SPANS_ASKED.with(|n| n.get()) as usize)
    };
    let (frames, n) = asked(&|| q.committed_frames(9, 0, 1, true).unwrap().len());
    assert_eq!(frames, 1, "the seed finds the partition's one message");
    assert!(
        n <= uncovered + 1,
        "the seed asked {n} of {files} files ({runs} runs, {uncovered} files outside them)"
    );
    let (frames, n) = asked(&|| q.committed_hashes_in_bands(9, &[(0, 0)], 1).unwrap().len());
    assert_eq!(frames, 1, "the band read finds it");
    // Two lookups a file asked: where its records of 9 end, then the band's.
    assert!(
        n <= 2 * (uncovered + 1),
        "the band read asked {n} of {files} files ({runs} runs, {uncovered} files outside them)"
    );
}

/// A log that seals more than a build's worth of files between two passes
/// still merges its runs. With one step a pass every pass built a run and
/// none merged: the runs a lookup steps through grew by one a pass for as
/// long as the load lasted (a 4 KiB-file run on a VM: 79 runs after 80 s).
#[test]
fn a_log_that_seals_many_files_between_two_passes_still_merges_its_runs() {
    use super::dirx::{BATCH, FANOUT};
    use super::set::QLogSet;
    let td = TmpDir::new("dirx-busy");
    let root = td.path().join("qlog");
    let mut set = QLogSet::new(root, QLogOptions::testing(300));
    set.reopen_all().unwrap();
    set.set_recovery_floor(u64::MAX);
    let log = set.log_id_for(QLogSet::queue_id_of("t", "busy"), 10);
    let reader = set.reader();
    // The log's files so far (none before its first write).
    let files = |set: &QLogSet| {
        set.log(log)
            .map_or(0, |l| l.read().expect("qlog poisoned").file_count())
    };
    let (mut seq, mut most, mut passes_with_a_build) = (0u64, 0usize, 0usize);
    for _ in 0..40 {
        let before = files(&set);
        for _ in 0..(6 * BATCH) {
            seq += 1;
            write_one(&mut set, log, seq, 10, seq - 1, 1_000 + seq as i64);
        }
        set.sync().unwrap();
        if files(&set) - before >= BATCH {
            passes_with_a_build += 1;
        }
        let far = std::time::Instant::now() + std::time::Duration::from_secs(60);
        assert!(reader.dirx_maintain(far) >= 1);
        let (runs, uncovered) = reader.dirx_totals();
        assert!(uncovered < BATCH, "{uncovered} files outside any run");
        most = most.max(runs);
    }
    assert_eq!(passes_with_a_build, 40, "every pass had a build due");
    assert!(
        most < 2 * FANOUT,
        "the runs piled up to {most}: a pass built and never merged"
    );
    // Nothing is lost on the way: every message is still found.
    {
        let l = set.log(log).expect("the log");
        let l = l.read().unwrap();
        for off in 0..seq {
            assert!(l.read_payload(10, off).unwrap().is_some(), "offset {off}");
        }
    }
    // A pass with nothing due takes no step.
    let far = std::time::Instant::now() + std::time::Duration::from_secs(60);
    assert_eq!(reader.dirx_maintain(far), 0);
}

/// A sealed file a run covers can be cut back and opened for appends again:
/// a follower drops the tail of its log after a leader change, or after a
/// snapshot (which carries the leader's runs). What is written to that file
/// next, and to the file ids above it, is not in the old run, so the run must
/// not answer for them.
#[test]
fn a_run_never_answers_for_a_file_that_was_cut_back_and_written_again() {
    let td = TmpDir::new("dirx-cut");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 78, opts).unwrap();
    // What the log must hold: (pid, offset) -> the seq it was written at.
    let mut truth = std::collections::HashMap::<(u64, u64), u64>::new();
    let mut next = std::collections::HashMap::<u64, u64>::new();
    let write = |q: &mut QLog,
                 truth: &mut std::collections::HashMap<(u64, u64), u64>,
                 next: &mut std::collections::HashMap<u64, u64>,
                 seq: u64,
                 pid: u64| {
        let base = *next.entry(pid).and_modify(|b| *b += 1).or_insert(0);
        append_one(q, seq, pid, base, 10_000 + seq as i64);
        truth.insert((pid, base), seq);
    };
    for seq in 1..=240u64 {
        write(&mut q, &mut truth, &mut next, seq, 3 + seq % 2);
    }
    let check = |q: &QLog, truth: &std::collections::HashMap<(u64, u64), u64>, when: &str| {
        for pid in [3u64, 4, 7] {
            for off in 0..200u64 {
                let want = truth.get(&(pid, off)).map(|seq| payload(*seq, 96));
                assert_eq!(
                    q.read_payload(pid, off).unwrap(),
                    want,
                    "pid {pid} offset {off} {when}"
                );
            }
        }
    };
    dirx_settle(&mut q);
    let (runs, uncovered) = q.dirx_stats();
    assert!(
        runs >= 1 && uncovered < super::dirx::BATCH,
        "{runs} runs, {uncovered} files outside"
    );
    check(&q, &truth, "with the runs");

    // The log loses everything from seq 121 on: the cut falls in a file a
    // run covers, and that file takes appends again.
    let covered: Vec<u64> = q.sealed.keys().copied().collect();
    let cut = 121u64;
    assert!(q.truncate_seq_from_across(cut).unwrap() > 0);
    let reopened = q.active_index.file_id().expect("an active file");
    assert!(
        covered.contains(&reopened),
        "file {reopened} was sealed and covered"
    );
    truth.retain(|_, seq| *seq < cut);
    for pid in [3u64, 4] {
        let kept = truth.keys().filter(|k| k.0 == pid).count() as u64;
        next.insert(pid, kept - 1);
    }
    assert!(
        q.dirx.iter().all(|r| r.files().1 < reopened),
        "no run reaches the reopened file"
    );
    check(&q, &truth, "after the cut");

    // Other records at the same seqs: a partition the old run never saw, and
    // one it saw ending elsewhere.
    for seq in cut..=300u64 {
        write(
            &mut q,
            &mut truth,
            &mut next,
            seq,
            if seq % 3 == 0 { 4 } else { 7 },
        );
    }
    check(&q, &truth, "after the new appends");
    dirx_settle(&mut q);
    check(&q, &truth, "with runs over the new files");
    drop(q);
    let (q, _) = QLog::open(td.path(), 78, opts).unwrap();
    check(&q, &truth, "after a reopen");
}

/// The same in the other order: the cut comes first, and the idle pass then
/// seals a file and creates the next one for the seq the writer had reached
/// BEFORE the cut. The entries the log takes next begin at the cut, below the
/// seq that file was created for, and must be found by their seq, before and
/// after a reopen. (Jepsen, 2026-10-09, the queue under kills on files sealed
/// after 10 s: a follower's tail was overruled at entry 25213, its system log
/// was sealed in the moment before the new leader's entries arrived, and
/// after the next kill it refused to start: "raft log entries 25213..25214
/// are not all in the queue logs (0 found)".)
#[test]
fn an_entry_written_into_a_file_created_for_a_later_seq_is_found() {
    use super::{EntryInput, WriteRecord};
    let td = TmpDir::new("late-first-seq");
    let opts = QLogOptions::testing(1 << 20);
    let (mut q, _) = QLog::open(td.path(), 31, opts).unwrap();
    let entry = |q: &mut QLog, seq: u64| {
        let e = entry_bytes(seq);
        q.write_mixed(&[WriteRecord::Entry(EntryInput {
            seq,
            now_us: seq as i64,
            copies: 1,
            term: 4,
            entry: &e,
        })])
        .unwrap();
    };
    // One seq at a time, as a restart asks: a file that claims to begin above
    // the seq is not read.
    let seqs = |q: &QLog| -> Vec<u64> {
        (1..9u64)
            .flat_map(|seq| q.entry_parts_between(seq, seq + 1).unwrap())
            .map(|p| p.seq())
            .collect()
    };
    for seq in 1..=5 {
        entry(&mut q, seq);
    }
    q.sync().unwrap();
    // A new leader overrules 4 and 5.
    assert!(q.truncate_seq_from_across(4).unwrap() > 0);
    // The file is sealed for the seq after the old tail, 6.
    assert!(q.seal_active(6).unwrap());
    assert_eq!(q.files().last().unwrap().first_seq, 6);
    // The new leader's 4, 5 and 6 arrive.
    entry(&mut q, 4);
    assert_eq!(
        q.files().last().unwrap().first_seq,
        4,
        "the file begins where its first record does"
    );
    entry(&mut q, 5);
    entry(&mut q, 6);
    q.sync().unwrap();
    assert_eq!(seqs(&q), [1, 2, 3, 4, 5, 6]);
    assert_eq!(q.durable_tail(), 6);
    drop(q);
    let (q, _) = QLog::open(td.path(), 31, opts).unwrap();
    assert_eq!(seqs(&q), [1, 2, 3, 4, 5, 6], "after a reopen");
    assert_eq!(q.durable_tail(), 6);
    let firsts: Vec<u64> = q.files().iter().map(|f| f.first_seq).collect();
    assert_eq!(firsts, [1, 4]);
}

/// And where it starts: a set that cut its logs back no longer counts the
/// writer's next seq from the tail the cut removed, so the file the idle pass
/// creates after the cut is created for the seq that comes next.
#[test]
fn after_a_cut_the_idle_pass_seals_for_the_seq_that_comes_next() {
    use super::set::{QLogSet, SYSTEM_QUEUE_ID};
    use super::{EntryInput, WriteRecord};
    let td = TmpDir::new("cut-then-seal");
    let root = td.path().join("qlog");
    let mut set = QLogSet::new(root.clone(), QLogOptions::testing(1 << 20));
    set.reopen_all().unwrap();
    set.set_recovery_floor(u64::MAX);
    let entry = |set: &mut QLogSet, seq: u64| {
        let e = entry_bytes(seq);
        set.write_mixed_for_qid(
            SYSTEM_QUEUE_ID,
            &[WriteRecord::Entry(EntryInput {
                seq,
                now_us: 1_000 + seq as i64,
                copies: 1,
                term: 4,
                entry: &e,
            })],
        )
        .unwrap();
    };
    let last_first = |set: &QLogSet| {
        let l = set.log(SYSTEM_QUEUE_ID).expect("the system log");
        let g = l.read().unwrap();
        (g.file_count(), g.files().last().unwrap().first_seq)
    };
    for seq in 1..=5 {
        entry(&mut set, seq);
    }
    set.sync().unwrap();
    assert!(set.truncate_from_across(4).unwrap() > 0, "4 and 5 go");
    // The system log has aged: the idle pass seals it. The next seq is 4.
    let far = super::wall_now_us() + 3_600_000_000;
    set.idle_pass(far, std::time::Duration::from_secs(600))
        .unwrap();
    assert_eq!(
        last_first(&set),
        (2, 4),
        "sealed, and the new file is for seq 4"
    );
    for seq in 4..=6 {
        entry(&mut set, seq);
    }
    set.sync().unwrap();
    let found = |set: &QLogSet| -> Vec<u64> {
        let l = set.log(SYSTEM_QUEUE_ID).expect("the system log");
        let g = l.read().unwrap();
        (1..9u64)
            .flat_map(|seq| g.entry_parts_between(seq, seq + 1).unwrap())
            .map(|p| p.seq())
            .collect()
    };
    assert_eq!(found(&set), [1, 2, 3, 4, 5, 6]);
    drop(set);
    let mut set = QLogSet::new(root, QLogOptions::testing(1 << 20));
    assert_eq!(set.reopen_all().unwrap(), 6, "the tail a restart finds");
    assert_eq!(found(&set), [1, 2, 3, 4, 5, 6], "after a restart");
}

/// A raft cut can fall below the first seq of an active file that holds
/// nothing yet: the idle pass sealed the file before it and created this one
/// for the writer's next seq, and the entries from the cut on were then
/// dropped (a follower's conflicting tail after a leader change). The log's
/// next entry carries a seq below the one the file was created for, and must
/// still be found by its seq, before and after a reopen. (Jepsen, rows
/// matrix, retention under kills: a node refused to start with "raft log
/// entries 10215..10216 are not all in the queue logs".)
#[test]
fn an_entry_written_after_a_cut_below_an_empty_files_first_seq_is_found() {
    use super::{EntryInput, WriteRecord};
    for across in [false, true] {
        let td = TmpDir::new("cut-first-seq");
        let opts = QLogOptions::testing(1 << 20);
        let (mut q, _) = QLog::open(td.path(), 31, opts).unwrap();
        let entry = |q: &mut QLog, seq: u64| {
            let e = entry_bytes(seq);
            q.write_mixed(&[WriteRecord::Entry(EntryInput {
                seq,
                now_us: seq as i64,
                copies: 1,
                term: 4,
                entry: &e,
            })])
            .unwrap();
        };
        let seqs = |q: &QLog| -> Vec<u64> {
            q.entry_parts_between(7, 9)
                .unwrap()
                .iter()
                .map(|p| p.seq())
                .collect()
        };
        for seq in 1..=5 {
            entry(&mut q, seq);
        }
        q.sync().unwrap();
        // Quiet for long enough: the file is sealed, and the next one is
        // created for seq 9 (the writer put 6, 7 and 8 in other logs).
        assert!(q.seal_active(9).unwrap());
        assert_eq!(q.file_count(), 2);
        // The cluster's log is cut back to 7, and this log takes 7 and 8.
        let dropped = if across {
            q.truncate_seq_from_across(7).unwrap()
        } else {
            q.truncate_seq_from(7).unwrap()
        };
        assert_eq!(dropped, 0, "this log held nothing at or above the cut");
        entry(&mut q, 7);
        entry(&mut q, 8);
        q.sync().unwrap();
        assert_eq!(seqs(&q), [7, 8], "across={across}");
        assert_eq!(q.durable_tail(), 8);
        drop(q);
        let (q, _) = QLog::open(td.path(), 31, opts).unwrap();
        assert_eq!(seqs(&q), [7, 8], "after a reopen, across={across}");
        assert_eq!(q.durable_tail(), 8);
    }

    // The cut can also empty a SEALED file whose first record was above it:
    // that file becomes the active one again, with the seq it began with.
    let td = TmpDir::new("cut-first-seq-sealed");
    let opts = QLogOptions::testing(1 << 20);
    let (mut q, _) = QLog::open(td.path(), 31, opts).unwrap();
    let entry = |q: &mut QLog, seq: u64| {
        let e = entry_bytes(seq);
        q.write_mixed(&[WriteRecord::Entry(EntryInput {
            seq,
            now_us: seq as i64,
            copies: 1,
            term: 4,
            entry: &e,
        })])
        .unwrap();
    };
    for seq in 1..=5 {
        entry(&mut q, seq);
    }
    assert!(q.seal_active(9).unwrap());
    entry(&mut q, 9);
    entry(&mut q, 10);
    q.sync().unwrap();
    assert!(q.seal_active(11).unwrap());
    assert_eq!(q.file_count(), 3);
    assert!(q.truncate_seq_from_across(7).unwrap() > 0, "9 and 10 go");
    assert_eq!(q.file_count(), 2, "the file created for 11 is gone");
    entry(&mut q, 7);
    entry(&mut q, 8);
    entry(&mut q, 9);
    q.sync().unwrap();
    // Asked for exactly as a restart asks for them: one seq at a time, so a
    // file that claims to begin above the seq is not read.
    let seqs = |q: &QLog| -> Vec<u64> {
        (6..12u64)
            .flat_map(|seq| q.entry_parts_between(seq, seq + 1).unwrap())
            .map(|p| p.seq())
            .collect()
    };
    assert_eq!(seqs(&q), [7, 8, 9]);
    drop(q);
    let (q, _) = QLog::open(td.path(), 31, opts).unwrap();
    assert_eq!(seqs(&q), [7, 8, 9], "after a reopen");
    assert_eq!(q.durable_tail(), 9);
}

/// Write one record of `count` messages into `log` through the set (no fsync).
fn write_some(set: &mut super::set::QLogSet, log: u64, seq: u64, pid: u64, base: u64, count: u32) {
    let h = hashes(seq, count);
    let p = payload(seq, 200);
    set.write_group_for_qid(
        log,
        &[RecordInput {
            seq,
            pid,
            base_offset: base,
            count,
            created_at_us: 10_000 + seq as i64,
            txn: None,
            hashes: &h,
            payload: &p,
        }],
    )
    .unwrap();
}

/// A fetch reads a partition through [`super::set::QLogReader::read_owned_ahead`].
/// From every offset, in order across sealed files and the active one, with
/// every read taken for a cold one or none, it answers what the plain read
/// answers, an offset no record holds included. Only what the kernel is asked
/// for differs: the record and the ones after it, up to the walk's end and to
/// the bytes allowed, and nothing a second time.
#[test]
fn the_fetch_read_answers_what_the_plain_read_answers() {
    use super::set::{QLogSet, ReadAhead};
    use std::time::Duration;
    const LOG: u64 = 31;
    let td = TmpDir::new("read-ahead");
    // Small files: each partition's records are in many of them.
    let mut set = QLogSet::new(td.path().join("qlog"), QLogOptions::testing(2_000));
    // Two partitions in one log, a record of each in turn: three messages a
    // record in partition 7, one in partition 8.
    let mut seq = 0;
    for i in 0..40u64 {
        seq += 1;
        write_some(&mut set, LOG, seq, 7, i * 3, 3);
        seq += 1;
        write_some(&mut set, LOG, seq, 8, i, 1);
    }
    let files = set.log(LOG).expect("the log").read().unwrap().file_count();
    assert!(files > 8, "the fixture needs several files, got {files}");
    let reader = set.reader();

    let never = Duration::MAX;
    let always = Duration::ZERO;
    // Partition 9 was never written; 60 is an end below what partition 7
    // holds (a fetch stops at what is applied, and the log may hold more).
    for (pid, end) in [(7u64, 120u64), (7, 60), (8, 40), (9, 0)] {
        for (cold, bytes) in [
            (never, 1 << 20),
            (always, 1 << 20),
            (always, 600),
            (always, 0),
        ] {
            let mut ahead = ReadAhead::default();
            let mut asked = Vec::new();
            for off in 0..end + 2 {
                let plain = reader.read_owned(LOG, pid, off).unwrap();
                let got = reader
                    .read_owned_ahead_at(LOG, pid, off, end, &mut ahead, cold, bytes)
                    .unwrap();
                assert_eq!(got, plain, "pid {pid} offset {off} of {end}");
                assert!(ahead.asked_to() <= end, "asked past the walk's end");
                if asked.last() != Some(&ahead.asked_to()) {
                    asked.push(ahead.asked_to());
                }
            }
            let records = if pid == 7 { end / 3 } else { end } as usize;
            match (cold == always && bytes > 0, bytes) {
                // Nothing waited, or nothing may be asked for.
                (false, _) => assert_eq!(asked, [0], "pid {pid}"),
                // Room for everything: one request, at the first record.
                (true, 1048576) if end > 0 => assert_eq!(asked, [end], "pid {pid}"),
                // Room for a few records: a request each time the walk
                // passes what it asked for, and every record asked once.
                (true, _) if end > 0 => {
                    assert_eq!(asked.last(), Some(&end), "pid {pid}");
                    assert!(
                        asked.len() > 3 && asked.len() < records,
                        "pid {pid}: {} requests for {records} records",
                        asked.len()
                    );
                }
                (true, _) => assert_eq!(asked, [0], "nothing to ask for"),
            }
        }
    }
    // The reader as a fetch calls it.
    let mut ahead = ReadAhead::default();
    assert_eq!(
        reader.read_owned_ahead(LOG, 7, 4, 120, &mut ahead).unwrap(),
        reader.read_owned(LOG, 7, 4).unwrap()
    );
}

// ---------------------------------------------------------------------------
// Feed reads through the index (`POST /api/v1/feed`, sharded)
// ---------------------------------------------------------------------------

/// `(seq, base_offset)` of partition `pid`'s records in `file`, read through
/// `ix`, into `out`.
fn index_records(
    ix: &super::FeedIndex,
    file: &super::FeedFile,
    pid: u64,
    out: &mut Vec<(u64, u64)>,
) {
    let start = ix.start(file).unwrap();
    let slots = super::feed_slots(&ix.view, &mut |p| p == pid);
    let mut reader = super::SlotReader::new(ix);
    for i in slots.partition_point(|s| s.offset < start)..slots.len() {
        let (h, _) = reader.read(&slots, i).unwrap().expect("the record");
        out.push((h.seq, h.base_offset));
    }
}

/// `(seq, base_offset)` of partition `pid`'s records a feed read of `plan`
/// meets: through the index where the log gives one when the read gets to
/// the file ([`QLog::feed_index`]), scanned elsewhere.
fn feed_records(q: &QLog, plan: &[super::FeedFile], pid: u64, upto: u64) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    for f in plan {
        match q.feed_index(f) {
            Some(ix) => index_records(&ix, f, pid, &mut out),
            None => super::feed_scan(f, 1, upto, None, &mut |h, _| {
                if h.pid == pid {
                    out.push((h.seq, h.base_offset));
                }
                Ok(true)
            })
            .unwrap(),
        }
    }
    out
}

/// A feed plan offers a file's index only where the index answers for the
/// file: a sealed file whose index this process read and checked, with no
/// record above the read's last seq. The active file, a file holding later
/// records, and a file the boot mapped but has not checked are scanned; an
/// index the open rebuilt from its file is checked, and offered.
#[test]
fn a_feed_plan_offers_an_index_only_where_it_answers_for_the_file() {
    let td = TmpDir::new("feed-plan-index");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    for i in 0..20u64 {
        append_one(&mut q, i + 1, 10 + (i % 2), i / 2, 10_000 + i as i64);
    }
    let sealed = q.files().iter().filter(|m| m.sealed).count();
    assert!(sealed >= 5, "{sealed} sealed files");
    let offered = |q: &QLog, plan: &[super::FeedFile]| {
        plan.iter()
            .filter(|f| f.view.is_some() && q.feed_index(f).is_some())
            .count()
    };

    let plan = q.feed_plan(1, 20, None, true);
    assert_eq!(offered(&q, &plan), sealed, "every sealed file");
    assert!(
        plan.last().unwrap().view.is_none(),
        "the active file is scanned"
    );
    assert_eq!(
        offered(&q, &q.feed_plan(1, 20, None, false)),
        0,
        "not asked for"
    );
    // A file with records above the read's last seq is scanned.
    for f in q.feed_plan(1, 15, None, true) {
        let m = q.files().iter().find(|m| m.id == f.id).unwrap();
        assert_eq!(
            f.view.is_some(),
            m.sealed && m.max_seq <= 15,
            "file {}",
            m.id
        );
    }
    // The same records either way.
    let unindexed = q.feed_plan(1, 20, None, false);
    for pid in [10, 11] {
        assert_eq!(
            feed_records(&q, &plan, pid, 20),
            feed_records(&q, &unindexed, pid, 20),
            "pid {pid}"
        );
    }

    // Reopened: the boot maps the indexes without reading them, and none is
    // offered until checked; one the open had to rebuild was read whole.
    drop(q);
    let qidx: Vec<PathBuf> = std::fs::read_dir(td.path().join("q1"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "qidx"))
        .collect();
    std::fs::remove_file(&qidx[0]).unwrap();
    let (mut q, rec) = QLog::open(td.path(), 1, opts).unwrap();
    assert_eq!(rec.rebuilt_indexes, 1);
    let plan = q.feed_plan(1, 20, None, true);
    assert_eq!(offered(&q, &plan), 1, "the rebuilt one");
    // An unchecked file has no time range yet: a read `since` a time plans it.
    assert_eq!(
        q.feed_plan(1, 20, Some(10_000), true).len(),
        q.files().len(),
        "a since read skipped the files the boot has not checked"
    );
    let unindexed = q.feed_plan(1, 20, None, false);
    for pid in [10, 11] {
        assert_eq!(
            feed_records(&q, &plan, pid, 20),
            feed_records(&q, &unindexed, pid, 20),
            "pid {pid}"
        );
    }
    q.check_all_indexes().unwrap();
    // A plan made before the check holds the unchecked indexes it saw (none),
    // and one made after is offered every one.
    let plan = q.feed_plan(1, 20, None, true);
    assert_eq!(
        offered(&q, &plan),
        sealed,
        "every sealed file, once checked"
    );
    for pid in [10, 11] {
        assert_eq!(
            feed_records(&q, &plan, pid, 20),
            feed_records(&q, &unindexed, pid, 20),
            "pid {pid}"
        );
    }
}

/// Retention rewrites a sealed file under its name with its live records at
/// new offsets and a new index (a new uid, so nothing cached of the old index
/// is served for it). A handle a read took before keeps reading the file it
/// was taken on; a read planned before that reaches the file after gets no
/// handle through the old index, and scans the new file; a read planned after
/// gets the new index with the new file. All find every live record. The old
/// offsets read in the new file name other bytes, and the reader says so
/// instead of handing them out.
#[test]
fn a_rewritten_file_is_never_read_through_its_old_offsets() {
    let td = TmpDir::new("feed-index-rewrite");
    let opts = QLogOptions::testing(300);
    let (mut q, _) = QLog::open(td.path(), 1, opts).unwrap();
    for i in 0..20u64 {
        append_one(&mut q, i + 1, 10 + (i % 2), i / 2, 10_000 + i as i64);
    }
    let live = feed_records(&q, &q.feed_plan(1, 20, None, false), 11, 20);
    assert_eq!(live.len(), 10);
    let before = q.feed_plan(1, 20, None, true);
    assert_eq!(feed_records(&q, &before, 11, 20), live);
    // The handles of a read that got to every sealed file before the rewrite.
    let held: Vec<(super::FeedFile, super::FeedIndex)> = before
        .iter()
        .filter_map(|f| q.feed_index(f).map(|ix| (f.clone(), ix)))
        .collect();
    assert!(held.len() >= 5, "{} sealed files", held.len());

    // Partition 10's records are dead: every sealed file mixes them with
    // partition 11's, and is rewritten.
    let mut starts = std::collections::HashMap::new();
    starts.insert(10u64, u64::MAX);
    starts.insert(11u64, 0);
    while q.unlink_below_txns_bounded(&starts, 1).unwrap().more {}
    let after = q.feed_plan(1, 20, None, true);

    let mut rewritten = 0;
    for (f, old) in &held {
        let now = after
            .iter()
            .find(|n| n.id == f.id)
            .expect("the file is kept, rewritten");
        let new = q.feed_index(now).expect("its new index");
        if new.view.uid() == old.view.uid() {
            continue;
        }
        rewritten += 1;
        assert!(new.view.file_bytes() < old.view.file_bytes());
        assert!(
            q.feed_index(f).is_none(),
            "file {}: the new file was handed out with its old index",
            f.id
        );
        // The old index with the new file, which the checks above rule out.
        let stale = super::FeedIndex {
            view: old.view.clone(),
            file: new.file.clone(),
        };
        let slots = super::feed_slots(&stale.view, &mut |p| p == 11);
        let mut reader = super::SlotReader::new(&stale);
        for i in 0..slots.len() {
            assert!(
                reader.read(&slots, i).unwrap().is_none(),
                "an old offset read other bytes as its record: {:?}",
                slots[i]
            );
        }
    }
    assert!(rewritten > 0, "no file was rewritten");
    // The handles taken before read the files they were taken on.
    let mut from_held = Vec::new();
    for (f, ix) in &held {
        index_records(ix, f, 11, &mut from_held);
    }
    assert_eq!(from_held, live[..held.len()], "handles taken before");
    assert_eq!(feed_records(&q, &before, 11, 20), live, "planned before");
    assert_eq!(feed_records(&q, &after, 11, 20), live, "planned after");
    // The dead records are gone from the rewritten files; the active file is
    // never rewritten, and keeps its one.
    assert_eq!(feed_records(&q, &after, 10, 20), vec![(19, 9)]);
}
