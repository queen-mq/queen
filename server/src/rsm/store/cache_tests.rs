//! Phase 5: the cached keyspaces ([`Keyspace::cacheable`]), whose RAM table is
//! a cache of LMDB ([`super::ram`]'s "Partial tables").
//!
//! What is checked: every get, scan and count answers what a plain ordered
//! model answers, through puts, deletes and upserts of rows only LMDB holds,
//! checkpoint cuts — written at once, held open across more writes, failed
//! and handed back — evictions down to nothing, crashes and reopens (loaded
//! whole, and lazy); and that readers racing a writer, a checkpoint thread and
//! the evictor never see a row older than one they saw, never lose a row, and
//! never see a deleted row come back.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::heed_store::{AFTER_MISS_READ, AFTER_SCAN_READ};
use super::{
    keys, CheckpointCut, HeedStore, Keyspace, Reads, Store, StoreMetrics, StoreOpts, Writes,
};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn tmp(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "queen-rsm-cache-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn opts(cache_bytes: u64) -> StoreOpts {
    StoreOpts {
        map_bytes: Some(64 << 20),
        cache_bytes,
        ..Default::default()
    }
}

/// xorshift64: a failure replays from its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, per_thousand: u64) -> bool {
        self.below(1000) < per_thousand
    }
}

/// One keyspace of each container: dense (by pid), prefixed (by tenant and
/// queue), tree.
const KSS: [Keyspace; 3] = [Keyspace::Cursors, Keyspace::QueuePartitions, Keyspace::Kv];

fn key_of(r: &mut Rng, ks: Keyspace) -> Vec<u8> {
    match ks {
        Keyspace::Cursors => keys::cursors(1 + r.below(40), &format!("g{}", r.below(4))),
        Keyspace::QueuePartitions => keys::queue_partitions(
            &format!("t{}", r.below(2)),
            &format!("q{}", r.below(3)),
            1 + r.below(20),
        ),
        Keyspace::Kv => keys::kv(
            "t0",
            &format!("n{}", r.below(2)),
            &format!("k{}", r.below(30)),
        ),
        _ => unreachable!("not a keyspace of this test"),
    }
}

fn prefix_of(r: &mut Rng, ks: Keyspace) -> Vec<u8> {
    if r.chance(300) {
        return Vec::new();
    }
    match ks {
        Keyspace::Cursors => keys::cursors_prefix(1 + r.below(40)),
        Keyspace::QueuePartitions => {
            keys::queue_partitions_prefix(&format!("t{}", r.below(2)), &format!("q{}", r.below(3)))
        }
        Keyspace::Kv => keys::kv_ns_prefix("t0", &format!("n{}", r.below(2))),
        _ => unreachable!("not a keyspace of this test"),
    }
}

fn value_of(r: &mut Rng) -> Vec<u8> {
    // Now and then past the arena's copy limit, so a get pins the value.
    let n = if r.chance(50) {
        300
    } else {
        1 + r.below(40) as usize
    };
    (0..n).map(|_| r.below(256) as u8).collect()
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// The scan contract (`Reads::scan_raw`), over a plain ordered map: the prefix
/// is a range, `from` clamps into it, a limit of 0 hands over one row.
fn reference(
    m: &BTreeMap<Vec<u8>, Vec<u8>>,
    from: &[u8],
    prefix: &[u8],
    limit: usize,
    rev: bool,
) -> Rows {
    let in_range = |k: &[u8]| {
        k.starts_with(prefix) && (from.is_empty() || if rev { k <= from } else { k >= from })
    };
    let it: Box<dyn Iterator<Item = (&Vec<u8>, &Vec<u8>)>> = if rev {
        Box::new(m.iter().rev())
    } else {
        Box::new(m.iter())
    };
    it.filter(|(k, _)| in_range(k))
        .take(limit.max(1))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn scan<R: Reads>(
    r: &R,
    ks: Keyspace,
    from: &[u8],
    prefix: &[u8],
    limit: usize,
    rev: bool,
) -> Rows {
    let mut out: Rows = Vec::new();
    let mut cb = |k: &[u8], v: &[u8]| {
        out.push((k.to_vec(), v.to_vec()));
        true
    };
    if rev {
        r.scan_rev_raw(ks, from, prefix, limit, &mut cb)
    } else {
        r.scan_raw(ks, from, prefix, limit, &mut cb)
    }
    .expect("scan");
    out
}

fn get_with<R: Reads>(r: &R, ks: Keyspace, key: &[u8]) -> Option<Vec<u8>> {
    let mut got: Option<Vec<u8>> = None;
    let found = r
        .get_with(ks, key, &mut |v| got = Some(v.to_vec()))
        .expect("get_with");
    assert_eq!(found, got.is_some());
    got
}

/// Each keyspace's rows, by [`KSS`] index.
type Maps = Vec<BTreeMap<Vec<u8>, Vec<u8>>>;

/// The model: each keyspace's rows now, and as of the last durable point.
struct Model {
    now: Maps,
    durable: Maps,
}

/// One seed of the model test. `budgets` are the cache budgets the store is
/// (re)opened with, in turn.
fn model_run(seed: u64, ops: usize, budgets: &[u64]) {
    let dir = tmp("model");
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut m = Model {
        now: vec![BTreeMap::new(); KSS.len()],
        durable: vec![BTreeMap::new(); KSS.len()],
    };
    let mut opened = 0usize;
    let mut store = Some(HeedStore::open(&dir, &opts(budgets[0])).expect("open"));
    let mut misses_seen = 0u64;
    let mut op = 0usize;
    'outer: while op < ops {
        let s = store.as_ref().expect("open");
        let mut w = s.write().expect("write handle");
        // A cut taken and not yet written: (the cut, the model as of it).
        let mut held: Option<(CheckpointCut, Maps)> = None;
        while op < ops {
            op += 1;
            let ki = r.below(KSS.len() as u64) as usize;
            let ks = KSS[ki];
            let what = r.below(1000);
            let ctx = format!("seed {seed} op {op} ks {} ({what})", ks.name());
            match what {
                0..=279 => {
                    let k = key_of(&mut r, ks);
                    let v = value_of(&mut r);
                    w.put_raw(ks, &k, &v).expect("put");
                    m.now[ki].insert(k, v);
                }
                280..=379 => {
                    let k = key_of(&mut r, ks);
                    let had = w.del_raw(ks, &k).expect("del");
                    assert_eq!(had, m.now[ki].remove(&k).is_some(), "{ctx}: del's answer");
                }
                380..=479 => {
                    let k = key_of(&mut r, ks);
                    let write = !r.chance(100);
                    let existed = w
                        .upsert_raw(ks, &k, &mut |cur, out| {
                            match cur {
                                Some(c) => {
                                    out.extend_from_slice(c);
                                    out.push(b'+');
                                }
                                None => out.push(b'0'),
                            }
                            write
                        })
                        .expect("upsert");
                    let cur = m.now[ki].get(&k).cloned();
                    assert_eq!(existed, cur.is_some(), "{ctx}: upsert's answer");
                    if write {
                        let v = match cur {
                            Some(mut c) => {
                                c.push(b'+');
                                c
                            }
                            None => vec![b'0'],
                        };
                        m.now[ki].insert(k, v);
                    }
                }
                480..=629 => {
                    let k = key_of(&mut r, ks);
                    let want = m.now[ki].get(&k).cloned();
                    let got = w.get_raw(ks, &k).expect("get").map(<[u8]>::to_vec);
                    assert_eq!(got, want, "{ctx}: the write handle's get");
                    let got = s
                        .read(|rd| Ok(rd.get_raw(ks, &k)?.map(<[u8]>::to_vec)))
                        .expect("read");
                    assert_eq!(got, want, "{ctx}: a reader's get");
                    let got = s.read(|rd| Ok(get_with(rd, ks, &k))).expect("read");
                    assert_eq!(got, want, "{ctx}: a reader's get_with");
                }
                630..=829 => {
                    let prefix = prefix_of(&mut r, ks);
                    let from = if r.chance(400) {
                        Vec::new()
                    } else {
                        key_of(&mut r, ks)
                    };
                    let limit = if r.chance(300) {
                        usize::MAX
                    } else {
                        r.below(12) as usize
                    };
                    let rev = r.chance(500);
                    let want = reference(&m.now[ki], &from, &prefix, limit, rev);
                    let got = s
                        .read(|rd| Ok(scan(rd, ks, &from, &prefix, limit, rev)))
                        .expect("read");
                    assert_eq!(
                        got, want,
                        "{ctx}: a reader's scan (rev {rev}, limit {limit})"
                    );
                    let got = scan(&w, ks, &from, &prefix, limit, rev);
                    assert_eq!(got, want, "{ctx}: the write handle's scan");
                }
                830..=849 => {
                    let n = s.read(|rd| rd.count(ks)).expect("count");
                    assert_eq!(n, m.now[ki].len() as u64, "{ctx}: count");
                }
                850..=919 => {
                    // A durable point. A cut held open is written first.
                    if let Some((mut cut, as_of)) = held.take() {
                        s.write_cut(&mut cut).expect("write the held cut");
                        m.durable = as_of;
                    }
                    match r.below(4) {
                        0 => {
                            w.durable_commit().expect("durable commit");
                            m.durable = m.now.clone();
                        }
                        1 => {
                            // Taken now, written after more operations.
                            let cut = w.take_cut().expect("cut").expect("a cut");
                            held = Some((cut, m.now.clone()));
                        }
                        2 => {
                            // A cut whose sync fails: handed back, its rows
                            // dirty again. Its commit may be in the file
                            // anyway (only the sync failed), so the next point
                            // follows at once, as a restart would make it.
                            let mut cut = w.take_cut().expect("cut").expect("a cut");
                            s.fail_next_sync();
                            assert!(s.write_cut(&mut cut).is_err(), "{ctx}: the sync fails");
                            s.restore_cut(cut);
                            for (ki, ks) in KSS.iter().enumerate() {
                                let want = reference(&m.now[ki], &[], &[], usize::MAX, false);
                                let got = s
                                    .read(|rd| Ok(scan(rd, *ks, &[], &[], usize::MAX, false)))
                                    .expect("read");
                                assert_eq!(got, want, "{ctx}: after a failed cut, {}", ks.name());
                            }
                            w.durable_commit().expect("durable commit");
                            m.durable = m.now.clone();
                        }
                        _ => {
                            let mut cut = w.take_cut().expect("cut").expect("a cut");
                            s.write_cut(&mut cut).expect("write the cut");
                            m.durable = m.now.clone();
                        }
                    }
                    s.trim_cache();
                }
                920..=959 => {
                    // The evictor, with or without a cut in flight — now and
                    // then under a new budget, so a table loaded whole starts
                    // being trimmed.
                    if r.chance(200) {
                        s.set_cache_budget([0, 1, 4_096][r.below(3) as usize]);
                    }
                    s.trim_cache();
                }
                960..=979 => {
                    // A crash: what is not durable is gone.
                    drop(held.take());
                    drop(w);
                    misses_seen += StoreMetrics::get(&s.metrics().cache_misses);
                    store.take().expect("open").close();
                    m.now = m.durable.clone();
                    opened += 1;
                    let b = budgets[opened % budgets.len()];
                    store = Some(HeedStore::open(&dir, &opts(b)).expect("reopen"));
                    continue 'outer;
                }
                _ => {
                    // A clean stop: the durable point, then the reopen.
                    if let Some((mut cut, _)) = held.take() {
                        s.write_cut(&mut cut).expect("write the held cut");
                    }
                    w.durable_commit().expect("durable commit");
                    m.durable = m.now.clone();
                    drop(w);
                    misses_seen += StoreMetrics::get(&s.metrics().cache_misses);
                    store.take().expect("open").close();
                    opened += 1;
                    let b = budgets[opened % budgets.len()];
                    store = Some(HeedStore::open(&dir, &opts(b)).expect("reopen"));
                    continue 'outer;
                }
            }
        }
        // The end: every row of every keyspace, both ways.
        if let Some((mut cut, as_of)) = held.take() {
            s.write_cut(&mut cut).expect("write the held cut");
            m.durable = as_of;
        }
        for (ki, ks) in KSS.iter().enumerate() {
            let want = reference(&m.now[ki], &[], &[], usize::MAX, false);
            let got = s
                .read(|rd| Ok(scan(rd, *ks, &[], &[], usize::MAX, false)))
                .expect("read");
            assert_eq!(got, want, "seed {seed}: the last scan of {}", ks.name());
        }
        misses_seen += StoreMetrics::get(&s.metrics().cache_misses);
        drop(w);
        break;
    }
    if let Some(s) = store.take() {
        s.close();
    }
    let _ = std::fs::remove_dir_all(&dir);
    if budgets.iter().any(|b| *b > 0) {
        assert!(
            misses_seen > 0,
            "seed {seed}: the cache never missed — the test tests nothing"
        );
    }
}

#[test]
fn a_cached_keyspace_answers_as_a_model_through_cuts_evictions_and_reopens() {
    // A budget of 1 byte drops every clean row at each trim; 0 keeps every
    // row; a middling one drops some.
    for seed in 1..=12u64 {
        model_run(seed, 3_000, &[1, 0, 4_096, 1]);
    }
}

/// The race: one writer, one checkpoint thread (write the cut, report, trim
/// everything clean), three readers. Every key lives once — created, updated
/// with rising versions, deleted for good — so a reader that saw a version
/// must never see an older one, and one that saw a key and then did not must
/// never see it again.
#[test]
fn readers_racing_cuts_and_evictions_never_see_an_older_row_or_a_deleted_one_back() {
    const SLOTS: u64 = 48;
    const ROUNDS: u64 = 20_000;
    let dir = tmp("race");
    let s = HeedStore::open(&dir, &opts(1)).expect("open");
    let s = &s;
    let stop = AtomicBool::new(false);
    // Each slot's live generation: the readers ask for keys up to it.
    let gens: Vec<AtomicU64> = (0..SLOTS * KSS.len() as u64)
        .map(|_| AtomicU64::new(0))
        .collect();
    let gens = &gens;
    let stop = &stop;
    let key = |ki: usize, slot: u64, gen: u64| -> Vec<u8> {
        match KSS[ki] {
            Keyspace::Cursors => keys::cursors(1 + slot, &format!("g{gen}")),
            Keyspace::QueuePartitions => keys::queue_partitions("t", &format!("q{gen}"), 1 + slot),
            _ => keys::kv("t", "n", &format!("k{slot}-{gen}")),
        }
    };
    let prefix = |ki: usize, slot: u64| -> Vec<u8> {
        match KSS[ki] {
            Keyspace::Cursors => keys::cursors_prefix(1 + slot),
            Keyspace::QueuePartitions => Vec::new(),
            _ => keys::kv_ns_prefix("t", "n"),
        }
    };
    std::thread::scope(|sc| {
        let (tx, rx) = std::sync::mpsc::sync_channel::<CheckpointCut>(1);
        let (dtx, drx) = std::sync::mpsc::channel::<()>();
        sc.spawn(move || {
            for mut cut in rx {
                s.write_cut(&mut cut).expect("write the cut");
                drop(cut);
                if dtx.send(()).is_err() {
                    return;
                }
                s.trim_cache();
            }
        });
        for reader in 0..3u64 {
            sc.spawn(move || {
                let mut r = Rng(0xABCD_0000 + reader * 7919);
                // (keyspace, key) → (highest version seen, seen and then not)
                type Seen = HashMap<(usize, Vec<u8>), (u64, bool)>;
                let mut seen: Seen = HashMap::new();
                let note = |seen: &mut Seen, ki: usize, k: &[u8], v: Option<&[u8]>, how: &str| {
                    let e = seen.entry((ki, k.to_vec())).or_insert((0, false));
                    match v {
                        Some(v) => {
                            let ver = u64::from_be_bytes(v[..8].try_into().expect("version"));
                            assert!(
                                !e.1,
                                "{how}: a deleted row came back: {k:?} at version {ver}"
                            );
                            assert!(ver >= e.0, "{how}: version {ver} after {} of {k:?}", e.0);
                            e.0 = ver;
                        }
                        None => {
                            if e.0 > 0 {
                                e.1 = true;
                            }
                        }
                    }
                };
                while !stop.load(Ordering::Relaxed) {
                    let ki = r.below(KSS.len() as u64) as usize;
                    let ks = KSS[ki];
                    let slot = r.below(SLOTS);
                    let live = gens[ki * SLOTS as usize + slot as usize].load(Ordering::Acquire);
                    if r.chance(700) {
                        let gen = live.saturating_sub(r.below(2));
                        let k = key(ki, slot, gen);
                        let got = s
                            .read(|rd| Ok(rd.get_raw(ks, &k)?.map(<[u8]>::to_vec)))
                            .expect("read");
                        note(&mut seen, ki, &k, got.as_deref(), "get");
                    } else {
                        let p = prefix(ki, slot);
                        let rows = s
                            .read(|rd| Ok(scan(rd, ks, &[], &p, usize::MAX, r.chance(500))))
                            .expect("read");
                        let mut found: std::collections::HashSet<Vec<u8>> = Default::default();
                        for (k, v) in &rows {
                            note(&mut seen, ki, k, Some(v), "scan");
                            found.insert(k.clone());
                        }
                        // A key under the prefix it saw before and not now
                        // is gone: from now on it must stay gone.
                        let gone: Vec<Vec<u8>> = seen
                            .iter()
                            .filter(|((sk, k), (ver, dead))| {
                                *sk == ki
                                    && *ver > 0
                                    && !*dead
                                    && k.starts_with(&p)
                                    && !found.contains(k)
                            })
                            .map(|((_, k), _)| k.clone())
                            .collect();
                        for k in gone {
                            note(&mut seen, ki, &k, None, "scan");
                        }
                    }
                }
            });
        }
        // The writer.
        let mut r = Rng(0x5EED_5EED);
        let mut w = s.write().expect("write handle");
        let mut versions: HashMap<(usize, Vec<u8>), u64> = HashMap::new();
        let mut deleted: Vec<(usize, Vec<u8>)> = Vec::new();
        let mut in_flight = false;
        // Cuts sent so far: the writer writes one half of the slots between
        // two cuts and the other half after the next, so when a cut settles
        // the half it is not writing is clean and the evictor has rows to
        // drop while the readers race it (written at full speed, every key
        // was dirty again before any trim ran).
        let mut cuts = 0u64;
        // A fixed count of rounds (no clock in rsm: clippy.toml).
        for round in 1..=ROUNDS {
            for _ in 0..16 {
                let ki = r.below(KSS.len() as u64) as usize;
                let ks = KSS[ki];
                let slot = r.below(SLOTS / 2) + (cuts % 2) * (SLOTS / 2);
                let g = &gens[ki * SLOTS as usize + slot as usize];
                let gen = g.load(Ordering::Relaxed);
                let k = key(ki, slot, gen);
                if r.chance(150) && versions.contains_key(&(ki, k.clone())) {
                    // Gone for good: the slot moves on to a new key.
                    assert!(w.del_raw(ks, &k).expect("del"));
                    versions.remove(&(ki, k.clone()));
                    deleted.push((ki, k));
                    g.store(gen + 1, Ordering::Release);
                    continue;
                }
                let ver = versions.entry((ki, k.clone())).or_insert(0);
                *ver += 1;
                let mut v = ver.to_be_bytes().to_vec();
                v.extend(std::iter::repeat_n(b'x', r.below(40) as usize));
                if r.chance(300) {
                    let want = v.clone();
                    w.upsert_raw(ks, &k, &mut |_cur, out| {
                        out.extend_from_slice(&want);
                        true
                    })
                    .expect("upsert");
                } else {
                    w.put_raw(ks, &k, &v).expect("put");
                }
            }
            if in_flight && drx.try_recv().is_ok() {
                in_flight = false;
            }
            if !in_flight && round.is_multiple_of(3) {
                if let Some(cut) = w.take_cut().expect("cut") {
                    tx.send(cut).expect("to the checkpoint thread");
                    in_flight = true;
                    cuts += 1;
                }
            }
        }
        if in_flight {
            drx.recv().expect("the last cut");
        }
        stop.store(true, Ordering::Relaxed);
        drop(tx);
        drop(w);
        // Every row the writer holds, as it holds it; every deleted one gone.
        for ((ki, k), ver) in &versions {
            let got = s
                .read(|rd| Ok(rd.get_raw(KSS[*ki], k)?.map(<[u8]>::to_vec)))
                .expect("read")
                .expect("a live row");
            assert_eq!(u64::from_be_bytes(got[..8].try_into().unwrap()), *ver);
        }
        for (ki, k) in &deleted {
            let got = s
                .read(|rd| Ok(rd.get_raw(KSS[*ki], k)?.map(<[u8]>::to_vec)))
                .expect("read");
            assert!(got.is_none(), "a deleted row is back: {k:?}");
        }
    });
    assert!(
        StoreMetrics::get(&s.metrics().cache_misses) > 0,
        "the readers never missed — the race tests nothing"
    );
    assert!(StoreMetrics::get(&s.metrics().cache_evicted_rows) > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

fn get(s: &HeedStore, ks: Keyspace, k: &[u8]) -> Option<Vec<u8>> {
    s.read(|r| Ok(r.get_raw(ks, k)?.map(<[u8]>::to_vec)))
        .expect("read")
}

/// A miss reads LMDB's row; before it caches it, a newer row is written, its
/// cut settles and the evictor drops it. The slow miss must not put the old
/// row back: every later read would serve it.
#[test]
fn a_slow_miss_does_not_cache_a_row_a_settled_cut_replaced() {
    let dir = tmp("stale-fill");
    let s = std::sync::Arc::new(HeedStore::open(&dir, &opts(1)).expect("open"));
    let k = keys::cursors(5, "g");
    {
        let mut w = s.write().expect("write");
        w.put_raw(Keyspace::Cursors, &k, b"v1").expect("put");
        // The durable point trims: with a 1-byte budget, k leaves RAM.
        w.durable_commit().expect("durable");
    }
    let (s2, k2) = (s.clone(), k.clone());
    AFTER_MISS_READ.with(|h| {
        *h.borrow_mut() = Some(Box::new(move || {
            let mut w = s2.write().expect("write");
            w.put_raw(Keyspace::Cursors, &k2, b"v2").expect("put");
            w.durable_commit().expect("durable");
        }))
    });
    // The read itself answers the row as of its read.
    assert_eq!(get(&s, Keyspace::Cursors, &k).as_deref(), Some(&b"v1"[..]));
    assert!(
        AFTER_MISS_READ.with(|h| h.borrow().is_none()),
        "the hook ran"
    );
    // What RAM holds now is the newer row (or nothing): never v1.
    assert_eq!(get(&s, Keyspace::Cursors, &k).as_deref(), Some(&b"v2"[..]));
    assert!(s.peek(Keyspace::Cursors, &k).flatten().as_deref() != Some(&b"v1"[..]));
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A merged scan reads LMDB while a cut that deletes a row is in flight; the
/// cut settles before the scan looks the row up in RAM. The scan must not
/// answer the deleted row from its LMDB read.
#[test]
fn a_scan_does_not_answer_a_row_whose_delete_settled_during_its_read() {
    for ks in KSS {
        let dir = tmp("scan-settle");
        let s = std::sync::Arc::new(HeedStore::open(&dir, &opts(1)).expect("open"));
        let mut r = Rng(99);
        let k = key_of(&mut r, ks);
        let mut w = s.write().expect("write");
        w.put_raw(ks, &k, b"v1").expect("put");
        w.durable_commit().expect("durable");
        assert!(s.peek(ks, &k).is_none(), "{}: k left RAM", ks.name());
        assert!(w.del_raw(ks, &k).expect("del"));
        let cut = w.take_cut().expect("cut").expect("a cut");
        let s2 = s.clone();
        let mut held = Some(cut);
        AFTER_SCAN_READ.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                let mut cut = held.take().expect("the cut");
                s2.write_cut(&mut cut).expect("write the cut");
            }))
        });
        let rows = s
            .read(|rd| Ok(scan(rd, ks, &[], &[], usize::MAX, false)))
            .expect("read");
        assert!(
            AFTER_SCAN_READ.with(|h| h.borrow().is_none()),
            "the hook ran"
        );
        assert!(
            rows.iter().all(|(rk, _)| rk != &k),
            "{}: the deleted row came back: {rows:?}",
            ks.name()
        );
        drop(w);
        drop(s);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A read handle keeps its misses' LMDB snapshot for its next misses
/// (`MissTxn`): only while no cut settles. Inside one read, A misses (its
/// snapshot opens), then B changes, its cut settles and B leaves RAM: B's
/// miss must read B as it is now, not as the kept snapshot holds it.
#[test]
fn a_kept_miss_snapshot_is_not_read_after_a_cut_settles() {
    let dir = tmp("kept-snapshot");
    let s = std::sync::Arc::new(HeedStore::open(&dir, &opts(1)).expect("open"));
    let (a, b) = (keys::cursors(1, "a"), keys::cursors(2, "b"));
    {
        let mut w = s.write().expect("write");
        w.put_raw(Keyspace::Cursors, &a, b"a1").expect("put");
        w.put_raw(Keyspace::Cursors, &b, b"b1").expect("put");
        // With a 1-byte budget both leave RAM at the durable point.
        w.durable_commit().expect("durable");
    }
    let s2 = s.clone();
    let got = s
        .read(|r| {
            assert_eq!(r.get_raw(Keyspace::Cursors, &a)?, Some(&b"a1"[..]));
            {
                let mut w = s2.write()?;
                w.put_raw(Keyspace::Cursors, &b, b"b2")?;
                w.durable_commit()?;
            }
            assert!(s2.peek(Keyspace::Cursors, &b).is_none(), "b2 left RAM");
            Ok(r.get_raw(Keyspace::Cursors, &b)?.map(<[u8]>::to_vec))
        })
        .expect("read");
    assert_eq!(got.as_deref(), Some(&b"b2"[..]));
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `HeedStore::warm_with_session` reuses one LMDB read transaction across a
/// short batch while no cut settles, reopens it once a cut settles, and never
/// caches a stale row read before a settle (`AFTER_MISS_READ`).
#[test]
fn warm_session_reopens_snapshot_after_a_cut_settles_and_never_caches_stale_rows() {
    let dir = tmp("warm-session-settle");
    let s = std::sync::Arc::new(HeedStore::open(&dir, &opts(1)).expect("open"));
    let (a, b) = (keys::cursors(10, "a"), keys::cursors(11, "b"));
    {
        let mut w = s.write().expect("write");
        w.put_raw(Keyspace::Cursors, &a, b"a1").expect("put a");
        w.put_raw(Keyspace::Cursors, &b, b"b1").expect("put b");
        w.durable_commit().expect("durable");
    }
    assert!(s.peek(Keyspace::Cursors, &a).is_none(), "a left RAM");
    assert!(s.peek(Keyspace::Cursors, &b).is_none(), "b left RAM");

    // While `a` is mid-miss, a cut updates BOTH `a` and `b` and settles.
    let (s2, a2, b2) = (s.clone(), a.clone(), b.clone());
    AFTER_MISS_READ.with(|h| {
        *h.borrow_mut() = Some(Box::new(move || {
            let mut w = s2.write().expect("write");
            w.put_raw(Keyspace::Cursors, &a2, b"a2").expect("put a2");
            w.put_raw(Keyspace::Cursors, &b2, b"b2").expect("put b2");
            w.durable_commit().expect("durable2");
        }))
    });

    let mut seen_b = None;
    s.warm_with_session(
        || false,
        |touch| {
            let _ = touch(Keyspace::Cursors, &a)?;
            // `b` is loaded in the SAME session after the cut settled:
            // WarmTxn must reopen its RoTxn and read `b2`, not `b1`.
            seen_b = touch(Keyspace::Cursors, &b)?.map(|v| v.to_vec());
            Ok(())
        },
    )
    .expect("warm");
    assert!(AFTER_MISS_READ.with(|h| h.borrow().is_none()), "hook ran");
    assert_eq!(
        seen_b.as_deref(),
        Some(&b"b2"[..]),
        "WarmTxn reopened after settle"
    );
    assert!(
        s.peek(Keyspace::Cursors, &a).flatten().as_deref() != Some(&b"a1"[..]),
        "stale a1 must never be cached"
    );
    assert_eq!(get(&s, Keyspace::Cursors, &a).as_deref(), Some(&b"a2"[..]));
    assert_eq!(get(&s, Keyspace::Cursors, &b).as_deref(), Some(&b"b2"[..]));
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn parse_proc_maps_skips_anonymous_vmas_and_finds_data_mdb() {
    let maps = "\
555555554000-555555558000 r--p 00000000 08:01 1001                       /usr/local/bin/queen
555555800000-555555821000 rw-p 00000000 00:00 0                          [heap]
7f0000000000-7f0000004000 rw-p 00000000 00:00 0
7f1000000000-7f1000001000 r--s 00000000 08:01 2002                       /data/store/lock.mdb
7f2000000000-7f4000000000 r--s 00000000 08:01 2003                       /data/my store/data.mdb
7fff00000000-7fff00002000 r-xp 00000000 00:00 0                          [vdso]
";
    let got = super::heed_store::parse_proc_maps_for_path(maps, "/data/my store/data.mdb");
    assert_eq!(
        got,
        Some((0x7f20_0000_0000usize, 0x20_0000_0000usize)),
        "must skip anonymous VMAs (5 fields) and handle spaces in pathname"
    );
    assert_eq!(
        super::heed_store::parse_proc_maps_for_path(maps, "/data/other/data.mdb"),
        None
    );
}

#[test]
fn effective_cache_budget_shrinks_under_memory_pressure_and_keeps_full_budget_when_plenty() {
    use super::heed_store::effective_cache_budget_for;
    use crate::memguard::{LEVEL_HARD, LEVEL_OK, LEVEL_SOFT};

    let gib = 1u64 << 30;
    let limit = 80 * gib;
    let budget = 24 * gib;

    // Unlimited or guard off: configured budget unchanged.
    assert_eq!(
        effective_cache_budget_for(0, 10 * gib, 70 * gib, limit, LEVEL_HARD, 70),
        0
    );
    assert_eq!(
        effective_cache_budget_for(budget, 10 * gib, 70 * gib, 0, LEVEL_HARD, 70),
        budget
    );

    // Follower or healthy leader: plenty of room below 65% target (52 GiB) -> full 24 GiB.
    assert_eq!(
        effective_cache_budget_for(budget, 5 * gib, 12 * gib, limit, LEVEL_OK, 70),
        budget
    );
    assert_eq!(
        effective_cache_budget_for(budget, 10 * gib, 25 * gib, limit, LEVEL_OK, 70),
        budget
    );

    // Leader with 34 GiB non-cache (sh.pids + gs.parts + gs.cold/ready):
    // target = 52 GiB -> room = 18 GiB -> cache shrinks smoothly to 18 GiB.
    assert_eq!(
        effective_cache_budget_for(budget, 20 * gib, 54 * gib, limit, LEVEL_OK, 70),
        18 * gib
    );

    // Non-cache exceeds 52 GiB while still under soft (56 GiB): drops to 64 MiB floor.
    assert_eq!(
        effective_cache_budget_for(budget, 2 * gib, 55 * gib, limit, LEVEL_OK, 70),
        64 << 20
    );

    // LEVEL_SOFT: capped at budget/4 (6 GiB) or remaining room, whichever is smaller.
    assert_eq!(
        effective_cache_budget_for(budget, 20 * gib, 56 * gib, limit, LEVEL_SOFT, 70),
        6 * gib
    );
    assert_eq!(
        effective_cache_budget_for(budget, 4 * gib, 56 * gib, limit, LEVEL_SOFT, 70),
        1
    );

    // LEVEL_HARD: drops to 1 byte so every clean row is evicted immediately.
    assert_eq!(
        effective_cache_budget_for(budget, 24 * gib, 64 * gib, limit, LEVEL_HARD, 70),
        1
    );
}

#[test]
fn effective_flush_step_preserves_small_step_and_caps_barriers_on_large_files() {
    use super::heed_store::effective_flush_step;

    let mib = 1u64 << 20;
    let gib = 1u64 << 30;
    let step = 8 * mib;

    // 0 = disabled, small files (<= 2 GiB) keep exact 8 MiB step.
    assert_eq!(effective_flush_step(0, 100 * gib), 0);
    assert_eq!(effective_flush_step(step, 512 * mib), step);
    assert_eq!(effective_flush_step(step, 2 * gib), step);

    // 95 GiB data.mdb: capped at <= 256 steps instead of ~12,000 barriers.
    let len = 95 * gib;
    let eff = effective_flush_step(step, len);
    assert!(eff > step, "large file must widen flush step: {eff}");
    assert!(
        len.div_ceil(eff) <= 256,
        "barriers must be capped at 256, got {}",
        len.div_ceil(eff)
    );
}

#[test]
fn cache_used_counts_dirty_overhead_and_updates_avg_val_before_first_eviction() {
    let dir = tmp("cache-accounting");
    let s = HeedStore::open(&dir, &opts(64 << 20)).expect("open");
    {
        let mut w = s.write().expect("write");
        let big = vec![b'a'; 512];
        for pid in 1..=600u64 {
            let k = keys::cursors(pid, "fix");
            w.put_raw(Keyspace::Cursors, &k, &big).expect("put");
        }
        let (_, used_dirty) = s.cache_usage();
        // 600 rows * (~500 B value + 160 B row overhead + 80 B dirty overhead) > 300 KiB.
        assert!(
            used_dirty >= 300_000,
            "cache_used must reflect real value length + row + dirty overhead before eviction, got {used_dirty}"
        );
        w.durable_commit().expect("durable");
        let (_, used_clean) = s.cache_usage();
        assert!(
            used_clean < used_dirty,
            "settling dirty rows must reduce pending dirty overhead ({used_clean} vs {used_dirty})"
        );
    }
    s.set_cache_budget(1);
    let ev = s.trim_cache();
    assert_eq!(ev.rows, 600);
    assert_eq!(s.cache_usage().1, 0);
    s.close();
    let _ = std::fs::remove_dir_all(&dir);
}
