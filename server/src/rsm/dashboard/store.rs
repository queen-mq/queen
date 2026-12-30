//! This node's dashboard rows ([`super::model`]): an in-memory window per row
//! kind, journaled to `<data dir>/dash.db` so a restart keeps its history.
//!
//! One store per PROCESS (every raft group of a node shares it): the rows
//! describe the node — its clients, its CPU — not a group. The journal uses
//! `local.db`'s framing (length, xxh3, payload) with JSON payloads; a torn tail
//! is cut on reopen and the file rewrites itself from memory once it holds
//! twice the live rows. Losing the unflushed tail loses a graph point, never
//! queue state.

use std::collections::vec_deque::{Iter, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

use super::gather::Ask;
use super::model::{
    trunc_us, BacklogRow, ParkedRow, QueueRow, SystemRow, WorkerRow, US_PER_MIN, US_PER_SEC,
};

const MAGIC: &[u8; 8] = b"QNDASH1\0";
const MAX_RECORD: usize = 16 << 20;

/// How long each kind is kept. Node rows are one per flush (a week of minutes
/// is ~10k rows); queue and parked rows are one per active queue per minute,
/// so they keep a day and are also capped by count.
#[derive(Clone, Copy, Debug)]
pub struct Retention {
    pub node_us: i64,
    pub queue_us: i64,
    pub max_queue_rows: usize,
}

impl Retention {
    /// `QUEEN_DASH_NODE_RETENTION_H` (default 168), `QUEEN_DASH_QUEUE_RETENTION_H`
    /// (default 24), `QUEEN_DASH_MAX_QUEUE_ROWS` (default 500 000).
    pub fn from_env() -> Retention {
        use crate::config::env_positive;
        let hours = |n: i64| n.saturating_mul(3600 * US_PER_SEC);
        Retention {
            node_us: hours(env_positive("QUEEN_DASH_NODE_RETENTION_H", 168)),
            queue_us: hours(env_positive("QUEEN_DASH_QUEUE_RETENTION_H", 24)),
            max_queue_rows: env_positive("QUEEN_DASH_MAX_QUEUE_ROWS", 500_000),
        }
    }
}

/// One journal record: everything one flush wrote.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Flush {
    #[serde(default)]
    pub worker: Vec<WorkerRow>,
    #[serde(default)]
    pub system: Vec<SystemRow>,
    #[serde(default)]
    pub queue: Vec<QueueRow>,
    #[serde(default)]
    pub parked: Vec<ParkedRow>,
    #[serde(default)]
    pub backlog: Vec<BacklogRow>,
}

impl Flush {
    fn len(&self) -> usize {
        self.worker.len()
            + self.system.len()
            + self.queue.len()
            + self.parked.len()
            + self.backlog.len()
    }
}

/// Rows in a time range, as a node answers them (JSON on the wire).
pub use super::gather::Rows;

/// Each list is in the order of its rows' stamps, equal stamps in the order
/// they came: a slice of time is then found by two binary searches.
#[derive(Default)]
struct Window {
    worker: VecDeque<WorkerRow>,
    system: VecDeque<SystemRow>,
    queue: VecDeque<QueueRow>,
    parked: VecDeque<ParkedRow>,
    backlog: VecDeque<BacklogRow>,
    /// Rows appended to the journal since it was last rewritten.
    journaled: usize,
}

impl Window {
    fn live(&self) -> usize {
        self.worker.len()
            + self.system.len()
            + self.queue.len()
            + self.parked.len()
            + self.backlog.len()
    }

    fn add(&mut self, f: Flush) {
        for r in f.worker {
            put(&mut self.worker, r, |r| r.at_us);
        }
        for r in f.system {
            put(&mut self.system, r, |r| r.at_us);
        }
        for r in f.queue {
            put(&mut self.queue, r, |r| r.bucket_us);
        }
        for r in f.parked {
            put(&mut self.parked, r, |r| r.bucket_us);
        }
        for r in f.backlog {
            put(&mut self.backlog, r, |r| r.bucket_us);
        }
    }

    fn trim(&mut self, now_us: i64, r: &Retention) {
        let node_floor = now_us - r.node_us;
        let queue_floor = now_us - r.queue_us;
        while self.worker.front().is_some_and(|x| x.at_us < node_floor) {
            self.worker.pop_front();
        }
        while self.system.front().is_some_and(|x| x.at_us < node_floor) {
            self.system.pop_front();
        }
        while self
            .queue
            .front()
            .is_some_and(|x| x.bucket_us < queue_floor)
            || self.queue.len() > r.max_queue_rows
        {
            self.queue.pop_front();
        }
        while self
            .parked
            .front()
            .is_some_and(|x| x.bucket_us < queue_floor)
            || self.parked.len() > r.max_queue_rows
        {
            self.parked.pop_front();
        }
        while self
            .backlog
            .front()
            .is_some_and(|x| x.bucket_us < queue_floor)
            || self.backlog.len() > r.max_queue_rows
        {
            self.backlog.pop_front();
        }
    }
}

/// Add a row at its place in time: the end, unless the clock was set back.
fn put<T>(q: &mut VecDeque<T>, row: T, at: impl Fn(&T) -> i64) {
    let t = at(&row);
    if q.back().is_none_or(|last| at(last) <= t) {
        q.push_back(row);
    } else {
        let i = q.partition_point(|x| at(x) <= t);
        q.insert(i, row);
    }
}

/// The rows stamped in `[from, to)`.
fn between<T>(q: &VecDeque<T>, from: i64, to: i64, at: impl Fn(&T) -> i64) -> Iter<'_, T> {
    let a = q.partition_point(|x| at(x) < from);
    let b = q.partition_point(|x| at(x) < to).max(a);
    q.range(a..b)
}

/// The node's dashboard rows.
pub struct DashStore {
    path: PathBuf,
    retention: Retention,
    win: Mutex<Window>,
}

static GLOBAL: OnceLock<Arc<DashStore>> = OnceLock::new();

/// Open (once per process) the store at `path`; later calls return the first.
pub fn open_global(path: &Path) -> io::Result<Arc<DashStore>> {
    if let Some(s) = GLOBAL.get() {
        return Ok(s.clone());
    }
    let s = Arc::new(DashStore::open(path.to_path_buf(), Retention::from_env())?);
    Ok(GLOBAL.get_or_init(|| s).clone())
}

/// The process's store, once a facade opened it.
pub fn global() -> Option<Arc<DashStore>> {
    GLOBAL.get().cloned()
}

impl DashStore {
    pub fn open(path: PathBuf, retention: Retention) -> io::Result<DashStore> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut win = Window::default();
        match File::open(&path) {
            Ok(mut file) => {
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                if bytes.len() >= MAGIC.len() && &bytes[..MAGIC.len()] == MAGIC {
                    let mut at = MAGIC.len();
                    let mut valid = at;
                    while at + 12 <= bytes.len() {
                        let len = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap_or([0; 4]))
                            as usize;
                        let sum =
                            u64::from_le_bytes(bytes[at + 4..at + 12].try_into().unwrap_or([0; 8]));
                        at += 12;
                        if len > MAX_RECORD || at + len > bytes.len() {
                            break;
                        }
                        let payload = &bytes[at..at + len];
                        if xxh3_64(payload) != sum {
                            break;
                        }
                        if let Ok(f) = serde_json::from_slice::<Flush>(payload) {
                            win.journaled += f.len();
                            win.add(f);
                        }
                        at += len;
                        valid = at;
                    }
                    if valid < bytes.len() {
                        OpenOptions::new()
                            .write(true)
                            .open(&path)?
                            .set_len(valid as u64)?;
                    }
                } else if !bytes.is_empty() {
                    let _ = std::fs::rename(&path, path.with_extension("db.old"));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if !path.exists() {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&path)?;
            file.write_all(MAGIC)?;
            file.sync_all()?;
        }
        win.trim(now_us(), &retention);
        Ok(DashStore {
            path,
            retention,
            win: Mutex::new(win),
        })
    }

    /// Record one flush: journal it, keep it in memory, drop what aged out.
    pub fn append(&self, f: Flush) {
        let n = f.len();
        if n == 0 {
            return;
        }
        let Ok(payload) = serde_json::to_vec(&f) else {
            return;
        };
        let mut win = self.win.lock().unwrap_or_else(|p| p.into_inner());
        let journaled = append_record(&self.path, &payload).is_ok();
        win.add(f);
        win.trim(now_us(), &self.retention);
        if journaled {
            win.journaled += n;
        }
        if win.journaled > 2 * win.live() + 1024 && rewrite(&self.path, &win).is_ok() {
            win.journaled = win.live();
        }
    }

    /// The rows `ask` names. Its `totals` add ONE worker row, first of its
    /// list and stamped just before the slice, that carries the counter sums
    /// of every older worker row this node keeps: what the lifetime totals of
    /// two views need, without a week of rows on every refresh.
    ///
    /// When their text would be longer than the ask allows, only how long it
    /// would be ([`Rows::too_large`]): the rows are counted first, and nothing
    /// is copied.
    pub fn rows(&self, ask: &Ask) -> Rows {
        let win = self.win.lock().unwrap_or_else(|p| p.into_inner());
        let (from, to) = (ask.from_us, ask.to_us);
        let worker = || {
            let named = ask.wants("worker");
            between(&win.worker, from, to, |r| r.at_us).filter(move |_| named)
        };
        let system = || {
            let named = ask.wants("system");
            between(&win.system, from, to, |r| r.at_us).filter(move |_| named)
        };
        let queue =
            || between(&win.queue, from, to, |r| r.bucket_us).filter(|r| ask.takes_queue(r));
        let parked =
            || between(&win.parked, from, to, |r| r.bucket_us).filter(|r| ask.takes_parked(r));
        let backlog =
            || between(&win.backlog, from, to, |r| r.bucket_us).filter(|r| ask.takes_backlog(r));
        let older = (ask.totals && ask.wants("worker"))
            .then(|| older_sums(&win, from))
            .flatten();
        if let Some(most) = ask.max_bytes {
            let cost = Rows::EMPTY_TEXT
                + older.as_ref().map_or(0, WorkerRow::text_cost)
                + worker().map(WorkerRow::text_cost).sum::<u64>()
                + system().map(SystemRow::text_cost).sum::<u64>()
                + queue().map(QueueRow::text_cost).sum::<u64>()
                + parked().map(ParkedRow::text_cost).sum::<u64>()
                + backlog().map(BacklogRow::text_cost).sum::<u64>();
            if cost > most {
                return Rows {
                    too_large: Some(cost),
                    ..Default::default()
                };
            }
        }
        Rows {
            worker: older.into_iter().chain(worker().cloned()).collect(),
            system: system().cloned().collect(),
            queue: queue().cloned().collect(),
            parked: parked().cloned().collect(),
            backlog: backlog().cloned().collect(),
            ..Default::default()
        }
    }

    /// How many system rows are stamped in `[from_us, to_us)`.
    pub fn system_count(&self, from_us: i64, to_us: i64) -> u64 {
        let win = self.win.lock().unwrap_or_else(|p| p.into_inner());
        between(&win.system, from_us, to_us, |r| r.at_us).len() as u64
    }

    /// The system rows of the first minute in `[from_us, to_us)` that has any,
    /// and the end of that minute: where the next one is asked for.
    pub fn system_minute(&self, from_us: i64, to_us: i64) -> Option<(Vec<SystemRow>, i64)> {
        let win = self.win.lock().unwrap_or_else(|p| p.into_inner());
        let first = between(&win.system, from_us, to_us, |r| r.at_us).next()?;
        let end = (trunc_us(first.at_us, US_PER_MIN) + US_PER_MIN).min(to_us);
        let rows = between(&win.system, from_us, end, |r| r.at_us);
        Some((rows.cloned().collect(), end))
    }

    /// Show `f` every queue row stamped in `[from_us, to_us)`. No row is
    /// copied; `f` runs under the store's lock.
    pub fn visit_queue_rows(&self, from_us: i64, to_us: i64, f: impl FnMut(&QueueRow)) {
        let win = self.win.lock().unwrap_or_else(|p| p.into_inner());
        between(&win.queue, from_us, to_us, |r| r.bucket_us).for_each(f);
    }

    /// Every row stamped in `[from_us, to_us)`.
    #[cfg(test)]
    pub fn range(&self, from_us: i64, to_us: i64) -> Rows {
        self.rows(&Ask::all(from_us, to_us))
    }
}

/// The counters of every worker row stamped before `from_us`, added up in one
/// row stamped just before it. `None` when there is no such row.
fn older_sums(win: &Window, from_us: i64) -> Option<WorkerRow> {
    let mut t: Option<WorkerRow> = None;
    for r in between(&win.worker, i64::MIN, from_us, |r| r.at_us) {
        let acc = t.get_or_insert_with(|| WorkerRow {
            at_us: from_us - 1,
            hostname: r.hostname.clone(),
            worker_id: r.worker_id,
            pid: 0,
            ..Default::default()
        });
        acc.push_requests += r.push_requests;
        acc.push_messages += r.push_messages;
        acc.pop_requests += r.pop_requests;
        acc.pop_messages += r.pop_messages;
        acc.ack_requests += r.ack_requests;
        acc.ack_messages += r.ack_messages;
        acc.ack_success += r.ack_success;
        acc.ack_failed += r.ack_failed;
        acc.transactions += r.transactions;
        acc.dlq += r.dlq;
        acc.db_errors += r.db_errors;
    }
    t
}

fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

fn append_record(path: &Path, payload: &[u8]) -> io::Result<()> {
    let mut rec = Vec::with_capacity(payload.len() + 12);
    rec.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    rec.extend_from_slice(&xxh3_64(payload).to_le_bytes());
    rec.extend_from_slice(payload);
    OpenOptions::new().append(true).open(path)?.write_all(&rec)
}

fn rewrite(path: &Path, win: &Window) -> io::Result<()> {
    let tmp = path.with_extension("db.tmp");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&tmp)?;
    file.write_all(MAGIC)?;
    // Several records, so none comes near MAX_RECORD however many rows live.
    const CHUNK: usize = 5_000;
    let mut put = |f: &Flush| -> io::Result<()> {
        let payload = serde_json::to_vec(f).map_err(io::Error::other)?;
        file.write_all(&(payload.len() as u32).to_le_bytes())?;
        file.write_all(&xxh3_64(&payload).to_le_bytes())?;
        file.write_all(&payload)
    };
    for c in win.worker.iter().cloned().collect::<Vec<_>>().chunks(CHUNK) {
        put(&Flush {
            worker: c.to_vec(),
            ..Default::default()
        })?;
    }
    for c in win.system.iter().cloned().collect::<Vec<_>>().chunks(CHUNK) {
        put(&Flush {
            system: c.to_vec(),
            ..Default::default()
        })?;
    }
    for c in win.queue.iter().cloned().collect::<Vec<_>>().chunks(CHUNK) {
        put(&Flush {
            queue: c.to_vec(),
            ..Default::default()
        })?;
    }
    for c in win.parked.iter().cloned().collect::<Vec<_>>().chunks(CHUNK) {
        put(&Flush {
            parked: c.to_vec(),
            ..Default::default()
        })?;
    }
    for c in win
        .backlog
        .iter()
        .cloned()
        .collect::<Vec<_>>()
        .chunks(CHUNK)
    {
        put(&Flush {
            backlog: c.to_vec(),
            ..Default::default()
        })?;
    }
    file.sync_all()?;
    std::fs::rename(tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A directory of the calling test's own. The clock does not tell two
    /// tests apart: started together, they read the same microsecond.
    fn dir() -> PathBuf {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let d = std::env::temp_dir().join(format!(
            "queen-dash-{}-{}-{}",
            std::process::id(),
            now_us(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn backlog_rows_survive_reopen_and_age_out_with_the_queue_rows() {
        let d = dir();
        let path = d.join("dash.db");
        let now = now_us();
        let keep = Retention {
            node_us: 3600 * US_PER_SEC,
            queue_us: 600 * US_PER_SEC,
            max_queue_rows: 100,
        };
        let row = |age_s: i64, pending: i64| BacklogRow {
            bucket_us: now - age_s * US_PER_SEC,
            at_us: now - age_s * US_PER_SEC,
            tenant: "t".into(),
            queue: String::new(),
            pending,
            processing: 0,
        };
        {
            let s = DashStore::open(path.clone(), keep).unwrap();
            s.append(Flush {
                backlog: vec![row(1200, 1), row(60, 2)],
                ..Default::default()
            });
        }
        let s = DashStore::open(path, keep).unwrap();
        let got = s.range(now - 3600 * US_PER_SEC, now + 1).backlog;
        assert_eq!(got.iter().map(|r| r.pending).collect::<Vec<_>>(), vec![2]);
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn rows_survive_reopen_and_a_torn_tail_is_cut() {
        let d = dir();
        let path = d.join("dash.db");
        let now = now_us();
        let keep = Retention {
            node_us: 3600 * US_PER_SEC,
            queue_us: 3600 * US_PER_SEC,
            max_queue_rows: 10,
        };
        {
            let s = DashStore::open(path.clone(), keep).unwrap();
            s.append(Flush {
                worker: vec![WorkerRow {
                    at_us: now,
                    hostname: "n1".into(),
                    push_messages: 7,
                    ..Default::default()
                }],
                queue: vec![QueueRow {
                    bucket_us: now,
                    tenant: "t".into(),
                    queue: "q".into(),
                    push_messages: 7,
                    ..Default::default()
                }],
                ..Default::default()
            });
        }
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&[9, 0, 0])
            .unwrap();
        let s = DashStore::open(path.clone(), keep).unwrap();
        let r = s.range(now - 1, now + 1);
        assert_eq!(r.worker.len(), 1);
        assert_eq!(r.queue[0].push_messages, 7);
        assert!(s.range(now + 1, now + 2).worker.is_empty());
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn queue_rows_are_capped_by_count_and_age() {
        let d = dir();
        let now = now_us();
        let s = DashStore::open(
            d.join("dash.db"),
            Retention {
                node_us: 3600 * US_PER_SEC,
                queue_us: 60 * US_PER_SEC,
                max_queue_rows: 3,
            },
        )
        .unwrap();
        let q = |t: i64| QueueRow {
            bucket_us: t,
            tenant: "t".into(),
            queue: "q".into(),
            ..Default::default()
        };
        s.append(Flush {
            queue: vec![
                q(now - 120 * US_PER_SEC),
                q(now - 3),
                q(now - 2),
                q(now - 1),
                q(now),
            ],
            ..Default::default()
        });
        let r = s.range(0, i64::MAX);
        assert_eq!(r.queue.len(), 3);
        assert_eq!(r.queue[0].bucket_us, now - 2);
        let _ = std::fs::remove_dir_all(d);
    }

    /// A row stamped before the last one, after the clock was set back, does
    /// not stay behind when its time is over, and every slice finds it.
    #[test]
    fn rows_stay_in_order_when_the_clock_is_set_back() {
        let d = dir();
        let now = now_us();
        let keep = Retention {
            node_us: 3600 * US_PER_SEC,
            queue_us: 3600 * US_PER_SEC,
            max_queue_rows: 100,
        };
        let s = DashStore::open(d.join("dash.db"), keep).unwrap();
        let ago = |s: i64| now - s * US_PER_SEC;
        let row = |at_us: i64| WorkerRow {
            at_us,
            ..Default::default()
        };
        let put = |at: i64| {
            s.append(Flush {
                worker: vec![row(at)],
                ..Default::default()
            })
        };
        put(ago(0));
        put(ago(7200));
        let stamps = |from: i64, to: i64| -> Vec<i64> {
            s.range(from, to).worker.iter().map(|r| r.at_us).collect()
        };
        assert_eq!(stamps(0, i64::MAX), [ago(0)]);

        let mut all = vec![ago(0)];
        for a in [100, 200, 150, 150, 300, 10] {
            put(ago(a));
            all.push(ago(a));
        }
        all.sort_unstable();
        for from in [0, 10, 11, 100, 150, 151, 250, 400] {
            for to in [0, 9, 10, 100, 149, 150, 300] {
                let (from, to) = (ago(from), ago(to));
                let want = all.iter().filter(|t| from <= **t && **t < to);
                let want: Vec<i64> = want.copied().collect();
                assert_eq!(stamps(from, to), want, "[{from}, {to})");
            }
        }
        let _ = std::fs::remove_dir_all(d);
    }

    #[test]
    fn an_ask_gets_the_kinds_it_names_and_no_more_than_it_may() {
        let d = dir();
        let now = now_us();
        let day = 24 * 3600 * US_PER_SEC;
        let keep = Retention {
            node_us: 8 * day,
            queue_us: 2 * day,
            max_queue_rows: 1_000_000,
        };
        let s = DashStore::open(d.join("dash.db"), keep).unwrap();
        let mut f = Flush::default();
        for m in 0..500 {
            let at_us = now - m * 60 * US_PER_SEC;
            f.worker.push(WorkerRow {
                at_us,
                hostname: "n1".into(),
                push_messages: 1,
                ..Default::default()
            });
            f.system.push(SystemRow {
                at_us,
                hostname: "n1".into(),
                metrics_json: "{\"cpu\":{}}".into(),
                ..Default::default()
            });
            for (tenant, queue) in [("t1", "a"), ("t1", "b"), ("t2", "a")] {
                let (tenant, queue) = (tenant.to_string(), queue.to_string());
                f.backlog.push(BacklogRow {
                    bucket_us: at_us,
                    tenant: tenant.clone(),
                    queue: if queue == "a" {
                        String::new()
                    } else {
                        queue.clone()
                    },
                    ..Default::default()
                });
                f.parked.push(ParkedRow {
                    bucket_us: at_us,
                    tenant: tenant.clone(),
                    queue: queue.clone(),
                    ..Default::default()
                });
                f.queue.push(QueueRow {
                    bucket_us: at_us,
                    tenant,
                    queue,
                    ..Default::default()
                });
            }
        }
        s.append(f);
        let lens = |r: &Rows| {
            [
                r.worker.len(),
                r.system.len(),
                r.queue.len(),
                r.parked.len(),
                r.backlog.len(),
            ]
        };
        let (from, to) = (0, i64::MAX);
        assert_eq!(
            lens(&s.range(from, to)),
            [500, 500, 1_500, 1_500, 1_500],
            "every kind of every tenant"
        );
        assert_eq!(
            lens(&s.rows(&Ask::of(&["system"], from, to))),
            [0, 500, 0, 0, 0]
        );
        // A kind of a later release that this node has never heard of.
        assert_eq!(
            lens(&s.rows(&Ask::of(&["worker", "weather"], from, to))),
            [500, 0, 0, 0, 0]
        );
        let of = |tenant: &str, queue: Option<&str>| {
            s.rows(&Ask {
                tenant: Some(tenant.into()),
                queue: queue.map(str::to_string),
                ..Ask::of(&["queue", "parked", "backlog"], from, to)
            })
        };
        let t1 = of("t1", None);
        assert_eq!(lens(&t1), [0, 0, 1_000, 1_000, 1_000]);
        assert!(t1.queue.iter().all(|r| r.tenant == "t1"));
        assert!(t1.parked.iter().all(|r| r.tenant == "t1"));
        assert!(t1.backlog.iter().all(|r| r.tenant == "t1"));
        // One queue: its rows, and the tenant's own backlog rows, which say
        // that there was a reading.
        let a = of("t1", Some("a"));
        assert_eq!(lens(&a), [0, 0, 500, 500, 500]);
        assert!(a.queue.iter().all(|r| r.queue == "a"));
        let b = of("t1", Some("b"));
        assert_eq!(lens(&b), [0, 0, 500, 500, 1_000]);
        // The older rows' sums come with the worker rows only.
        let sums = Ask {
            totals: true,
            ..Ask::of(&["worker"], now, to)
        };
        let w = s.rows(&sums).worker;
        assert_eq!((w.len(), w[0].push_messages), (2, 499));
        let none = Ask {
            totals: true,
            ..Ask::of(&["system"], now, to)
        };
        assert_eq!(lens(&s.rows(&none)), [0, 1, 0, 0, 0]);

        // No more than the asker has room for: then only how much it is.
        let whole = Ask::of(&["queue"], from, to);
        let cost = s.rows(&whole).text_cost();
        let allowed = |max: u64| {
            s.rows(&Ask {
                max_bytes: Some(max),
                ..whole.clone()
            })
        };
        assert_eq!(lens(&allowed(cost)), [0, 0, 1_500, 0, 0]);
        assert_eq!(allowed(cost).too_large, None);
        assert_eq!(lens(&allowed(cost - 1)), [0; 5]);
        assert_eq!(allowed(cost - 1).too_large, Some(cost));
        // Counting copies nothing.
        let (_, peak) = crate::test_alloc::peak_during(|| allowed(cost - 1));
        if let Some(peak) = peak {
            assert!(peak < 4 << 10, "{peak} bytes to count {cost}");
        }
        let _ = std::fs::remove_dir_all(d);
    }
}
