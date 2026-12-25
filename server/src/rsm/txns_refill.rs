//! The boot's refill of the `txns` rows' hash lists from the queue logs.
//!
//! A checkpoint stores a `txns` row without its hash list
//! ([`crate::rsm::dedup::txns_without_hashes`]): every one of those hashes is
//! already in the message record its append wrote to the queue log, and the
//! queue log keeps that record as long as the row can exist. A record dies
//! only below its partition's `txns_start` ([`crate::rsm::qlog::QLog`]'s
//! reclaim), and rows start at `rows_start`, never below `txns_start`
//! ([`crate::rsm::store::rows::PartitionRow::rows_start`]). So the store loads
//! the rows without them, and this step reads them back after the queue logs
//! open and before the replay or any reader runs.
//!
//! The rows are read file by file, not row by row: the records every
//! partition's rows need are gathered from the indexes first
//! ([`QLogReader::refill_reads`], the same records a committed-frames read of
//! each partition would take), then each `.qlog` file that holds some is read
//! once, front to back in large reads, [`READERS`] files at a time. One small
//! `pread` per row was ~160 µs on a network disk: 4.4 million rows took
//! 12 minutes on stage (2026-10-20), where a pass over the same files is bound
//! by the disk's throughput.
//!
//! A row whose record is gone is one a committed watermark, or a partition
//! delete, removed after the checkpoint was taken: the file's reclaim judged
//! it from applied state the checkpoint did not hold yet. That entry is above
//! the durable index, so the replay removes the row again before this node
//! leads (I13) or serves a read. Such a row is left as it is and counted.
//!
//! So is one whose record has not come yet: a namespace that moves here
//! brings its rows apart from its messages ([`crate::rsm::moving`]), and a row
//! can come first. The record fills it when it is applied
//! ([`crate::rsm::store::Writes::refill_arrived`]).

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use crate::rsm::qlog::set::QLogReader;
use crate::rsm::qlog::{in_parallel, CommittedFrame};
use crate::rsm::store::rows::partition_decode;
use crate::rsm::store::{keys, Keyspace, Reads, Store, StoreError, TypedReads};

/// Files read at once. Each is read front to back in large reads, so a few in
/// flight keep a network disk at its throughput; more only add seeks.
const READERS: usize = 8;

/// Partitions looked up per read of the store.
const LOOKUP_PIECE: usize = 1 << 16;

/// A partition's rows without hashes, `(base_offset, end)` in key order.
type Group = (u64, Vec<(u64, u64)>);
/// `(queue_id, pid, from_base, committed_end)` ([`QLogReader::refill_reads`]).
type Span = (u64, u64, u64, u64);

/// The spans of `groups` (ascending pids), and how many of their rows belong
/// to no partition. Partitions close together are read in one scan; the ones
/// far apart, each on its own.
fn spans_of<S: Store + ?Sized>(store: &S, groups: &[Group]) -> io::Result<(Vec<Span>, usize)> {
    let (Some(first), Some(last)) = (groups.first(), groups.last()) else {
        return Ok((Vec::new(), 0));
    };
    let span = |pid: u64, tenant: &str, queue: &str, rows: &[(u64, u64)]| {
        let from = rows.first().map_or(0, |r| r.0);
        let to = rows.last().map_or(0, |r| r.1.saturating_add(1));
        (QLogReader::queue_id_of(tenant, queue), pid, from, to)
    };
    let mut out = Vec::with_capacity(groups.len());
    let mut orphaned = 0;
    let dense = (last.0 - first.0) / 8 <= groups.len() as u64;
    store
        .read(|r| {
            if !dense {
                for (pid, rows) in groups {
                    match r.partition(*pid)? {
                        Some(p) => out.push(span(*pid, &p.tenant, &p.queue, rows)),
                        None => orphaned += rows.len(),
                    }
                }
                return Ok(());
            }
            let mut left = groups.iter().peekable();
            let mut corrupt = false;
            r.scan_raw(
                Keyspace::Partitions,
                &keys::pid(first.0),
                &[],
                usize::MAX,
                &mut |key, value| {
                    let Some(at) = keys::pid_of(key) else {
                        corrupt = true;
                        return false;
                    };
                    while let Some((_, rows)) = left.next_if(|(pid, _)| *pid < at) {
                        orphaned += rows.len();
                    }
                    if let Some((pid, rows)) = left.next_if(|(pid, _)| *pid == at) {
                        match partition_decode(value) {
                            Ok(p) => out.push(span(*pid, &p.tenant, &p.queue, rows)),
                            Err(_) => {
                                corrupt = true;
                                return false;
                            }
                        }
                    }
                    left.peek().is_some()
                },
            )?;
            if corrupt {
                return Err(StoreError::corrupt(Keyspace::Partitions, "partition row"));
            }
            orphaned += left.map(|(_, rows)| rows.len()).sum::<usize>();
            Ok(())
        })
        .map_err(io_err)?;
    Ok((out, orphaned))
}

/// What one refill did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Refilled {
    /// Rows the store loaded without their hash lists.
    pub rows: usize,
    /// Rows that took them back from the queue log.
    pub refilled: usize,
    /// Rows whose record the queue log does not hold: removed again by the
    /// replay, or filled by a record that comes later (see the module header).
    pub missing: usize,
    /// Rows of a partition the store no longer has (a delete still sweeping).
    pub orphaned: usize,
    /// Sealed files whose hash sidecar answered instead of the file
    /// ([`crate::rsm::qlog::hashside`]).
    pub sidecars: usize,
    /// Bytes read: the sidecars' and the files'.
    pub read_bytes: u64,
}

fn io_err(e: crate::rsm::store::StoreError) -> io::Error {
    io::Error::other(format!("txns refill: {e}"))
}

/// Put back the hash lists of every `txns` row `store` holds without them,
/// reading them from `reader`'s queue logs. A boot step: nothing else may
/// write the store meanwhile.
pub fn refill<S: Store + ?Sized>(store: &S, reader: &QLogReader) -> io::Result<Refilled> {
    let t0 = Instant::now();
    let groups = store.txns_without_hashes().map_err(io_err)?;
    let mut out = Refilled::default();
    if groups.is_empty() {
        return Ok(out);
    }
    // Each partition's rows, and the span of its queue log they cover. The
    // partitions come in pid order: pieces of them are looked up side by side.
    out.rows = groups.iter().map(|(_, rows)| rows.len()).sum();
    let pieces: Vec<&[Group]> = groups.chunks(LOOKUP_PIECE).collect();
    let looked = in_parallel(pieces.len(), |i| spans_of(store, pieces[i]));
    let mut spans = Vec::with_capacity(groups.len());
    for piece in looked {
        let (found, orphaned) = piece?;
        spans.extend(found);
        out.orphaned += orphaned;
    }
    let files = reader.refill_reads(&spans);
    drop(spans);
    let next = AtomicUsize::new(0);
    let failed: Mutex<Option<io::Error>> = Mutex::new(None);
    let total: Mutex<(usize, usize, usize, u64)> = Mutex::new((0, 0, 0, 0));
    // Each reader puts back what its file holds: no two files answer for the
    // same row, and the rows' table takes writers of different rows at once.
    std::thread::scope(|s| {
        for _ in 0..READERS.min(files.len()) {
            s.spawn(|| {
                let mut buf = Vec::new();
                while failed.lock().unwrap_or_else(|e| e.into_inner()).is_none() {
                    let Some(file) = files.get(next.fetch_add(1, Ordering::Relaxed)) else {
                        break;
                    };
                    let done = file.read(&mut buf).and_then(|read| {
                        let (m, refilled) = refill_from(store, &groups, read.frames)?;
                        Ok((m, refilled, usize::from(read.sidecar), read.bytes))
                    });
                    match done {
                        Ok((m, refilled, sidecar, bytes)) => {
                            let mut t = total.lock().unwrap_or_else(|e| e.into_inner());
                            t.0 += m;
                            t.1 += refilled;
                            t.2 += sidecar;
                            t.3 += bytes;
                        }
                        Err(e) => {
                            failed
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get_or_insert(e);
                        }
                    }
                }
            });
        }
    });
    if let Some(e) = failed.into_inner().unwrap_or_else(|e| e.into_inner()) {
        return Err(e);
    }
    let (matched, refilled, sidecars, bytes) =
        total.into_inner().unwrap_or_else(|e| e.into_inner());
    out.refilled = refilled;
    out.missing = (out.rows - out.orphaned).saturating_sub(matched);
    out.sidecars = sidecars;
    out.read_bytes = bytes;
    tracing::info!(
        target: "rsm",
        rows = out.rows,
        refilled = out.refilled,
        missing = out.missing,
        orphaned = out.orphaned,
        files = files.len(),
        sidecars,
        read_mb = bytes >> 20,
        ms = t0.elapsed().as_millis() as u64,
        "txns rows refilled from the queue logs",
    );
    if out.missing > 0 {
        tracing::warn!(
            target: "rsm",
            missing = out.missing,
            "txns rows whose record the queue log does not hold: a watermark after the \
             checkpoint removed it, and the replay removes the row again, or the row is of a \
             namespace that is moving here, and its messages come later and fill it",
        );
    }
    Ok(out)
}

/// Read, on a thread of its own, every index the boot mapped without reading
/// it ([`QLogReader::check_indexes`]): what retention waits for before it
/// judges a file. Started once the node's boot reads are done (this refill
/// first), so the two do not share the disk.
pub fn spawn_index_check(reader: QLogReader) {
    let spawned = std::thread::Builder::new()
        .name("queen-qlog-check".into())
        .spawn(move || {
            let t0 = Instant::now();
            match reader.check_indexes() {
                Ok((read, rebuilt)) => tracing::info!(
                    target: "rsm",
                    indexes = read,
                    rebuilt,
                    ms = t0.elapsed().as_millis() as u64,
                    "rsm qlog: the indexes the boot mapped are read and checked",
                ),
                Err(e) => tracing::error!(
                    target: "rsm",
                    error = %e,
                    "rsm qlog: checking the indexes failed: retention judges no file whose \
                     index is unchecked until the next restart",
                ),
            }
        });
    if let Err(e) = spawned {
        tracing::error!(target: "rsm", error = %e, "rsm qlog: the index check did not start");
    }
}

/// Build, on a thread of its own, the hash sidecars the queue logs owe
/// ([`crate::rsm::qlog::hashside`]): every file the roll seals or compaction
/// rewrites, and every sealed file this boot's refill read itself, so the
/// next boot reads the sidecars. It drains the logs' queues while they hold
/// work and looks again every half second, and ends with the logs (it holds
/// them weakly). Started after the boot's reads, as the index check is.
pub fn spawn_hashside_builder(reader: &QLogReader) {
    if !crate::rsm::qlog::hashside::enabled() {
        return;
    }
    let builder = reader.hashside_builder();
    let spawned = std::thread::Builder::new()
        .name("queen-qlog-hashside".into())
        .spawn(move || loop {
            let t0 = Instant::now();
            let Some((built, bytes)) = builder.round(t0 + std::time::Duration::from_secs(1)) else {
                return;
            };
            if built > 0 && t0.elapsed() >= std::time::Duration::from_millis(500) {
                tracing::info!(
                    target: "rsm",
                    built,
                    kb = bytes >> 10,
                    ms = t0.elapsed().as_millis() as u64,
                    "rsm qlog hash sidecars built",
                );
            }
            if built == 0 {
                std::thread::sleep(std::time::Duration::from_millis(500));
            }
        });
    if let Err(e) = spawned {
        tracing::error!(target: "rsm", error = %e, "rsm qlog: the hash sidecar builder did not start");
    }
}

/// One file's records, `(pid, frame)`, put into the rows they belong to: a row
/// takes the hash list of the record with its base, its end and `16 * count`
/// bytes of hashes. Returns the rows matched and the rows the store refilled.
/// A record in a partition's span that no row asks for is skipped.
fn refill_from<S: Store + ?Sized>(
    store: &S,
    groups: &[Group],
    mut frames: Vec<(u64, CommittedFrame)>,
) -> io::Result<(usize, usize)> {
    frames.sort_unstable_by_key(|(pid, f)| (*pid, f.base_offset));
    let (mut matched, mut refilled) = (0usize, 0usize);
    let mut at = 0;
    for run in frames.chunk_by_mut(|a, b| a.0 == b.0) {
        let pid = run[0].0;
        at += groups[at..].partition_point(|(p, _)| *p < pid);
        let Some((_, rows)) = groups.get(at).filter(|(p, _)| *p == pid) else {
            continue;
        };
        let mut fill: Vec<(u64, Vec<u8>)> = Vec::with_capacity(run.len());
        for (_, f) in run.iter_mut() {
            let Ok(i) = rows.binary_search_by_key(&f.base_offset, |r| r.0) else {
                continue;
            };
            let end = rows[i].1;
            let count = end.saturating_add(1).saturating_sub(f.base_offset);
            if f.end == end.saturating_add(1) && f.hashes.len() as u64 == 16 * count {
                fill.push((f.base_offset, std::mem::take(&mut f.hashes)));
            }
        }
        matched += fill.len();
        refilled += store.refill_txns(pid, &fill).map_err(io_err)?;
    }
    Ok((matched, refilled))
}
