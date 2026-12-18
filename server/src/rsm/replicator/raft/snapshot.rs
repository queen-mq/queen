//! Snapshots between the nodes of a cluster.
//!
//! openraft sends a snapshot to a follower only when the entries it needs were
//! purged (the purge driver keeps them while every live follower still needs
//! them, so that is a node that was down for long, or a new one). The snapshot
//! is this node's data as crash recovery sees it:
//!
//! - `store/data.mdb`: a consistent copy of the store's committed image
//!   ([`crate::rsm::store::Store::copy_checkpoint`]), which reopens at its
//!   checkpoint `applied` index;
//! - `qlog/…` and `seg/…`: every queue-log and segment file, hard-linked at
//!   send time (retention paused meanwhile), so every payload the store names
//!   and every entry above the checkpoint is there.
//!
//! # A delta
//!
//! A member that has most of the log already — it was away, and the leader
//! purged past it — is sent only what it lacks. Before it builds anything the
//! sender asks the member where its log stands (`/raft/v1/snapshot/basis`:
//! the index it applied, and its queue-log layout); with the same layout, the
//! snapshot carries the store and, instead of every queue-log file, the RUNS
//! of records above that index ([`crate::rsm::qlog::SeqRun`], `qdelta/…`).
//! The member keeps its own files, cuts them above the basis, and appends the
//! runs byte for byte ([`crate::rsm::qlog::QLog::append_raw`]): a member back
//! from an hour away receives an hour of records, not the leader's whole log.
//! A member that does not answer, or answers with another layout, or an empty
//! one, gets the whole state as before.
//!
//! # The stream
//!
//! ```text
//! "QSNP" | version:u8 | header_len:u32 | header JSON {vote, meta, applied, applied_term, files}
//! file bytes, in header order, each exactly its `len`
//! xxh3_64 of every file byte:u64
//! ```
//!
//! # Installing
//!
//! A snapshot replaces the store and the queue logs under the apply thread,
//! the planner and every reader. That is done at BOOT, never live:
//!
//! 1. the follower stages the files (`snapshots/recv-*`, fsynced) and writes
//!    `snapshot.pending` BEFORE it hands the snapshot to openraft — openraft
//!    purges its log right after an install, so a crash anywhere later must
//!    still find the snapshot;
//! 2. openraft calls the state machine's `install_snapshot`, which asks for a
//!    restart and stops openraft (nothing more may be applied to the store the
//!    snapshot replaces); the node exits;
//! 3. at the next boot, [`apply_pending`] swaps the staged directories in,
//!    cuts the queue logs above the store's checkpoint, and records the
//!    snapshot as the purge point. A marker that openraft never acted on (the
//!    node already had as much) is discarded instead. The swap is resumable:
//!    `snapshot.swapping` marks it started.

use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::{Body, Bytes};
use axum::http::StatusCode;
use futures_util::StreamExt;
use openraft::errors::RaftError;
use openraft::raft::SnapshotResponse;
use serde::{Deserialize, Serialize};

use super::log_store::{state_after_snapshot, write_atomic};
use super::network::{post, post_status, Fail, HttpClient};
use super::state_machine::{Checkpoint, MembershipAt, Snapshot};
use super::types::{
    applied_log_id, LogId, NodeId, SnapshotMeta, StoredMembership, TypeConfig, Vote,
};
use super::RaftHandle;
use crate::rsm::qlog::set::{QLogReader, QLogSet};
use crate::rsm::qlog::QLogOptions;
use crate::rsm::store::Store;

const MAGIC: &[u8; 4] = b"QSNP";
const VERSION: u8 = 1;
/// Version 2: each file's bytes are followed by their own xxh3, and a file
/// the member kept from a stream that broke (`have`) is not in the stream.
/// Sent only to a member that says it reads it ([`Basis::resume`]).
const VERSION_RESUME: u8 = 2;
/// Under [`SNAP_DIR`]: the files a whole-state stream brought, each checked
/// against its own checksum, kept when the stream breaks so that the next one
/// sends only the rest; and their list.
const PARTIAL: &str = "recv-partial";
const PARTIAL_LIST: &str = "received.json";
/// A kept partial older than this is removed at boot: no sender is coming
/// back for it.
const PARTIAL_KEEP: Duration = Duration::from_secs(24 * 3600);
/// The data directory's snapshot area: `send-*` (links being sent),
/// `recv-*` (a received snapshot, staged), `replaced` (what a swap moved out).
pub const SNAP_DIR: &str = "snapshots";
pub const PENDING: &str = "snapshot.pending";
pub const SWAPPING: &str = "snapshot.swapping";
const CHUNK: usize = 1 << 20;

/// `QUEEN_RAFT_SNAPSHOT_BYTES_PER_S`: the most bytes a second this node
/// sends of a snapshot (to a member, or a standby's seed). `0`, the default:
/// as fast as the disk and the network go. A limit spares the leader's disk
/// and network while it serves (replacing a node of a big sub-cluster); the
/// cost is a longer transfer, during which the member is not a voter yet.
pub(crate) fn send_limit_from_env() -> u64 {
    std::env::var("QUEEN_RAFT_SNAPSHOT_BYTES_PER_S")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

/// Keeps a sender at `limit` bytes a second (`0`: no limit): after each
/// piece, it sleeps for as long as the bytes so far are ahead of the limit.
struct Pace {
    limit: u64,
    started: std::time::Instant,
    sent: u64,
}

impl Pace {
    fn new(limit: u64) -> Pace {
        Pace {
            limit,
            started: std::time::Instant::now(),
            sent: 0,
        }
    }

    /// `n` more bytes went out: wait as long as they are early.
    fn sent(&mut self, n: usize) {
        if self.limit == 0 {
            return;
        }
        self.sent += n as u64;
        let due = Duration::from_secs_f64(self.sent as f64 / self.limit as f64);
        let at = self.started.elapsed();
        if due > at {
            std::thread::sleep(due - at);
        }
    }
}

/// A restart this node asked for: a received snapshot waits to be swapped in.
#[derive(Default)]
pub(crate) struct Restart {
    requested: AtomicBool,
    why: Mutex<Option<String>>,
}

impl Restart {
    pub(crate) fn request(&self, why: String) {
        *self.why.lock().expect("restart") = Some(why);
        self.requested.store(true, Ordering::Release);
    }

    /// Why, once asked.
    pub(crate) fn requested(&self) -> Option<String> {
        if self.requested.load(Ordering::Acquire) {
            self.why.lock().expect("restart").clone()
        } else {
            None
        }
    }
}

/// Copies the store's checkpoint into a directory; answers the applied index
/// and term the copy holds.
pub(crate) type CopyStore = Box<dyn Fn(&Path) -> io::Result<(u64, u64)> + Send + Sync>;

/// Copies the trace environment (`rsm/traces.rs`) into a directory when the
/// snapshot carries it; answers whether it does.
pub(crate) type CopyTraces = Box<dyn Fn(&Path) -> io::Result<bool> + Send + Sync>;

/// Told the RSM index of the checkpoint a streamed snapshot holds
/// ([`stream_checkpoint`]).
pub(crate) type Held = Arc<dyn Fn(u64) + Send + Sync>;

/// Told, while a snapshot goes to a member, which member and the RSM index of
/// the checkpoint it carries: once the copy is made and again with every piece
/// the member makes room for. The leader keeps its log from there for that
/// member ([`super::RaftOpts::member_hold`]), so the member, once it restarted
/// on the snapshot, catches up from the log instead of being sent another.
pub(crate) type Sending = Arc<dyn Fn(NodeId, u64) + Send + Sync>;

/// What a node needs to send its snapshot.
pub(crate) struct SendCtx {
    pub(crate) data_dir: PathBuf,
    pub(crate) copy_store: CopyStore,
    pub(crate) copy_traces: CopyTraces,
    pub(crate) qlog: QLogReader,
    /// The membership in force at the copied checkpoint.
    pub(crate) membership_at: MembershipAt,
    /// See [`Sending`]; `None`: nothing is held for the member.
    pub(crate) sending: Option<Sending>,
}

impl SendCtx {
    pub(crate) fn new<S: Store + 'static>(
        data_dir: PathBuf,
        store: Arc<S>,
        qlog: QLogReader,
        membership_at: MembershipAt,
    ) -> SendCtx {
        let traces_dir = data_dir.join(crate::rsm::traces::DIR);
        let versions = store.clone();
        SendCtx {
            data_dir,
            copy_store: Box::new(move |dir| {
                store
                    .copy_checkpoint(dir)
                    .map_err(|e| io::Error::other(format!("copy the store: {e}")))
            }),
            copy_traces: Box::new(move |dir| {
                // Catalogue version 4 only (traces on disk). Below it no trace
                // was ever written there — the receiver's correct trace store
                // is the empty one — and a 2.0.x receiver refuses a `traces/`
                // path, so nothing is sent.
                use crate::rsm::store::TypedReads;
                let cluster = versions
                    .read(|r| r.cluster_version())
                    .map_err(|e| io::Error::other(format!("read the cluster version: {e}")))?;
                if !crate::rsm::effect::cluster_allows(cluster, crate::rsm::effect::VERSION_4) {
                    return Ok(false);
                }
                let traces = crate::rsm::traces::lookup(&traces_dir).ok_or_else(|| {
                    io::Error::other("the trace store is not open on this node; try again")
                })?;
                traces
                    .copy_to(dir)
                    .map_err(|e| io::Error::other(format!("copy the trace store: {e}")))?;
                Ok(true)
            }),
            qlog,
            membership_at,
            sending: None,
        }
    }
}

/// What a node needs to receive one.
pub(crate) struct RecvCtx {
    pub(crate) data_dir: PathBuf,
    pub(crate) restart: Arc<Restart>,
    /// One transfer at a time: every transfer writes the same
    /// `snapshot.pending` (through the same `.tmp`), so a second is refused
    /// while one runs, and the leader sends again.
    pub(crate) receiving: tokio::sync::Mutex<()>,
    /// Where this node's log stands, for a sender that may send a delta.
    /// `None`: it is not told, and gets the whole state.
    pub(crate) basis: Option<BasisOf>,
}

#[derive(Serialize, Deserialize)]
struct Header {
    vote: Vote,
    meta: SnapshotMeta,
    /// Where the copied store reopens: its checkpoint.
    applied: u64,
    applied_term: u64,
    files: Vec<FileEntry>,
    /// A DELTA (see the module header): the receiver's log already holds
    /// every record up to this RSM index, and the files carry only the runs
    /// above it (`qdelta/…`) besides the store. `None`: the whole state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    basis: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
struct FileEntry {
    /// Relative to the snapshot root, `/`-separated.
    path: String,
    len: u64,
    /// [`VERSION_RESUME`]: the member kept this file from a stream that
    /// broke, and the sender's copy has this xxh3 too; its bytes are not in
    /// the stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    have: Option<u64>,
    /// Where the sender reads it, when not at `path` from its first byte: a
    /// file under the staging directory and an offset (a delta's run is a
    /// slice of a queue-log file). Never sent.
    #[serde(skip)]
    source: Option<(String, u64)>,
}

/// Where a member's log stands, as it answers `/raft/v1/snapshot/basis`
/// before a snapshot is built for it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Basis {
    /// The RSM index the member applied: its queue logs hold every record up
    /// to it.
    pub(crate) applied: u64,
    /// Its queue-log layout ([`QLogReader::lanes`], [`QLogReader::shards`]):
    /// a delta's runs land in the logs of the same name only under the same.
    pub(crate) lanes: u64,
    pub(crate) shards: u64,
    /// It reads a [`VERSION_RESUME`] stream. A member before it says nothing.
    #[serde(default)]
    pub(crate) resume: bool,
    /// The files it kept from a whole-state stream that broke ([`PARTIAL`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) kept: Vec<Kept>,
}

/// A file a member kept from a stream that broke, with the xxh3 its bytes
/// were checked against.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Kept {
    pub(crate) path: String,
    pub(crate) len: u64,
    pub(crate) xxh3: u64,
}

/// The files kept under `data_dir` from a stream that broke.
pub(crate) fn kept(data_dir: &Path) -> Vec<Kept> {
    let dir = data_dir.join(SNAP_DIR).join(PARTIAL);
    fs::read(dir.join(PARTIAL_LIST))
        .ok()
        .and_then(|b| serde_json::from_slice::<Vec<Kept>>(&b).ok())
        .unwrap_or_default()
        .into_iter()
        .filter(|k| {
            safe_rel(&k.path).is_ok_and(|rel| {
                fs::metadata(dir.join(rel)).is_ok_and(|m| m.is_file() && m.len() == k.len)
            })
        })
        .collect()
}

/// Remove a kept partial older than [`PARTIAL_KEEP`] (boot).
fn prune_partial(data_dir: &Path) {
    let dir = data_dir.join(SNAP_DIR).join(PARTIAL);
    let old = fs::metadata(dir.join(PARTIAL_LIST))
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .is_none_or(|age| age > PARTIAL_KEEP);
    if old && dir.exists() {
        let _ = fs::remove_dir_all(&dir);
    }
}

/// Answers `/raft/v1/snapshot/basis` on a member.
pub(crate) type BasisOf = Box<dyn Fn() -> Basis + Send + Sync>;

/// `snapshot.pending` / `snapshot.swapping`.
#[derive(Serialize, Deserialize)]
struct Pending {
    /// The staged snapshot, relative to the data directory.
    staged: String,
    applied: u64,
    applied_term: u64,
    last_log_id: Option<LogId>,
    membership: StoredMembership,
    /// Whether the snapshot carries the trace environment (`traces/`). One
    /// that does not replaces this node's with an empty one at the swap. A
    /// marker an older build wrote has no such field: it carried none.
    #[serde(default)]
    traces: bool,
    /// A delta's basis ([`Header::basis`]): the swap keeps this node's queue
    /// logs, cut above it, and appends the runs. `None`: the whole state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    basis: Option<u64>,
}

fn stamp() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

// ---------------------------------------------------------------------------
// Sending
// ---------------------------------------------------------------------------

/// Hard-link every regular file under `src` into `dst` (same layout), except
/// temporaries. A sealed file's `.qidx` goes with it: it indexes bytes that
/// are sent unchanged, so the receiver opens it (verifying it, and rebuilding
/// only one that fails) instead of reading every file of the snapshot again
/// to rebuild them all. A file that vanishes between the listing and the link
/// was reclaimed as dead: skipped.
///
/// A queue log's files are taken NEWEST first, and a file created ahead of
/// its roll and not taken yet is left out (`qlog::is_precreated_file`): each
/// file is sent as far as it went when it was linked, so the receiver must
/// never get a live file newer than one it got mid-write — that older file
/// would reopen as SEALED with a torn tail, which is corruption. Newest first,
/// a file that is live when linked had its predecessor sealed (whole and
/// fsynced) before, and that predecessor is linked after; a file created ahead
/// may turn live after the listing, so it is never sent.
fn link_tree(src: &Path, dst: &Path, rel: &str, out: &mut Vec<FileEntry>) -> io::Result<()> {
    let rd = match fs::read_dir(src) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    fs::create_dir_all(dst)?;
    let mut names: Vec<_> = rd.collect::<Result<Vec<_>, _>>()?;
    names.sort_by_key(|e| std::cmp::Reverse(e.file_name()));
    for e in names {
        let name = e.file_name();
        let Some(n) = name.to_str() else { continue };
        let ft = e.file_type()?;
        let child_rel = format!("{rel}/{n}");
        if ft.is_dir() {
            // A retired queue-log directory (`q<id>.dead`): on its way out.
            if n.contains(".dead") {
                continue;
            }
            link_tree(&e.path(), &dst.join(n), &child_rel, out)?;
            continue;
        }
        if !ft.is_file() || n.ends_with(".tmp") || n.contains(".compact") || n.ends_with(".dead") {
            continue;
        }
        if n.ends_with(".qlog") {
            match crate::rsm::qlog::is_precreated_file(&e.path()) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            }
        }
        match fs::hard_link(e.path(), dst.join(n)) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        }
        let len = fs::metadata(dst.join(n))?.len();
        out.push(FileEntry {
            path: child_rel,
            len,
            have: None,
            source: None,
        });
    }
    Ok(())
}

/// Build what is sent: the store copy, then links to every log file — or,
/// for a member whose log already reaches `basis`, the runs of records above
/// it ([`materialize_runs`]). Answers the store's checkpoint, its term, the
/// files, and the basis it used (none when it built the whole state).
fn materialize(
    ctx: &SendCtx,
    dir: &Path,
    basis: Option<u64>,
) -> io::Result<(u64, u64, Vec<FileEntry>, Option<u64>)> {
    fs::create_dir_all(dir)?;
    let _paused = ctx.qlog.pause_reclaim();
    let (applied, term) = (ctx.copy_store)(&dir.join("store"))?;
    let mut files = vec![FileEntry {
        path: "store/data.mdb".into(),
        len: fs::metadata(dir.join("store").join("data.mdb"))?.len(),
        have: None,
        source: None,
    }];
    // The trace environment AFTER the store: every trace of an entry at or
    // below the store copy's index was committed before that copy began, so
    // this copy holds them, and its own applied index tells the receiver which
    // entries above the store's index to skip the trace half of.
    let traces = dir.join(crate::rsm::traces::DIR);
    if (ctx.copy_traces)(&traces)? {
        files.push(FileEntry {
            path: format!("{}/data.mdb", crate::rsm::traces::DIR),
            len: fs::metadata(traces.join("data.mdb"))?.len(),
            have: None,
            source: None,
        });
    }
    // A basis at or above the copy: the member has as much as this already;
    // the whole state is what openraft asked for.
    let basis = basis.filter(|b| *b < applied);
    match basis {
        Some(after) => materialize_runs(ctx, dir, after, applied, &mut files)?,
        None => link_tree(ctx.qlog.root(), &dir.join("qlog"), "qlog", &mut files)?,
    }
    link_tree(
        &ctx.data_dir.join("seg"),
        &dir.join("seg"),
        "seg",
        &mut files,
    )?;
    Ok((applied, term, files, basis))
}

/// A delta's queue-log part: every run of records with `seq` in
/// `(after, upto]` ([`QLogReader::seq_runs`]), each its own file
/// `qdelta/<log>/r<file id>.part`, read at send time from a hard link to the
/// queue-log file it slices (`qsrc/…`), so retention cannot take the file
/// away while the stream reads it.
fn materialize_runs(
    ctx: &SendCtx,
    dir: &Path,
    after: u64,
    upto: u64,
    files: &mut Vec<FileEntry>,
) -> io::Result<()> {
    for run in ctx.qlog.seq_runs(after, upto)? {
        let name = run
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| io::Error::other("a queue-log file without a name"))?
            .to_string();
        let link_rel = format!("qsrc/{}/{name}", run.log_dir);
        let link = dir.join(&link_rel);
        if !link.exists() {
            if let Some(parent) = link.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::hard_link(&run.path, &link)?;
        }
        files.push(FileEntry {
            path: format!("qdelta/{}/r{:08}.part", run.log_dir, run.file_id),
            len: run.end - run.start,
            have: None,
            source: Some((link_rel, run.start)),
        });
    }
    Ok(())
}

/// The request body: prefix, every file, the checksum. Read on a plain thread,
/// which holds `keep` (the staging directory the files are read from) until
/// it has read the last of them or the receiver went away, and calls
/// `reading` after every piece of a file the receiver made room for.
/// The stream of `files` under `dir` after `prefix`, at most `limit` bytes
/// a second (`0`: no limit, [`send_limit_from_env`]). `per_file`
/// ([`VERSION_RESUME`]): each file's bytes are followed by their own xxh3,
/// and a file the member has (`have`) is left out.
fn body_of(
    dir: PathBuf,
    prefix: Vec<u8>,
    files: Vec<FileEntry>,
    keep: Option<Arc<Staging>>,
    reading: Option<Box<dyn Fn() + Send>>,
    limit: u64,
    per_file: bool,
) -> Body {
    let (tx, rx) = tokio::sync::mpsc::channel::<io::Result<Bytes>>(8);
    std::thread::Builder::new()
        .name("queen-raft-snap-send".into())
        .spawn(move || {
            let _keep = keep;
            let run = || -> io::Result<()> {
                if tx.blocking_send(Ok(Bytes::from(prefix))).is_err() {
                    return Ok(());
                }
                let mut pace = Pace::new(limit);
                let mut h = xxhash_rust::xxh3::Xxh3::new();
                for f in &files {
                    if per_file && f.have.is_some() {
                        continue;
                    }
                    let mut one = xxhash_rust::xxh3::Xxh3::new();
                    let mut file = match &f.source {
                        Some((rel, at)) => {
                            let mut file = fs::File::open(dir.join(rel))?;
                            std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(*at))?;
                            file
                        }
                        None => fs::File::open(dir.join(&f.path))?,
                    };
                    let mut left = f.len;
                    while left > 0 {
                        let n = (left as usize).min(CHUNK);
                        let mut buf = vec![0u8; n];
                        file.read_exact(&mut buf)?;
                        h.update(&buf);
                        one.update(&buf);
                        left -= n as u64;
                        if tx.blocking_send(Ok(Bytes::from(buf))).is_err() {
                            return Ok(());
                        }
                        pace.sent(n);
                        if let Some(reading) = &reading {
                            reading();
                        }
                    }
                    if per_file {
                        let d = Bytes::copy_from_slice(&one.digest().to_le_bytes());
                        if tx.blocking_send(Ok(d)).is_err() {
                            return Ok(());
                        }
                    }
                }
                let _ = tx.blocking_send(Ok(Bytes::copy_from_slice(&h.digest().to_le_bytes())));
                Ok(())
            };
            if let Err(e) = run() {
                let _ = tx.blocking_send(Err(e));
            }
        })
        .expect("spawn the snapshot sender");
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Body::from_stream(stream)
}

/// What a member said when asked where its log stands ([`ask_member`]).
#[derive(Debug)]
enum Asked {
    /// It answered: its basis, or `None` from a node before 2.6 (404) or an
    /// answer that does not parse.
    Answered(Option<Basis>),
    /// No attempt was answered (refused at connect, no answer in time, a
    /// 5xx): the last reason.
    Silent(String),
}

/// Ask the member at `url` where its log stands: five times, 400 ms apart,
/// each with [`BASIS_TTL`] to answer. A member that is starting refuses
/// connections until it serves ([`super::network::bind`]).
async fn ask_member(client: &HttpClient, url: &str, token: Option<&str>) -> Asked {
    let mut last = String::new();
    for attempt in 0..5 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
        let basis = format!("{url}/basis");
        let asked = post_status(
            client,
            &basis,
            token,
            "application/json",
            Body::from("{}"),
            BASIS_TTL,
        )
        .await;
        // The status, never the failure's text: that names the URL, and a
        // port such as 40412 made a member that did not answer look like a
        // node before 2.6, which is sent the whole state.
        match asked {
            Ok((s, bytes)) if s.is_success() => {
                return Asked::Answered(serde_json::from_slice::<Basis>(&bytes).ok())
            }
            Ok((StatusCode::NOT_FOUND, _)) => return Asked::Answered(None),
            Ok((s, bytes)) => {
                let text = String::from_utf8_lossy(&bytes[..bytes.len().min(512)]).into_owned();
                last = format!("{basis}: {s}: {text}");
            }
            Err(Fail::Unreachable(why) | Fail::Network(why)) => last = why,
        }
    }
    Asked::Silent(last)
}

/// How long a member has to say where its log stands: it reads three numbers.
#[cfg(not(test))]
const BASIS_TTL: Duration = Duration::from_secs(5);
#[cfg(test)]
const BASIS_TTL: Duration = Duration::from_millis(300);

/// Where `target`'s log stands, when a delta can be built for it: its
/// applied index, if it answers (a node before 2.6 does not) with this node's
/// queue-log layout and some log. `Ok(None)`: the whole state is sent.
/// `Err`: the member did not answer, and nothing is built for it — the whole
/// state is sent only to a member that says it needs it (it answers with no
/// log, or a node before 2.6 answers 404), never for want of an answer.
/// What a member's answer lets the sender do ([`ask_basis`]).
struct Plan {
    /// Send a delta above this index ([`Header::basis`]).
    delta: Option<u64>,
    /// The member reads a [`VERSION_RESUME`] stream.
    resume: bool,
    /// What it kept from a whole-state stream that broke.
    kept: Vec<Kept>,
}

async fn ask_basis(
    ctx: &SendCtx,
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    target: NodeId,
) -> Result<Plan, String> {
    let answer = match ask_member(client, url, token).await {
        Asked::Silent(why) => {
            return Err(format!(
                "member {target} did not say where its log stands, so no snapshot is built \
                 for it yet: {why}"
            ))
        }
        Asked::Answered(answer) => answer,
    };
    let usable = answer
        .as_ref()
        .filter(|b| b.applied > 0 && b.lanes == ctx.qlog.lanes() && b.shards == ctx.qlog.shards());
    tracing::info!(
        target: "rsm",
        target_node = target,
        applied = answer.as_ref().map(|b| b.applied),
        kept = answer.as_ref().map_or(0, |b| b.kept.len()),
        delta = usable.is_some(),
        "raft: a member's log, before a snapshot is built for it",
    );
    Ok(Plan {
        delta: usable.map(|b| b.applied),
        resume: answer.as_ref().is_some_and(|b| b.resume),
        kept: answer.map(|b| b.kept).unwrap_or_default(),
    })
}

/// The xxh3 of `len` bytes of the file at `path`.
fn xxh3_of(path: &Path, len: u64) -> io::Result<u64> {
    let mut file = fs::File::open(path)?;
    let mut h = xxhash_rust::xxh3::Xxh3::new();
    let mut buf = vec![0u8; CHUNK];
    let mut left = len;
    while left > 0 {
        let n = (left as usize).min(CHUNK);
        file.read_exact(&mut buf[..n])?;
        h.update(&buf[..n]);
        left -= n as u64;
    }
    Ok(h.digest())
}

/// Mark the files of a whole-state snapshot staged under `dir` that the
/// member kept from a stream that broke: the same path and length, and the
/// same xxh3 read off this node's copy (the store is copied anew each time,
/// so only queue-log and segment files can match). Returns the bytes spared.
fn mark_kept(dir: &Path, files: &mut [FileEntry], kept: &[Kept]) -> io::Result<u64> {
    let mut spared = 0;
    for f in files.iter_mut() {
        if f.source.is_some() || !(f.path.starts_with("qlog/") || f.path.starts_with("seg/")) {
            continue;
        }
        let Some(k) = kept.iter().find(|k| k.path == f.path && k.len == f.len) else {
            continue;
        };
        if xxh3_of(&dir.join(&f.path), f.len)? == k.xxh3 {
            f.have = Some(k.xxh3);
            spared += f.len;
        }
    }
    Ok(spared)
}

/// Send `snapshot` to the node at `url`. `Ok(Err(..))` is the follower's
/// refusal; `Err` a transport failure.
pub(crate) async fn send(
    ctx: &Arc<SendCtx>,
    client: &HttpClient,
    url: &str,
    token: Option<&str>,
    target: NodeId,
    vote: Vote,
    snapshot: Snapshot,
) -> Result<Result<SnapshotResponse<TypeConfig>, RaftError<TypeConfig>>, Fail> {
    // A member that does not answer is built nothing: openraft tries again
    // after its backoff, and a member that is starting answers once it
    // serves. Before, a leader that had purged past a member that was down
    // built the whole state for it every ~3 s — 84 copies in 4.5 minutes, its
    // disk writes four times the load's — every copy refused at connect; and
    // a member that was starting, asked before it served, got the whole state
    // for want of an answer: 566 GB in 15 minutes where 1.3 GB would do
    // (three GCP nodes, 2026-10-20).
    let plan = ask_basis(ctx, client, url, token, target)
        .await
        .map_err(Fail::Unreachable)?;
    let asked = plan.delta;
    let dir = ctx
        .data_dir
        .join(SNAP_DIR)
        .join(format!("send-{target}-{}", stamp()));
    // Removed when the last of its owners lets go: this future, or the copy
    // below, which runs on after openraft cancels the send (a leader change).
    let staging = Arc::new(Staging(dir.clone()));
    let c = ctx.clone();
    let s = staging.clone();
    let made = tokio::task::spawn_blocking(move || materialize(&c, &s.0, asked))
        .await
        .map_err(|e| Fail::Network(format!("snapshot build: {e}")))?;
    let (applied, applied_term, mut files, basis) =
        made.map_err(|e| Fail::Network(format!("snapshot build: {e}")))?;
    // A member that kept files from a whole-state stream that broke is sent
    // the rest only.
    let version = if plan.resume { VERSION_RESUME } else { VERSION };
    let mut spared = 0;
    if plan.resume && basis.is_none() && !plan.kept.is_empty() {
        let d = dir.clone();
        let kept = plan.kept;
        let (marked, n) = tokio::task::spawn_blocking(move || {
            let n = mark_kept(&d, &mut files, &kept);
            (files, n)
        })
        .await
        .map_err(|e| Fail::Network(format!("snapshot build: {e}")))?;
        files = marked;
        spared = n.map_err(|e| Fail::Network(format!("snapshot build: {e}")))?;
    }
    if let Some(sending) = &ctx.sending {
        sending(target, applied);
    }
    // The copy is the store's checkpoint NOW, which can be past the one openraft
    // built this snapshot at: name the copy's own checkpoint and the membership
    // in force there, so the follower installs one checkpoint, not two (an older
    // membership beside a newer image is a node on a stale voter set).
    let last_log_id = applied_log_id(applied, applied_term);
    let Some(last_membership) = (ctx.membership_at)(&last_log_id) else {
        return Err(Fail::Network(format!(
            "snapshot at {last_log_id:?}: the membership in force there is no longer \
             known; the next attempt copies a later checkpoint"
        )));
    };
    let total: u64 = files
        .iter()
        .filter(|f| f.have.is_none())
        .map(|f| f.len)
        .sum();
    tracing::info!(
        target: "rsm",
        target_node = target,
        built = ?snapshot.meta.last_log_id,
        last_log_id = ?last_log_id,
        applied,
        delta_after = ?basis,
        files = files.len(),
        bytes = total,
        kept_by_member = spared,
        version,
        "raft: sending a snapshot",
    );
    let header = Header {
        vote,
        meta: SnapshotMeta {
            last_log_id,
            last_membership,
        },
        applied,
        applied_term,
        files: files.clone(),
        basis,
    };
    let header = serde_json::to_vec(&header).map_err(|e| Fail::Network(e.to_string()))?;
    let mut prefix = Vec::with_capacity(9 + header.len());
    prefix.extend_from_slice(MAGIC);
    prefix.push(version);
    prefix.extend_from_slice(&(header.len() as u32).to_le_bytes());
    prefix.extend_from_slice(&header);
    // A floor of 10 MB/s (or the speed limit, when lower), plus a minute for
    // the follower's fsyncs.
    let limit = send_limit_from_env();
    let floor = match limit {
        0 => 10 << 20,
        l => l.min(10 << 20),
    };
    let ttl = Duration::from_secs(60 + total / floor);
    let reading = ctx
        .sending
        .clone()
        .map(|sending| Box::new(move || sending(target, applied)) as Box<dyn Fn() + Send>);
    let res = post(
        client,
        url,
        token,
        "application/octet-stream",
        body_of(
            dir.clone(),
            prefix,
            files,
            None,
            reading,
            limit,
            version == VERSION_RESUME,
        ),
        ttl,
    )
    .await;
    drop(staging);
    let bytes = res?;
    serde_json::from_slice(&bytes).map_err(|e| Fail::Network(format!("snapshot answer: {e}")))
}

/// This node's snapshot as a stream, for a caller that is not a follower: a
/// standby cluster's seed ([`crate::rsm::link::seed`]). The same stream a
/// follower receives — the store's checkpoint as it is now, every queue-log
/// and segment file, the checksum — built the same way ([`materialize`]). The
/// header's vote says nothing (the receiver starts a cluster of its own) and
/// its membership is this cluster's, which the receiver replaces.
///
/// The staging directory lives as long as the stream is read.
///
/// `held` is told the RSM index of the checkpoint the snapshot holds: once the
/// copy is made, before a byte of it is sent, and again with every piece of a
/// file the receiver makes room for — as long as the stream is read, and no
/// longer. Whoever keeps this node's log for the receiver's first read
/// ([`super::link::LinkSource::seed`]) learns from it where to keep it from,
/// and that the receiver is still there. It is called off the runtime, and
/// may block.
pub(crate) async fn stream_checkpoint(ctx: &Arc<SendCtx>, held: Option<Held>) -> io::Result<Body> {
    let dir = ctx
        .data_dir
        .join(SNAP_DIR)
        .join(format!("seed-{}", stamp()));
    let staging = Arc::new(Staging(dir.clone()));
    let c = ctx.clone();
    let s = staging.clone();
    let first = held.clone();
    let (applied, applied_term, files, _) = tokio::task::spawn_blocking(move || {
        let made = materialize(&c, &s.0, None)?;
        if let Some(held) = &first {
            held(made.0);
        }
        Ok::<_, io::Error>(made)
    })
    .await
    .map_err(|e| io::Error::other(format!("snapshot build: {e}")))??;
    let last_log_id = applied_log_id(applied, applied_term);
    let Some(last_membership) = (ctx.membership_at)(&last_log_id) else {
        return Err(io::Error::other(format!(
            "snapshot at {last_log_id:?}: the membership in force there is no longer known; \
             ask again"
        )));
    };
    let total: u64 = files.iter().map(|f| f.len).sum();
    tracing::info!(
        target: "rsm",
        last_log_id = ?last_log_id,
        applied,
        files = files.len(),
        bytes = total,
        "raft: streaming a snapshot to a standby cluster's seed",
    );
    let header = Header {
        // No leader sends this: the receiver starts a cluster of its own.
        vote: Vote::new(applied_term, 0),
        meta: SnapshotMeta {
            last_log_id,
            last_membership,
        },
        applied,
        applied_term,
        files: files.clone(),
        basis: None,
    };
    let header = serde_json::to_vec(&header).map_err(io::Error::other)?;
    let mut prefix = Vec::with_capacity(9 + header.len());
    prefix.extend_from_slice(MAGIC);
    prefix.push(VERSION);
    prefix.extend_from_slice(&(header.len() as u32).to_le_bytes());
    prefix.extend_from_slice(&header);
    let reading = held.map(|held| Box::new(move || held(applied)) as Box<dyn Fn() + Send>);
    Ok(body_of(
        dir,
        prefix,
        files,
        Some(staging),
        reading,
        send_limit_from_env(),
        false,
    ))
}

/// A sender's staging directory (an LMDB copy, hard links to every queue-log
/// and segment file), removed when dropped: on success, on error, and when
/// openraft cancels the send, which drops the future wherever it stands. The
/// links pin the linked files' blocks after retention unlinks them, so a left
/// directory is disk that nothing frees until a restart.
struct Staging(PathBuf);

impl Drop for Staging {
    fn drop(&mut self) {
        let dir = std::mem::take(&mut self.0);
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => {
                rt.spawn_blocking(move || {
                    let _ = fs::remove_dir_all(dir);
                });
            }
            Err(_) => {
                let _ = fs::remove_dir_all(dir);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Receiving
// ---------------------------------------------------------------------------

/// What the receiving writer thread is told.
enum W {
    Open(PathBuf),
    Data(Bytes),
    Close,
    /// The file just closed matched its own checksum: keep it for a next
    /// stream, should this one break ([`PARTIAL`]).
    Keep(PathBuf, Kept),
}

/// Where a whole-state [`VERSION_RESUME`] stream keeps what it checked, and
/// the list so far.
struct Keeping {
    dir: PathBuf,
    list: Vec<Kept>,
}

impl Keeping {
    /// Link `root/rel` into the kept files and write the list.
    fn keep(&mut self, root: &Path, rel: &Path, k: Kept) -> io::Result<()> {
        let to = self.dir.join(rel);
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent)?;
        }
        let _ = fs::remove_file(&to);
        fs::hard_link(root.join(rel), &to)?;
        self.list.push(k);
        let tmp = self.dir.join(format!("{PARTIAL_LIST}.tmp"));
        fs::write(
            &tmp,
            serde_json::to_vec(&self.list).map_err(io::Error::other)?,
        )?;
        fs::File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, self.dir.join(PARTIAL_LIST))?;
        sync_dir(&self.dir)
    }
}

/// Write the files the stream carries; returns their xxh3.
fn writer(
    root: PathBuf,
    mut rx: tokio::sync::mpsc::Receiver<W>,
    mut keeping: Option<Keeping>,
) -> io::Result<u64> {
    let mut h = xxhash_rust::xxh3::Xxh3::new();
    let mut cur: Option<fs::File> = None;
    let mut dirs: Vec<PathBuf> = vec![root.clone()];
    while let Some(w) = rx.blocking_recv() {
        match w {
            W::Open(rel) => {
                let path = root.join(&rel);
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                    if !dirs.iter().any(|d| d == parent) {
                        dirs.push(parent.to_path_buf());
                    }
                }
                cur = Some(fs::File::create(&path)?);
            }
            W::Data(b) => {
                h.update(&b);
                cur.as_mut()
                    .ok_or_else(|| io::Error::other("snapshot data before a file"))?
                    .write_all(&b)?;
            }
            W::Close => {
                if let Some(f) = cur.take() {
                    f.sync_all()?;
                }
            }
            W::Keep(rel, k) => {
                if let Some(keeping) = keeping.as_mut() {
                    keeping.keep(&root, &rel, k)?;
                }
            }
        }
    }
    for d in dirs.iter().rev() {
        sync_dir(d)?;
    }
    Ok(h.digest())
}

/// The next 8 bytes of a stream, after what `pending` holds.
async fn eight<St, E>(pending: &mut Bytes, stream: &mut St, what: &str) -> io::Result<[u8; 8]>
where
    St: futures_util::Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    let mut out = Vec::with_capacity(8);
    while out.len() < 8 {
        if pending.is_empty() {
            *pending = match stream.next().await {
                Some(Ok(b)) => b,
                Some(Err(e)) => return Err(io::Error::other(format!("snapshot stream: {e}"))),
                None => return Err(bad(format!("snapshot stream ended before {what}"))),
            };
            continue;
        }
        let n = (8 - out.len()).min(pending.len());
        out.extend_from_slice(&pending.split_to(n));
    }
    Ok(out[..8].try_into().expect("8"))
}

/// Before a whole-state [`VERSION_RESUME`] stream: link the files the sender
/// left out (`have`) from the kept ones into `staged`, then keep only those,
/// for the stream to add to. A file the header says is kept that is not
/// (gone, or another checksum) fails the stream: the next one sends it.
fn take_kept(data_dir: &Path, staged: &Path, header: &Header) -> io::Result<Keeping> {
    let dir = data_dir.join(SNAP_DIR).join(PARTIAL);
    let had = kept(data_dir);
    let mut list = Vec::new();
    for f in header.files.iter().filter(|f| f.have.is_some()) {
        let rel = safe_rel(&f.path)?;
        let ok = had
            .iter()
            .any(|k| k.path == f.path && k.len == f.len && Some(k.xxh3) == f.have);
        if !ok {
            return Err(bad(format!(
                "snapshot: {} is said to be kept here, and is not",
                f.path
            )));
        }
        let to = staged.join(&rel);
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::hard_link(dir.join(&rel), &to)?;
        if let Some(parent) = to.parent() {
            sync_dir(parent)?;
        }
        list.push(Kept {
            path: f.path.clone(),
            len: f.len,
            xxh3: f.have.expect("filtered"),
        });
    }
    // Only what this stream uses stays kept.
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir)?;
    let mut keeping = Keeping {
        dir,
        list: Vec::new(),
    };
    for k in list {
        let rel = safe_rel(&k.path)?;
        keeping.keep(staged, &rel, k)?;
    }
    Ok(keeping)
}

fn bad(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// A relative path from the header, refused if it could leave the staging
/// directory.
fn safe_rel(p: &str) -> io::Result<PathBuf> {
    let path = PathBuf::from(p);
    let ok = !p.is_empty()
        && path
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
        && ["store/", "qlog/", "seg/", "traces/", "qdelta/"]
            .iter()
            .any(|pre| p.starts_with(pre));
    if ok {
        Ok(path)
    } else {
        Err(bad(format!("snapshot file path `{p}` is not allowed")))
    }
}

/// One checkpoint: the meta names the copied store's own, with the membership
/// in force there. A sender that named an older one would leave this node on
/// that older voter set, since openraft re-reads membership only from the log
/// above the store's checkpoint.
fn one_checkpoint(meta: &SnapshotMeta, applied: u64, applied_term: u64) -> io::Result<()> {
    if meta.last_log_id != applied_log_id(applied, applied_term)
        || meta.last_membership.log_id() > &meta.last_log_id
    {
        return Err(bad(format!(
            "snapshot header names {:?} (membership at {:?}) for a store copied at {applied}: \
             two checkpoints",
            meta.last_log_id,
            meta.last_membership.log_id(),
        )));
    }
    Ok(())
}

/// Receive a snapshot, stage it, write the marker, and hand it to openraft.
pub(crate) async fn receive<S: Store + 'static>(
    ctx: &RecvCtx,
    raft: &RaftHandle<S>,
    body: Body,
) -> io::Result<Result<SnapshotResponse<TypeConfig>, RaftError<TypeConfig>>> {
    if let Some(why) = ctx.restart.requested() {
        // Already stopped on a snapshot: it loads at the restart.
        return Err(io::Error::other(format!("this node is restarting: {why}")));
    }
    let Ok(_one) = ctx.receiving.try_lock() else {
        return Err(io::Error::other("another snapshot is being received here"));
    };
    let (header, rel_dir) = stage_stream(&ctx.data_dir, body.into_data_stream()).await?;
    let staged = ctx.data_dir.join(&rel_dir);

    // The marker goes down BEFORE openraft sees the snapshot: see the module
    // header, step 1.
    write_pending(
        &ctx.data_dir,
        &header,
        rel_dir,
        header.meta.last_membership.clone(),
    )?;
    tracing::info!(
        target: "rsm",
        last_log_id = ?header.meta.last_log_id,
        applied = header.applied,
        "raft: a snapshot is staged; handing it to openraft",
    );
    let snap = Snapshot {
        meta: header.meta.clone(),
        snapshot: Checkpoint {
            last_log_id: header.meta.last_log_id,
        },
    };
    match raft.install_full_snapshot(header.vote, snap).await {
        Ok(resp) => {
            if ctx.restart.requested().is_none() {
                // openraft did not install it: this node already has as much.
                let _ = fs::remove_file(ctx.data_dir.join(PENDING));
                let _ = fs::remove_dir_all(&staged);
            }
            Ok(Ok(resp))
        }
        // The state machine stopped openraft to load the snapshot at the
        // restart: it is durably staged, so tell the leader it is installed (it
        // then replicates from the snapshot on instead of sending it again).
        Err(_) if ctx.restart.requested().is_some() => Ok(Ok(SnapshotResponse::new(header.vote))),
        Err(fatal) => Ok(Err(RaftError::Fatal(fatal))),
    }
}

/// Write `snapshot.pending` for the snapshot staged at `rel_dir`: at the next
/// boot [`apply_pending`] swaps it in, with `membership` as the node's.
fn write_pending(
    data_dir: &Path,
    header: &Header,
    rel_dir: String,
    membership: StoredMembership,
) -> io::Result<()> {
    let traces_prefix = format!("{}/", crate::rsm::traces::DIR);
    let pending = Pending {
        staged: rel_dir,
        applied: header.applied,
        applied_term: header.applied_term,
        last_log_id: header.meta.last_log_id,
        membership,
        traces: header
            .files
            .iter()
            .any(|f| f.path.starts_with(&traces_prefix)),
        basis: header.basis,
    };
    write_atomic(
        data_dir,
        PENDING,
        &serde_json::to_vec(&pending).map_err(io::Error::other)?,
    )
}

/// What a standby's seed staged ([`stage_seed`]): where the source's log
/// stood in the snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seeded {
    /// The source's RSM index the snapshot's store had applied.
    pub applied: u64,
    pub applied_term: u64,
}

/// Stage a source cluster's snapshot stream ([`stream_checkpoint`]) under
/// `data_dir` as the first state of a NEW cluster whose only voter is this
/// node: at the next boot [`apply_pending`] swaps it in.
///
/// Two things make it a cluster of its own, not a member of the source's:
///
/// - the membership the node boots with names `node_id` alone, at `node`'s
///   addresses — the source's membership never reaches the disk;
/// - the node's vote is its own, in the term AFTER the snapshot's last entry,
///   so the first entry it writes as leader does not take the log's terms
///   backwards (what `QUEEN_RAFT_FORCE_RECOVER` does for a survivor).
///
/// `data_dir` must hold no data: the caller checked.
pub async fn stage_seed<St, E>(
    data_dir: &Path,
    stream: St,
    node_id: NodeId,
    node: super::types::QueenNode,
) -> io::Result<Seeded>
where
    St: futures_util::Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    let (header, rel_dir) = stage_stream(data_dir, stream).await?;
    let membership = super::types::Membership::new(
        vec![std::collections::BTreeSet::from([node_id])],
        std::collections::BTreeMap::from([(node_id, node)]),
    )
    .map_err(|e| io::Error::other(format!("the seeded membership: {e}")))?;
    let term = header.applied_term + 1;
    super::log_store::seed_vote(&data_dir.join("raft"), Vote::new(term, node_id))?;
    write_pending(
        data_dir,
        &header,
        rel_dir,
        StoredMembership::new(header.meta.last_log_id, membership),
    )?;
    sync_dir(data_dir)?;
    tracing::warn!(
        target: "rsm",
        node = node_id,
        applied = header.applied,
        applied_term = header.applied_term,
        files = header.files.len(),
        "raft: a source cluster's snapshot is staged as this node's first state",
    );
    Ok(Seeded {
        applied: header.applied,
        applied_term: header.applied_term,
    })
}

/// Read a snapshot stream into a fresh staging directory under `data_dir`
/// and check it: the header, every file, the checksum. Returns the header and
/// the staging directory, relative to `data_dir`. Nothing is left behind on
/// an error.
async fn stage_stream<St, E>(data_dir: &Path, mut stream: St) -> io::Result<(Header, String)>
where
    St: futures_util::Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    let mut buf: Vec<u8> = Vec::new();
    // The prefix and header.
    let (version, header): (u8, Header) = loop {
        if buf.len() >= 9 {
            if &buf[..4] != MAGIC || !(buf[4] == VERSION || buf[4] == VERSION_RESUME) {
                return Err(bad("not a Queen snapshot stream"));
            }
            let version = buf[4];
            let hlen = u32::from_le_bytes(buf[5..9].try_into().expect("4")) as usize;
            if buf.len() >= 9 + hlen {
                let h: Header = serde_json::from_slice(&buf[9..9 + hlen])
                    .map_err(|e| bad(format!("snapshot header: {e}")))?;
                buf.drain(..9 + hlen);
                break (version, h);
            }
        }
        match stream.next().await {
            Some(Ok(b)) => buf.extend_from_slice(&b),
            Some(Err(e)) => return Err(io::Error::other(format!("snapshot stream: {e}"))),
            None => return Err(bad("snapshot stream ended in its header")),
        }
    };
    one_checkpoint(&header.meta, header.applied, header.applied_term)?;
    let rels: Vec<PathBuf> = header
        .files
        .iter()
        .map(|f| safe_rel(&f.path))
        .collect::<io::Result<_>>()?;
    let rel_dir = format!("{SNAP_DIR}/recv-{}", stamp());
    let staged = data_dir.join(&rel_dir);
    let _ = fs::remove_dir_all(&staged);
    fs::create_dir_all(&staged)?;
    // Version 2 of the whole state: what this node kept of a stream that
    // broke is linked in, and each file checked here is kept in turn.
    let per_file = version == VERSION_RESUME;
    let keeping = if per_file && header.basis.is_none() {
        match take_kept(data_dir, &staged, &header) {
            Ok(k) => Some(k),
            Err(e) => {
                let _ = fs::remove_dir_all(&staged);
                return Err(e);
            }
        }
    } else {
        None
    };
    let keeps = keeping.is_some();

    let (tx, rx) = tokio::sync::mpsc::channel::<W>(16);
    let root = staged.clone();
    let join = std::thread::Builder::new()
        .name("queen-raft-snap-recv".into())
        .spawn(move || writer(root, rx, keeping))
        .map_err(|e| io::Error::other(format!("spawn the snapshot writer: {e}")))?;
    let stream_result: io::Result<[u8; 8]> = async {
        let closed = || io::Error::other("the snapshot writer stopped");
        let mut pending: Bytes = Bytes::from(std::mem::take(&mut buf));
        for (f, rel) in header.files.iter().zip(&rels) {
            if per_file && f.have.is_some() {
                continue;
            }
            tx.send(W::Open(rel.clone())).await.map_err(|_| closed())?;
            let mut one = xxhash_rust::xxh3::Xxh3::new();
            let mut left = f.len;
            while left > 0 {
                if pending.is_empty() {
                    pending = match stream.next().await {
                        Some(Ok(b)) => b,
                        Some(Err(e)) => {
                            return Err(io::Error::other(format!("snapshot stream: {e}")))
                        }
                        None => return Err(bad(format!("snapshot stream ended in {}", f.path))),
                    };
                    continue;
                }
                let n = (left as usize).min(pending.len());
                let part = pending.split_to(n);
                left -= n as u64;
                if per_file {
                    one.update(&part);
                }
                tx.send(W::Data(part)).await.map_err(|_| closed())?;
            }
            tx.send(W::Close).await.map_err(|_| closed())?;
            if per_file {
                let said = u64::from_le_bytes(eight(&mut pending, &mut stream, &f.path).await?);
                if said != one.digest() {
                    return Err(bad(format!("snapshot checksum mismatch in {}", f.path)));
                }
                if keeps {
                    let k = Kept {
                        path: f.path.clone(),
                        len: f.len,
                        xxh3: said,
                    };
                    tx.send(W::Keep(rel.clone(), k))
                        .await
                        .map_err(|_| closed())?;
                }
            }
        }
        let mut trailer: Vec<u8> = pending.to_vec();
        while trailer.len() < 8 {
            match stream.next().await {
                Some(Ok(b)) => trailer.extend_from_slice(&b),
                Some(Err(e)) => return Err(io::Error::other(format!("snapshot stream: {e}"))),
                None => return Err(bad("snapshot stream ended before its checksum")),
            }
        }
        if trailer.len() != 8 {
            return Err(bad("snapshot stream has trailing bytes"));
        }
        Ok(trailer[..8].try_into().expect("8"))
    }
    .await;
    drop(tx);
    let digest = tokio::task::spawn_blocking(move || join.join())
        .await
        .map_err(|e| io::Error::other(format!("snapshot writer: {e}")))?
        .map_err(|_| io::Error::other("the snapshot writer panicked"))?;
    let trailer = match (stream_result, digest) {
        (Ok(t), Ok(d)) if u64::from_le_bytes(t) == d => t,
        (Ok(_), Ok(_)) => Err(bad("snapshot checksum mismatch")).inspect_err(|_e| {
            let _ = fs::remove_dir_all(&staged);
        })?,
        (Err(e), _) | (_, Err(e)) => {
            let _ = fs::remove_dir_all(&staged);
            return Err(e);
        }
    };
    let _ = trailer;
    // Whole: nothing more to keep for a next stream.
    if keeps {
        let _ = fs::remove_dir_all(data_dir.join(SNAP_DIR).join(PARTIAL));
    }
    Ok((header, rel_dir))
}

// ---------------------------------------------------------------------------
// Boot: swap a received snapshot in
// ---------------------------------------------------------------------------

/// The highest complete entry the queue logs under `data_dir` hold.
fn qlog_tail(data_dir: &Path, qopts: QLogOptions) -> io::Result<u64> {
    let mut set = QLogSet::new(data_dir.join("qlog"), qopts);
    set.reopen_all()
}

/// A delta's queue-log half: cut every log above `after`, then append the
/// staged runs (`qdelta/<log>/r<file id>.part`, in log and file order) to the
/// logs of the same names ([`QLogSet::append_raw_into`]).
fn apply_runs(data_dir: &Path, staged: &Path, after: u64, qopts: QLogOptions) -> io::Result<()> {
    let t0 = std::time::Instant::now();
    let sorted = |dir: &Path| -> io::Result<Vec<PathBuf>> {
        let mut out: Vec<PathBuf> = match fs::read_dir(dir) {
            Ok(rd) => rd.map(|e| e.map(|e| e.path())).collect::<Result<_, _>>()?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };
        out.sort();
        Ok(out)
    };
    // Every log, cut above the basis on its files before it opens: what this
    // node applied after the basis may be sealed already, and the runs carry it
    // again ([`crate::rsm::qlog::cut_log_above`]).
    let root = data_dir.join("qlog");
    let mut cut = 0u64;
    for dir in sorted(&root)? {
        let is_log = dir.is_dir()
            && dir
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix('q'))
                .is_some_and(|n| n.parse::<u64>().is_ok());
        if is_log {
            cut += crate::rsm::qlog::cut_log_above(&dir, after)?;
        }
    }
    let mut set = QLogSet::new(root, qopts);
    set.reopen_all()?;
    let (mut records, mut bytes, mut runs) = (0u64, 0u64, 0usize);
    for log_dir in sorted(&staged.join("qdelta"))? {
        let log_id = log_dir
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix('q'))
            .and_then(|n| n.parse::<u64>().ok())
            .ok_or_else(|| bad(format!("{}: not a queue log's name", log_dir.display())))?;
        for part in sorted(&log_dir)? {
            let run = fs::read(&part)?;
            bytes += run.len() as u64;
            records += set.append_raw_into(log_id, &run)?;
            runs += 1;
        }
    }
    tracing::warn!(
        target: "rsm",
        after,
        cut_bytes = cut,
        runs,
        records,
        bytes,
        ms = t0.elapsed().as_millis() as u64,
        "raft: a delta snapshot's runs are appended to this node's queue logs",
    );
    Ok(())
}

/// At boot, before the store opens: swap a received snapshot in, if one is
/// pending. Returns whether it did.
pub fn apply_pending(data_dir: &Path, qopts: QLogOptions) -> io::Result<bool> {
    prune_partial(data_dir);
    let pending_path = data_dir.join(PENDING);
    let swapping_path = data_dir.join(SWAPPING);
    let resuming = swapping_path.exists();
    let marker = if resuming {
        Some(&swapping_path)
    } else if pending_path.exists() {
        Some(&pending_path)
    } else {
        None
    };
    let p: Option<Pending> = match marker {
        Some(m) => Some(
            serde_json::from_slice(&fs::read(m)?)
                .map_err(|e| bad(format!("{}: {e}", m.display())))?,
        ),
        None => None,
    };
    // Whatever else is in the snapshot area is left over from a transfer that
    // never finished (either side): gone.
    if let Ok(rd) = fs::read_dir(data_dir.join(SNAP_DIR)) {
        let keep = p.as_ref().map(|p| data_dir.join(&p.staged));
        for e in rd.flatten() {
            let path = e.path();
            if Some(&path) != keep.as_ref() && !path.ends_with("replaced") {
                let _ = fs::remove_dir_all(&path);
            }
        }
    }
    let Some(p) = p else {
        return Ok(false);
    };
    let staged = data_dir.join(&p.staged);
    if !resuming {
        let (local, _) =
            crate::rsm::store::heed_store::read_checkpoint_meta(&data_dir.join("store"))
                .map_err(|e| io::Error::other(format!("read the local store: {e}")))?;
        let tail = qlog_tail(data_dir, qopts)?;
        // A delta needs this node's log up to its basis: cut short (a disk
        // that lost its tail), it cannot be used, and the leader sends again.
        let short_of_basis = p.basis.is_some_and(|b| tail < b);
        if !staged.exists() || local >= p.applied || tail >= p.applied || short_of_basis {
            tracing::warn!(
                target: "rsm",
                snapshot_applied = p.applied,
                local_store = local,
                local_log = tail,
                basis = ?p.basis,
                "raft: discarding a received snapshot this node does not need or cannot use",
            );
            let _ = fs::remove_dir_all(&staged);
            fs::remove_file(&pending_path)?;
            sync_dir(data_dir)?;
            return Ok(false);
        }
        write_atomic(data_dir, SWAPPING, &fs::read(&pending_path)?)?;
    }
    tracing::warn!(
        target: "rsm",
        snapshot = ?p.last_log_id,
        applied = p.applied,
        basis = ?p.basis,
        resuming,
        "raft: swapping a received snapshot in",
    );
    if let Some(after) = p.basis {
        // A delta: this node's queue logs stay, cut above the basis, and take
        // the runs. Repeatable as a whole — a resumed swap cuts what a crash
        // left half-appended and appends again.
        apply_runs(data_dir, &staged, after, qopts)?;
    }
    let replaced = data_dir.join(SNAP_DIR).join("replaced");
    fs::create_dir_all(&replaced)?;
    // The trace environment is swapped with the rest, so it must not be open:
    // an instance still open in this process would go on serving the files
    // moved out from under it.
    let traces_dir = data_dir.join(crate::rsm::traces::DIR);
    let until = std::time::Instant::now() + Duration::from_secs(10);
    while crate::rsm::traces::lookup(&traces_dir).is_some() {
        // In-process reopens (tests): the last owner may be finishing a read.
        if std::time::Instant::now() >= until {
            return Err(io::Error::other(format!(
                "{} is open in this process: a snapshot is swapped in before it opens",
                traces_dir.display()
            )));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if !p.traces && traces_dir.exists() {
        // A snapshot without the trace environment comes from a cluster below
        // catalogue version 4, where no trace was ever written to it: this
        // node's goes too, and it reopens empty, which is that state.
        let old = replaced.join(crate::rsm::traces::DIR);
        if old.exists() {
            fs::remove_dir_all(&old)?;
        }
        fs::rename(&traces_dir, &old)?;
    }
    for comp in ["store", "qlog", "seg", crate::rsm::traces::DIR] {
        let src = staged.join(comp);
        if !src.exists() {
            continue;
        }
        let dst = data_dir.join(comp);
        if dst.exists() {
            let old = replaced.join(comp);
            if old.exists() {
                fs::remove_dir_all(&old)?;
            }
            fs::rename(&dst, &old)?;
        }
        fs::rename(&src, &dst)?;
    }
    sync_dir(data_dir)?;
    // Nothing above the store's checkpoint: the leader sends the rest.
    {
        let mut set = QLogSet::new(data_dir.join("qlog"), qopts);
        set.reopen_all()?;
        set.truncate_from_across(p.applied + 1)?;
    }
    let raft_dir = data_dir.join("raft");
    state_after_snapshot(&raft_dir, p.last_log_id)?;
    write_atomic(
        &raft_dir,
        "membership.json",
        &serde_json::to_vec(&p.membership).map_err(io::Error::other)?,
    )?;
    match fs::remove_file(&pending_path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    fs::remove_file(&swapping_path)?;
    sync_dir(data_dir)?;
    let _ = fs::remove_dir_all(&replaced);
    let _ = fs::remove_dir_all(&staged);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::{applied_log_id, body_of, one_checkpoint, FileEntry, Staging, CHUNK};
    use crate::rsm::replicator::raft::types::{SnapshotMeta, StoredMembership};

    fn meta_at(index: u64, term: u64) -> SnapshotMeta {
        SnapshotMeta {
            last_log_id: applied_log_id(index, term),
            last_membership: StoredMembership::default(),
        }
    }

    #[test]
    fn a_snapshot_names_the_checkpoint_of_the_store_it_carries() {
        assert!(one_checkpoint(&meta_at(200, 3), 200, 3).is_ok());
        // Built at 100, the store copied at send time at 200: two checkpoints.
        let e = one_checkpoint(&meta_at(100, 3), 200, 3).unwrap_err();
        assert!(e.to_string().contains("two checkpoints"), "{e}");
    }

    /// Before a snapshot is built for a member, it is asked where its log
    /// stands. The whole state is built only for a member that says it needs
    /// it (a node before 2.6 answers 404); one that does not answer — nothing
    /// listens, it is starting and its port is reserved but not listening yet,
    /// or it takes the connection and never answers — is built nothing.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn a_member_is_built_a_snapshot_only_once_it_answers() {
        use super::super::network::bind;
        use super::{ask_member, Asked, Basis};
        let client = crate::rsm::replicator::raft::network::http_client();
        let basis_route = || {
            axum::Router::new().route(
                "/raft/v1/snapshot/basis",
                axum::routing::post(|| async {
                    serde_json::to_string(&Basis {
                        applied: 42,
                        lanes: 1,
                        shards: 0,
                        ..Default::default()
                    })
                    .unwrap()
                }),
            )
        };

        // Nothing listens: asked five times, 400 ms apart.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        drop(l);
        let url = format!("http://{addr}/raft/v1/snapshot");
        let t0 = Instant::now();
        let asked = ask_member(&client, &url, None).await;
        assert!(matches!(asked, Asked::Silent(_)), "{asked:?}");
        assert!(
            t0.elapsed() >= Duration::from_millis(1600),
            "{:?}",
            t0.elapsed()
        );

        // Starting: the port is reserved, not listening (Linux refuses the
        // connection at once; macOS lets it time out); once it listens, the
        // member answers.
        let socket = bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/raft/v1/snapshot", socket.local_addr().unwrap());
        let asked = ask_member(&client, &url, None).await;
        assert!(matches!(asked, Asked::Silent(_)), "{asked:?}");
        let l = socket.listen(64).unwrap();
        tokio::spawn(async move { axum::serve(l, basis_route()).await.unwrap() });
        let asked = ask_member(&client, &url, None).await;
        assert!(
            matches!(&asked, Asked::Answered(Some(b)) if b.applied == 42 && b.lanes == 1),
            "{asked:?}"
        );

        // Takes the connection and never answers: silent, not "send it all".
        let hung = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/raft/v1/snapshot", hung.local_addr().unwrap());
        let asked = ask_member(&client, &url, None).await;
        assert!(matches!(asked, Asked::Silent(_)), "{asked:?}");
        drop(hung);

        // The same on a port whose number holds "404": a failure's text names
        // the URL, and it once read as a node before 2.6 answering 404.
        let hung = (40400..40500)
            .find_map(|p| std::net::TcpListener::bind(("127.0.0.1", p)).ok())
            .expect("a free port in 40400..40500");
        let url = format!("http://{}/raft/v1/snapshot", hung.local_addr().unwrap());
        let asked = ask_member(&client, &url, None).await;
        assert!(matches!(asked, Asked::Silent(_)), "{asked:?}");
        drop(hung);

        // A node before 2.6 does not serve the route: the whole state.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/raft/v1/snapshot", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, axum::Router::new()).await.unwrap() });
        let asked = ask_member(&client, &url, None).await;
        assert!(matches!(asked, Asked::Answered(None)), "{asked:?}");
    }

    #[tokio::test]
    async fn a_cancelled_send_leaves_no_staging_behind() {
        let dir = std::env::temp_dir().join(format!(
            "queen-snap-staging-{}-{}",
            std::process::id(),
            super::stamp()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("data.mdb"), b"copy").unwrap();
        let staging = Arc::new(Staging(dir.clone()));
        // The copy, still running when openraft drops the send.
        let held = staging.clone();
        let copy = tokio::task::spawn_blocking(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(held);
        });
        drop(staging);
        assert!(dir.exists(), "the copy still uses it");
        copy.await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while dir.exists() {
            assert!(Instant::now() < deadline, "the staging directory was left");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// What keeps a seed's hold alive ([`super::stream_checkpoint`]): the
    /// sender says the stream is being read once for every piece of a file
    /// the receiver made room for, and stops with the receiver.
    #[tokio::test]
    async fn a_stream_says_it_is_read_for_as_long_as_it_is() {
        use futures_util::StreamExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = std::env::temp_dir().join(format!(
            "queen-snap-reading-{}-{}",
            std::process::id(),
            super::stamp()
        ));
        std::fs::create_dir_all(dir.join("store")).unwrap();
        // More pieces than the sender may run ahead of its receiver by.
        const PIECES: usize = 20;
        std::fs::write(
            dir.join("store").join("data.mdb"),
            vec![7u8; PIECES * CHUNK],
        )
        .unwrap();
        let files = || {
            vec![FileEntry {
                path: "store/data.mdb".into(),
                len: (PIECES * CHUNK) as u64,
                have: None,
                source: None,
            }]
        };
        let stream_of = |said: &Arc<AtomicUsize>| {
            let said = said.clone();
            let reading: Box<dyn Fn() + Send> = Box::new(move || {
                said.fetch_add(1, Ordering::SeqCst);
            });
            body_of(
                dir.clone(),
                b"head".to_vec(),
                files(),
                None,
                Some(reading),
                0,
                false,
            )
            .into_data_stream()
        };
        // The sender is gone once it let go of what it was given.
        async fn sender_gone(said: &Arc<AtomicUsize>) {
            let deadline = Instant::now() + Duration::from_secs(10);
            while Arc::strong_count(said) > 1 {
                assert!(Instant::now() < deadline, "the sender is still there");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        // A receiver that reads to the end: every piece was said.
        let said = Arc::new(AtomicUsize::new(0));
        let mut stream = stream_of(&said);
        let mut bytes = 0usize;
        while let Some(piece) = stream.next().await {
            bytes += piece.expect("a piece").len();
        }
        assert_eq!(bytes, 4 + PIECES * CHUNK + 8, "head, file, checksum");
        sender_gone(&said).await;
        assert_eq!(said.load(Ordering::SeqCst), PIECES);

        // A receiver that leaves after the head: the sender stops where its
        // buffer let it get to, far from the end.
        let said = Arc::new(AtomicUsize::new(0));
        let mut stream = stream_of(&said);
        stream.next().await.expect("the head").expect("a piece");
        drop(stream);
        sender_gone(&said).await;
        let n = said.load(Ordering::SeqCst);
        assert!(n < PIECES, "{n} pieces said to a receiver that took one");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A whole-state stream that breaks keeps the files it brought, each
    /// checked against its own checksum; the next stream leaves those out
    /// (once the sender found the same bytes in its own copy) and the member
    /// ends up with every file, byte for byte. A file said to be kept that
    /// is not fails the stream instead of staging a hole.
    #[tokio::test]
    async fn a_broken_whole_state_stream_is_resumed_from_the_files_it_brought() {
        use super::{
            kept, mark_kept, stage_stream, Header, MAGIC, PARTIAL, SNAP_DIR, VERSION_RESUME,
        };
        use crate::rsm::replicator::raft::types::Vote;
        use bytes::Bytes;
        use futures_util::StreamExt;

        let root = std::env::temp_dir().join(format!(
            "queen-snap-resume-{}-{}",
            std::process::id(),
            super::stamp()
        ));
        let (src, member) = (root.join("src"), root.join("member"));
        let parts: [(&str, usize, u8); 4] = [
            ("store/data.mdb", CHUNK, 1),
            ("qlog/l0/f1", 2 * CHUNK + 7, 2),
            ("qlog/l0/f2", 2 * CHUNK, 3),
            ("seg/s1", CHUNK / 2, 4),
        ];
        for (path, len, b) in parts {
            let at = src.join(path);
            std::fs::create_dir_all(at.parent().unwrap()).unwrap();
            std::fs::write(&at, vec![b; len]).unwrap();
        }
        std::fs::create_dir_all(&member).unwrap();
        let files = || -> Vec<FileEntry> {
            parts
                .iter()
                .map(|(path, len, _)| FileEntry {
                    path: (*path).into(),
                    len: *len as u64,
                    have: None,
                    source: None,
                })
                .collect()
        };
        let prefix = |files: &[FileEntry]| {
            let h = serde_json::to_vec(&Header {
                vote: Vote::new(3, 1),
                meta: meta_at(200, 3),
                applied: 200,
                applied_term: 3,
                files: files.to_vec(),
                basis: None,
            })
            .unwrap();
            let mut p = MAGIC.to_vec();
            p.push(VERSION_RESUME);
            p.extend_from_slice(&(h.len() as u32).to_le_bytes());
            p.extend_from_slice(&h);
            p
        };
        let all = |files: Vec<FileEntry>| {
            let src = src.clone();
            async move {
                let p = prefix(&files);
                let mut out: Vec<Bytes> = Vec::new();
                let mut s = body_of(src, p, files, None, None, 0, true).into_data_stream();
                while let Some(b) = s.next().await {
                    out.push(b.expect("a piece"));
                }
                out
            }
        };
        // The first stream breaks in the middle of f2.
        let pieces = all(files()).await;
        let full: usize = pieces.iter().map(|b| b.len()).sum();
        let cut_at = full - (CHUNK / 2 + 8) - (2 * CHUNK) / 2 - 8 - 8;
        let mut cut: Vec<Result<Bytes, String>> = Vec::new();
        let mut n = 0;
        for b in pieces {
            if n + b.len() > cut_at {
                cut.push(Ok(b.slice(..cut_at - n)));
                break;
            }
            n += b.len();
            cut.push(Ok(b));
        }
        cut.push(Err("the leader went away".into()));
        let e = match stage_stream(&member, futures_util::stream::iter(cut)).await {
            Err(e) => e,
            Ok(_) => panic!("a broken stream staged"),
        };
        assert!(e.to_string().contains("went away"), "{e}");
        let have = kept(&member);
        let names: Vec<&str> = have.iter().map(|k| k.path.as_str()).collect();
        assert_eq!(
            names,
            ["store/data.mdb", "qlog/l0/f1"],
            "what came whole is kept"
        );

        // Same path and length, other bytes on the sender: sent again.
        let f1 = src.join("qlog/l0/f1");
        std::fs::write(&f1, vec![9u8; 2 * CHUNK + 7]).unwrap();
        let mut other = files();
        assert_eq!(
            mark_kept(&src, &mut other, &have).unwrap(),
            0,
            "other bytes"
        );
        assert!(other.iter().all(|f| f.have.is_none()));
        std::fs::write(&f1, vec![2u8; 2 * CHUNK + 7]).unwrap();

        // The next stream: the sender leaves out what the member kept and it
        // holds the same bytes of (the store is copied anew: always sent).
        let mut again = files();
        let spared = mark_kept(&src, &mut again, &have).unwrap();
        assert_eq!(spared, (2 * CHUNK + 7) as u64, "only f1 is spared");
        let pieces = all(again.clone()).await;
        let sent: usize = pieces.iter().map(|b| b.len()).sum();
        // f1's bytes and checksum are left out; the header grew by its marks.
        assert!(
            full - sent >= (2 * CHUNK + 7 + 8) - 256,
            "f1 is not sent again: {sent} of {full}"
        );
        let s = futures_util::stream::iter(pieces.into_iter().map(Ok::<_, String>));
        let rel = match stage_stream(&member, s).await {
            Ok((_, rel)) => rel,
            Err(e) => panic!("the rest: {e}"),
        };
        for (path, len, b) in parts {
            let got = std::fs::read(member.join(&rel).join(path)).unwrap();
            assert_eq!(got, vec![b; len], "{path} whole");
        }
        assert!(
            !member.join(SNAP_DIR).join(PARTIAL).exists(),
            "nothing kept once whole"
        );

        // A byte changed on the way: that file fails its own checksum, and
        // what came before it is kept.
        let mut pieces = all(files()).await;
        let at = pieces.iter().take(1).map(|b| b.len()).sum::<usize>() + CHUNK + 8 + CHUNK;
        let mut flat: Vec<u8> = pieces.drain(..).flat_map(|b| b.to_vec()).collect();
        flat[at] ^= 0xff;
        let s = futures_util::stream::iter([Ok::<_, String>(Bytes::from(flat))]);
        let e = match stage_stream(&member, s).await {
            Err(e) => e,
            Ok(_) => panic!("a changed byte staged"),
        };
        assert!(e.to_string().contains("mismatch in qlog/l0/f1"), "{e}");
        let names: Vec<String> = kept(&member).into_iter().map(|k| k.path).collect();
        assert_eq!(names, ["store/data.mdb"], "only what came whole");
        let _ = std::fs::remove_dir_all(member.join(SNAP_DIR));

        // A file said to be kept that is not: the stream fails, no hole.
        let mut lie = files();
        lie[1].have = Some(42);
        let pieces = all(lie).await;
        let s = futures_util::stream::iter(pieces.into_iter().map(Ok::<_, String>));
        let e = match stage_stream(&member, s).await {
            Err(e) => e,
            Ok(_) => panic!("a stream with a hole staged"),
        };
        assert!(e.to_string().contains("said to be kept"), "{e}");
        let _ = std::fs::remove_dir_all(root);
    }

    /// `QUEEN_RAFT_SNAPSHOT_BYTES_PER_S`: a sender with a limit takes as long
    /// as its bytes at that speed; without one, as long as the disk does.
    #[tokio::test]
    async fn a_paced_snapshot_keeps_to_its_speed_limit() {
        use futures_util::StreamExt;

        let dir = std::env::temp_dir().join(format!(
            "queen-snap-paced-{}-{}",
            std::process::id(),
            super::stamp()
        ));
        std::fs::create_dir_all(dir.join("store")).unwrap();
        const PIECES: usize = 6;
        std::fs::write(
            dir.join("store").join("data.mdb"),
            vec![3u8; PIECES * CHUNK],
        )
        .unwrap();
        let read_all = |limit: u64| {
            let dir = dir.clone();
            async move {
                let files = vec![FileEntry {
                    path: "store/data.mdb".into(),
                    len: (PIECES * CHUNK) as u64,
                    have: None,
                    source: None,
                }];
                let t = Instant::now();
                let mut stream = body_of(dir, b"head".to_vec(), files, None, None, limit, false)
                    .into_data_stream();
                let mut bytes = 0usize;
                while let Some(piece) = stream.next().await {
                    bytes += piece.expect("a piece").len();
                }
                assert_eq!(bytes, 4 + PIECES * CHUNK + 8);
                t.elapsed()
            }
        };
        // 6 MiB at 4 MiB/s: 1.5 s.
        let paced = read_all(4 << 20).await;
        assert!(
            paced >= Duration::from_millis(1400) && paced < Duration::from_secs(5),
            "6 MiB at 4 MiB/s took {paced:?}"
        );
        let free = read_all(0).await;
        assert!(free < Duration::from_millis(1000), "no limit took {free:?}");
        let _ = std::fs::remove_dir_all(dir);
    }
}
