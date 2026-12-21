//! The driver of a namespace move (`PLAN_GROUPS_AND_MOVES.md`, part 4): it
//! runs beside the target's leader and talks to the three groups a move
//! touches through their [`Rsm`] handles, local or remote alike.
//!
//! 1. Survey the source; refuse what cannot move (a route or a stream query
//!    that would be parted, partitions being deleted).
//! 2. The target marks the namespace arriving.
//! 3. Messages: each partition's rows first, then its records, page by page,
//!    while clients keep working. Records never change once written, so the
//!    copy can go on while the source takes more.
//! 4. Freeze the source. From here the move must end one way or the other
//!    before the freeze's deadline, which the source keeps by its own clock.
//! 5. The last records, then every row of the namespace, after the target
//!    cleared what the records left behind.
//! 6. Compare both sides. A difference calls the move off.
//! 7. The source gives the namespace away: the decision. Then the target
//!    takes it, raising its KV counter above the source's, and the tenant's
//!    default group records where it lives.
//!
//! Before the give-away any failure calls the move off: the source thaws and
//! the target drops what it copied; nothing changed for clients. After it,
//! the driver only goes forward: it retries the take until it lands.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::rsm::facade::{Deadline, ReqCtx, Rsm, RsmError};
use crate::rsm::moving::{
    self as mv, MoveOp, MoveOut, MoveReq, MoveSpec, OwnerRow, OwnerState, RowCursor, Survey,
    WireRow,
};
use crate::rsm::store::{keys, rows, Keyspace};

/// The groups of a move.
pub struct MoveGroups {
    pub source: Arc<dyn Rsm>,
    pub target: Arc<dyn Rsm>,
    /// The tenant's default group: its catalog row names the owner.
    pub home: Arc<dyn Rsm>,
}

/// Where a move stands, for the overview (contract's `step`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Progress {
    pub step: &'static str,
    pub bytes_copied: u64,
    pub bytes_total: u64,
    pub rows_copied: u64,
    pub rows_total: u64,
    pub passes: u64,
    pub estimated_pause_ms: Option<u64>,
    pub paused_ms: Option<u64>,
}

/// How a move ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Moved {
    /// How long the namespace was frozen.
    pub paused: Duration,
    pub rows: u64,
    pub bytes: u64,
    /// Passes over the rows: the whole copy, then each pass of changes.
    pub passes: u64,
    /// Whole copies started again because the source lost its changes.
    pub restarts: u32,
}

/// Why a move did not happen; the move was called off unless `given_away`.
#[derive(Clone, Debug)]
pub struct MoveFailed {
    pub code: String,
    pub message: String,
    pub given_away: bool,
}

impl MoveFailed {
    fn of(code: &str, message: impl Into<String>) -> MoveFailed {
        MoveFailed {
            code: code.to_string(),
            message: message.into(),
            given_away: false,
        }
    }
}

impl From<RsmError> for MoveFailed {
    fn from(e: RsmError) -> MoveFailed {
        match e {
            RsmError::Rejected { code, message } => MoveFailed {
                code,
                message,
                given_away: false,
            },
            other => MoveFailed::of(other.code(), other.to_string()),
        }
    }
}

/// An answer worth sending again: nothing ran, or it may run later.
fn retryable(e: &RsmError) -> bool {
    matches!(
        e,
        RsmError::Retry { .. }
            | RsmError::NoLeader
            | RsmError::Timeout
            | RsmError::Overloaded { .. }
    )
}

/// A drop or a cleanup that waits: the delete in chunks of its partitions is
/// not done yet, or the group was busy.
fn waits(e: &MoveFailed) -> bool {
    e.code == crate::rsm::planner::moving::CLEANUP_WAITS
        || e.code == "retry"
        || e.code == "no_leader"
        || e.code == "timeout"
}

/// The knobs of one move.
#[derive(Clone)]
pub struct MoveOptions {
    pub page_bytes: usize,
    pub freeze_max_ms: u64,
    /// How long the freeze waits for the steps across namespaces open on the
    /// namespace (`mv::steps_wait_ms`).
    pub steps_wait_ms: u64,
    /// Rows a drop deletes in one command.
    pub drop_limit: u32,
    /// The most two leaders' clocks may differ by
    /// (`QUEEN_RAFT_MAX_CLOCK_SKEW_MS`, default 500): times stamped by the
    /// target after the move follow the source's.
    pub max_skew_ms: u64,
    /// Tests: the driver stops dead right after this step, as if its node
    /// died, calling nothing off (`"frozen"`, `"givenAway"`).
    #[doc(hidden)]
    pub die_after: Option<&'static str>,
    /// Tests: the driver waits this long after the freeze (a slow last pass).
    #[doc(hidden)]
    pub stall_after_freeze: Option<Duration>,
    /// Tests: the source forgets the changes it follows once, after the first
    /// whole copy of the rows (a new leader, a restart).
    #[doc(hidden)]
    pub lose_changes_once: bool,
    /// Tests: right before the freeze the driver says so (`.0`) and waits to
    /// be let go (`.1`): a test acts on the source while the copy is done.
    #[doc(hidden)]
    pub before_freeze: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
    /// Asked between steps until the give-away: `true` calls the move off
    /// (a person cancelled it).
    pub cancelled: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// Copy only what consumers still need (`mv::floors`): the messages every
    /// consumer group has acked, outside the dedup window and with no dead
    /// letter left, stay behind, and the target starts each partition at its
    /// first message copied, as retention would leave it. Off: every message.
    /// An undo is a move back, from what the target holds.
    pub skip_consumed: bool,
}

impl Default for MoveOptions {
    fn default() -> MoveOptions {
        MoveOptions {
            page_bytes: mv::page_bytes(),
            freeze_max_ms: mv::freeze_max_ms(),
            steps_wait_ms: mv::steps_wait_ms(),
            drop_limit: 2_000,
            max_skew_ms: std::env::var("QUEEN_RAFT_MAX_CLOCK_SKEW_MS")
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(500),
            die_after: None,
            stall_after_freeze: None,
            lose_changes_once: false,
            before_freeze: None,
            cancelled: None,
            skip_consumed: false,
        }
    }
}

/// Rows a call for changes returns at most.
const CHANGES_PAGE: usize = 2_000;

/// A pass of changes this small (rows) is the last before the freeze.
const SMALL_PASS: u64 = 2_000;

/// Passes of changes before a move that does not converge is given up.
const MAX_PASSES: u64 = 50;

/// Times the source may lose the changes it follows (a new leader, a
/// restart) before the move is given up.
const MAX_RESTARTS: u32 = 3;

/// What [`MoveOptions::die_after`] answers: nothing was called off.
pub const DRIVER_DIED: &str = "driver_died";

fn wall_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Group `g`'s clock against this node's, in µs, and how sure: the clock
/// read is somewhere inside the call, so half its time is the doubt.
async fn clock_offset(g: &dyn Rsm) -> Result<(i64, i64), MoveFailed> {
    let before = wall_micros();
    let out = call(g, "", MoveReq::Listed).await?;
    let after = wall_micros();
    let MoveOut::Listed { now_us, .. } = out else {
        return Err(MoveFailed::of("internal", "a list answered something else"));
    };
    let mid = before + (after - before) / 2;
    Ok((now_us - mid, (after - before) / 2 + 1))
}

fn ctx(tenant: &str) -> ReqCtx {
    ReqCtx::new(tenant, Deadline::after(Duration::from_secs(30)))
}

async fn call(g: &dyn Rsm, tenant: &str, req: MoveReq) -> Result<MoveOut, MoveFailed> {
    // A retryable answer (no leader yet, a leader change, a busy group) is
    // sent again for a while: the move's steps are idempotent.
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        match g.moving(ctx(tenant), req.clone()).await {
            Ok(out) => return Ok(out),
            Err(e) if retryable(&e) && Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => return Err(e.into()),
        }
    }
}

async fn write(g: &dyn Rsm, tenant: &str, op: MoveOp) -> Result<u64, MoveFailed> {
    match call(g, tenant, MoveReq::Write(op)).await? {
        MoveOut::Written { index } => Ok(index),
        other => Err(MoveFailed::of(
            "internal",
            format!("a write answered {other:?}"),
        )),
    }
}

async fn survey(g: &dyn Rsm, spec: &MoveSpec) -> Result<Survey, MoveFailed> {
    match call(
        g,
        &spec.tenant,
        MoveReq::Survey {
            tenant: spec.tenant.clone(),
            namespace: spec.namespace.clone(),
            at_least: 0,
        },
    )
    .await?
    {
        MoveOut::Survey(s) => Ok(s),
        other => Err(MoveFailed::of(
            "internal",
            format!("a survey answered {other:?}"),
        )),
    }
}

/// The digest of the namespace's rows at `g`, as the target holds them after
/// `cut` (the target's own rows: no cut).
async fn digest(
    g: &dyn Rsm,
    spec: &MoveSpec,
    cut: &[(u64, u64)],
) -> Result<mv::Digest, MoveFailed> {
    match call(
        g,
        &spec.tenant,
        MoveReq::Digest {
            tenant: spec.tenant.clone(),
            namespace: spec.namespace.clone(),
            at_least: 0,
            cut: cut.to_vec(),
        },
    )
    .await?
    {
        MoveOut::Digest(d) => Ok(d),
        other => Err(MoveFailed::of(
            "internal",
            format!("a digest answered {other:?}"),
        )),
    }
}

/// One partition's copy: where its records stand at the target.
struct PartCopy {
    pid: u64,
    queue: String,
    /// The first offset the target does not hold yet; `None` before its first
    /// records.
    next: Option<u64>,
    /// `skip_consumed`: where its copy starts (`mv::floors`).
    floor: Option<u64>,
    /// The first offset the target holds of it, where that is above the
    /// source's log start: the partition is cut there (the frame that holds
    /// the floor, so the cut falls on a frame's start).
    cut: Option<u64>,
}

/// Source: the floors of a move that copies only what consumers still need.
async fn floors(g: &dyn Rsm, spec: &MoveSpec) -> Result<Vec<(u64, u64)>, MoveFailed> {
    match call(
        g,
        &spec.tenant,
        MoveReq::Floors {
            tenant: spec.tenant.clone(),
            namespace: spec.namespace.clone(),
        },
    )
    .await?
    {
        MoveOut::Floors(f) => Ok(f),
        other => Err(MoveFailed::of(
            "internal",
            format!("floors answered {other:?}"),
        )),
    }
}

/// The move's state the driver keeps.
struct Run<'a> {
    g: &'a MoveGroups,
    spec: MoveSpec,
    opts: MoveOptions,
    parts: Vec<PartCopy>,
    queues_sent: std::collections::HashSet<String>,
    progress: Progress,
    report: &'a (dyn Fn(&Progress) + Send + Sync),
}

impl Run<'_> {
    fn step(&mut self, step: &'static str) {
        self.progress.step = step;
        (self.report)(&self.progress);
    }

    /// A person cancelled the move: it is called off (before the give-away
    /// only; after it the move only goes forward).
    fn check_cancel(&self) -> Result<(), MoveFailed> {
        match &self.opts.cancelled {
            Some(c) if c() => Err(MoveFailed::of("cancelled", "the move was cancelled")),
            _ => Ok(()),
        }
    }

    /// Tests: the driver dies here when asked to ([`MoveOptions::die_after`]).
    fn dies(&self, step: &'static str) -> Result<(), MoveFailed> {
        if self.opts.die_after == Some(step) {
            return Err(MoveFailed::of(
                DRIVER_DIED,
                format!("the driver died after {step}"),
            ));
        }
        Ok(())
    }

    /// Records of one partition from where the target stands up to `upto`.
    async fn copy_records(&mut self, i: usize, upto: i64) -> Result<(), MoveFailed> {
        if upto < 0 {
            return Ok(());
        }
        loop {
            let (pid, queue, from) = {
                let p = &self.parts[i];
                (p.pid, p.queue.clone(), p.next.or(p.floor).unwrap_or(0))
            };
            if p_done(self.parts[i].next, upto) {
                return Ok(());
            }
            let out = call(
                &*self.g.source,
                &self.spec.tenant,
                MoveReq::Records {
                    tenant: self.spec.tenant.clone(),
                    queue: queue.clone(),
                    pid,
                    from,
                    upto: upto as u64,
                    max_bytes: self.opts.page_bytes,
                    at_least: 0,
                },
            )
            .await?;
            let MoveOut::Records {
                appends,
                next,
                partition_row,
                queue_row,
                ..
            } = out
            else {
                return Err(MoveFailed::of(
                    "internal",
                    "records answered something else",
                ));
            };
            let mut rows: Vec<WireRow> = Vec::new();
            if self.parts[i].next.is_none() {
                // The partition's first records: its queue's row (once) and
                // its own, positioned just below them.
                if let Some(q) = queue_row {
                    if self.queues_sent.insert(queue.clone()) {
                        rows.push(WireRow {
                            ks: Keyspace::Queues.slot() as u8,
                            key: keys::queues(&self.spec.tenant, &queue),
                            value: Some(q),
                        });
                    }
                }
                let mut p = rows::partition_decode(&partition_row).map_err(|e| {
                    MoveFailed::of("internal", format!("partition {pid}'s row: {e}"))
                })?;
                let first = appends
                    .first()
                    .map(|a| a.base_offset)
                    .unwrap_or((p.last_offset + 1).max(0) as u64);
                if self.parts[i].floor.is_some() && first > p.log_start {
                    self.parts[i].cut = Some(first);
                }
                p.last_offset = first as i64 - 1;
                p.log_start = p.log_start.min(first);
                p.txns_start = p.txns_start.min(first);
                rows.push(WireRow {
                    ks: Keyspace::Partitions.slot() as u8,
                    key: keys::pid_key(pid).to_vec(),
                    value: Some(serde_bytes::ByteBuf::from(rows::partition_encode(&p))),
                });
                self.parts[i].next = Some(first);
            }
            let bytes: u64 = appends.iter().map(|a| a.blob.len() as u64).sum();
            let last = appends.last().map(|a| a.base_offset + u64::from(a.count));
            write(
                &*self.g.target,
                &self.spec.tenant,
                MoveOp::Import {
                    spec: self.spec.clone(),
                    rows,
                    appends,
                },
            )
            .await?;
            self.progress.bytes_copied += bytes;
            if let Some(l) = last {
                self.parts[i].next = Some(l);
            }
            if next.is_none() || last.is_none() {
                return Ok(());
            }
        }
    }

    /// Every row of the namespace, page by page.
    /// Every row of the namespace, page by page. `skip_partitions`: not the
    /// partition rows, which the records keep while messages still flow (the
    /// last pass copies them).
    async fn copy_rows(&mut self, skip_partitions: bool) -> Result<u64, MoveFailed> {
        let mut cursor = RowCursor::default();
        let mut n = 0u64;
        loop {
            let out = call(
                &*self.g.source,
                &self.spec.tenant,
                MoveReq::Rows {
                    tenant: self.spec.tenant.clone(),
                    namespace: self.spec.namespace.clone(),
                    cursor: cursor.clone(),
                    max_bytes: self.opts.page_bytes,
                    at_least: 0,
                    cut: self.cut(),
                },
            )
            .await?;
            let MoveOut::Rows { mut rows, next, .. } = out else {
                return Err(MoveFailed::of("internal", "rows answered something else"));
            };
            if skip_partitions {
                rows.retain(|r| r.ks != Keyspace::Partitions.slot() as u8);
            }
            n += rows.len() as u64;
            if !rows.is_empty() {
                write(
                    &*self.g.target,
                    &self.spec.tenant,
                    MoveOp::Import {
                        spec: self.spec.clone(),
                        rows,
                        appends: Vec::new(),
                    },
                )
                .await?;
            }
            self.progress.rows_copied = n;
            match next {
                Some(c) => cursor = c,
                None => return Ok(n),
            }
        }
    }

    /// The source follows the namespace's changes from here (again from
    /// nothing when it did).
    async fn follow(&self) -> Result<(), MoveFailed> {
        let out = call(
            &*self.g.source,
            &self.spec.tenant,
            MoveReq::Follow {
                tenant: self.spec.tenant.clone(),
                namespace: self.spec.namespace.clone(),
                move_id: self.spec.id.clone(),
            },
        )
        .await?;
        match out {
            MoveOut::Following => Ok(()),
            other => Err(MoveFailed::of(
                "internal",
                format!("a follow answered {other:?}"),
            )),
        }
    }

    /// The source stops following (best effort: a node that restarted
    /// follows nothing anyway).
    async fn unfollow(&self) {
        let _ = call(
            &*self.g.source,
            &self.spec.tenant,
            MoveReq::Unfollow {
                move_id: self.spec.id.clone(),
            },
        )
        .await;
    }

    /// The target keeps of the namespace only its partitions and their
    /// records.
    async fn clear(&self) -> Result<(), MoveFailed> {
        loop {
            let idx = write(
                &*self.g.target,
                &self.spec.tenant,
                MoveOp::Clear {
                    spec: self.spec.clone(),
                    limit: self.opts.drop_limit,
                },
            )
            .await?;
            if idx == 0 {
                return Ok(());
            }
        }
    }

    /// The rows that changed since the last call, as they are now; with
    /// `partitions`, every partition row too. How many rows were imported.
    async fn copy_changes(&mut self, partitions: bool) -> Result<u64, MoveFailed> {
        let mut n = 0u64;
        let mut first = true;
        loop {
            let out = call(
                &*self.g.source,
                &self.spec.tenant,
                MoveReq::Changes {
                    tenant: self.spec.tenant.clone(),
                    namespace: self.spec.namespace.clone(),
                    move_id: self.spec.id.clone(),
                    max_rows: CHANGES_PAGE,
                    partitions: partitions && first,
                    cut: self.cut(),
                },
            )
            .await?;
            first = false;
            let MoveOut::Changes { rows, left } = out else {
                return Err(MoveFailed::of(
                    "internal",
                    "changes answered something else",
                ));
            };
            n += rows.len() as u64;
            if !rows.is_empty() {
                write(
                    &*self.g.target,
                    &self.spec.tenant,
                    MoveOp::Import {
                        spec: self.spec.clone(),
                        rows,
                        appends: Vec::new(),
                    },
                )
                .await?;
            }
            if left == 0 {
                return Ok(n);
            }
        }
    }

    /// The records written since the last copy, every partition of the
    /// namespace as the source has it now (new ones too). The survey.
    async fn catch_up(&mut self) -> Result<Survey, MoveFailed> {
        let now = survey(&*self.g.source, &self.spec).await?;
        for p in &now.partitions {
            let i = self.part_index(p.pid, &p.queue);
            self.copy_records(i, p.last_offset).await?;
        }
        Ok(now)
    }

    /// The whole copy of the rows: clear what the target holds of them,
    /// follow the source's changes, every row but the partitions'.
    async fn copy_all_rows(&mut self) -> Result<u64, MoveFailed> {
        self.follow().await?;
        self.clear().await?;
        let n = self.copy_rows(true).await?;
        self.progress.passes += 1;
        Ok(n)
    }

    /// Partitions the target holds that the source does not any more: gone.
    async fn drop_vanished(&mut self, s: &Survey) -> Result<(), MoveFailed> {
        let live: std::collections::HashSet<u64> = s.partitions.iter().map(|p| p.pid).collect();
        let rows: Vec<WireRow> = self
            .parts
            .iter()
            .filter(|p| !live.contains(&p.pid) && p.next.is_some())
            .map(|p| WireRow {
                ks: Keyspace::Partitions.slot() as u8,
                key: keys::pid_key(p.pid).to_vec(),
                value: None,
            })
            .collect();
        if rows.is_empty() {
            return Ok(());
        }
        write(
            &*self.g.target,
            &self.spec.tenant,
            MoveOp::Import {
                spec: self.spec.clone(),
                rows,
                appends: Vec::new(),
            },
        )
        .await?;
        Ok(())
    }

    fn part_index(&mut self, pid: u64, queue: &str) -> usize {
        match self.parts.iter().position(|p| p.pid == pid) {
            Some(i) => i,
            None => {
                self.parts.push(PartCopy {
                    pid,
                    queue: queue.to_string(),
                    next: None,
                    floor: None,
                    cut: None,
                });
                self.parts.len() - 1
            }
        }
    }

    /// The partitions the target holds cut, each at its first offset held.
    fn cut(&self) -> Vec<(u64, u64)> {
        self.parts
            .iter()
            .filter_map(|p| p.cut.map(|c| (p.pid, c)))
            .collect()
    }

    /// After the freeze nothing of the namespace moves: every cut partition
    /// must still need nothing below its cut. A consumer group sent back
    /// below it (a seek), or a group or a route that appeared since, calls
    /// the move off rather than leave a consumer on missing messages.
    async fn check_floors(&self) -> Result<(), MoveFailed> {
        if self.parts.iter().all(|p| p.cut.is_none()) {
            return Ok(());
        }
        let now: std::collections::HashMap<u64, u64> = floors(&*self.g.source, &self.spec)
            .await?
            .into_iter()
            .collect();
        for p in &self.parts {
            let Some(cut) = p.cut else { continue };
            match now.get(&p.pid) {
                Some(f) if *f >= cut => {}
                found => {
                    return Err(MoveFailed::of(
                        "consumer_below_copy",
                        format!(
                            "partition {} of queue {}: a consumer now needs {} while the copy \
                             starts at {cut} (a seek back, or a group or a route added during \
                             the copy); move it again",
                            p.pid,
                            p.queue,
                            found.map_or("every message".to_string(), |f| format!("offset {f}"))
                        ),
                    ))
                }
            }
        }
        Ok(())
    }

    /// Call the move off: the source thaws, the target drops what it copied.
    async fn call_off(&self) {
        self.unfollow().await;
        let _ = write(
            &*self.g.source,
            &self.spec.tenant,
            MoveOp::Thaw {
                spec: self.spec.clone(),
            },
        )
        .await;
        drop_arrived(&*self.g.target, &self.spec, self.opts.drop_limit).await;
    }
}

fn p_done(next: Option<u64>, upto: i64) -> bool {
    next.is_some_and(|n| n as i64 > upto)
}

/// The target drops what a called-off move copied, until nothing is left
/// (bounded: a node that keeps refusing leaves it to the next try).
pub async fn drop_arrived(target: &dyn Rsm, spec: &MoveSpec, limit: u32) {
    let end = Instant::now() + Duration::from_secs(120);
    while Instant::now() < end {
        match write(
            target,
            &spec.tenant,
            MoveOp::DropArrived {
                spec: spec.clone(),
                limit,
            },
        )
        .await
        {
            Ok(0) => return,
            Ok(_) => {}
            Err(e) if waits(&e) => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(_) => return,
        }
    }
}

/// The source's cleanup after the keep time: its kept rows go, a chunk at a
/// time, until nothing is left. `Ok(true)` once done.
pub async fn cleanup(source: &dyn Rsm, spec: &MoveSpec, limit: u32) -> Result<bool, MoveFailed> {
    let end = Instant::now() + Duration::from_secs(300);
    while Instant::now() < end {
        match write(
            source,
            &spec.tenant,
            MoveOp::Cleanup {
                spec: spec.clone(),
                limit,
            },
        )
        .await
        {
            Ok(0) => return Ok(true),
            Ok(_) => {}
            Err(e) if waits(&e) => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(false)
}

/// What one look of [`watch`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Watched {
    /// Frozen namespaces given back past their deadline.
    pub thawed: usize,
    /// Arriving namespaces taken: their source gave them away.
    pub taken: usize,
    /// Chunks of called-off copies dropped.
    pub dropped: usize,
    /// Chunks of kept copies deleted past their keep time.
    pub cleaned: usize,
}

/// One chunk of a drop or a cleanup: `Ok(true)` once nothing is left.
async fn one_chunk(g: &dyn Rsm, tenant: &str, op: MoveOp) -> Result<bool, MoveFailed> {
    match write(g, tenant, op).await {
        Ok(index) => Ok(index == 0),
        Err(e) if waits(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

/// One look at the namespaces that are not active in group `me` (`here`,
/// which this node leads), and the steps that end their moves with no
/// driver left: after the freeze the two groups finish alone.
///
/// - Frozen past its deadline: the move is off, the namespace active again.
/// - Arriving: the source says. Given away to here by this move: take it.
///   Active again after this move, or frozen or given away by another one:
///   the copy goes. Frozen for this move: wait (the give-away or the
///   deadline comes). Never frozen for this move: nothing; its driver, or
///   the catalog's register of moves, ends it.
/// - Given away, past the keep time: the kept rows go, a chunk a look.
///
/// `group` gives the handle of another group, local or remote.
pub async fn watch(
    me: usize,
    here: &dyn Rsm,
    group: &(dyn Fn(usize) -> Option<Arc<dyn Rsm>> + Send + Sync),
    limit: u32,
) -> Result<Watched, MoveFailed> {
    let MoveOut::Listed { now_us, rows } = call(here, "", MoveReq::Listed).await? else {
        return Err(MoveFailed::of("internal", "a list answered something else"));
    };
    let mut w = Watched::default();
    for l in rows {
        let r = &l.row;
        let Some(id) = r.move_id.clone() else {
            continue;
        };
        let spec = |from: usize, to: usize, version: u64| MoveSpec {
            id: id.clone(),
            tenant: l.tenant.clone(),
            namespace: l.namespace.clone(),
            from,
            to,
            version,
        };
        match r.state {
            Some(OwnerState::Frozen) if r.deadline_us.is_some_and(|d| now_us >= d) => {
                let s = spec(me, r.to.unwrap_or(me), r.version);
                write(here, &l.tenant, MoveOp::Expire { spec: s }).await?;
                w.thawed += 1;
            }
            Some(OwnerState::Arriving) => {
                let Some(from) = r.from else { continue };
                let Some(src) = group(from) else { continue };
                let owner = call(
                    &*src,
                    &l.tenant,
                    MoveReq::Owner {
                        tenant: l.tenant.clone(),
                        namespace: l.namespace.clone(),
                    },
                )
                .await;
                // The source did not answer: ask again at the next look.
                let Ok(MoveOut::Owner(at_source)) = owner else {
                    continue;
                };
                let s = spec(from, me, r.version);
                let ours = |o: &OwnerRow| o.move_id.as_deref() == Some(id.as_str());
                match at_source {
                    Some(o) if ours(&o) && o.state == Some(OwnerState::Moved) && o.group == me => {
                        let kv_next = o.kv_next.unwrap_or(0);
                        write(here, &l.tenant, MoveOp::Take { spec: s, kv_next }).await?;
                        w.taken += 1;
                    }
                    Some(o) if ours(&o) && o.state == Some(OwnerState::Frozen) => {}
                    Some(o)
                        if ours(&o)
                            || matches!(o.state, Some(OwnerState::Frozen | OwnerState::Moved)) =>
                    {
                        one_chunk(here, &l.tenant, MoveOp::DropArrived { spec: s, limit }).await?;
                        w.dropped += 1;
                    }
                    _ => {}
                }
            }
            Some(OwnerState::Moved) if r.keep_until_us.is_some_and(|k| now_us >= k) => {
                let s = spec(me, r.group, r.version);
                one_chunk(here, &l.tenant, MoveOp::Cleanup { spec: s, limit }).await?;
                w.cleaned += 1;
            }
            _ => {}
        }
    }
    Ok(w)
}

/// How [`settle`] left a move whose driver is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settled {
    /// The target owns the namespace.
    Moved,
    /// Nothing changed for clients, and the target holds none of its copy.
    CalledOff,
    /// Its copy is still being dropped, a chunk a call: ask again.
    Pending,
}

/// The owner row of `spec`'s namespace in group `g`.
async fn owner_in(g: &dyn Rsm, spec: &MoveSpec) -> Result<Option<OwnerRow>, MoveFailed> {
    match call(
        g,
        &spec.tenant,
        MoveReq::Owner {
            tenant: spec.tenant.clone(),
            namespace: spec.namespace.clone(),
        },
    )
    .await?
    {
        MoveOut::Owner(o) => Ok(o),
        other => Err(MoveFailed::of(
            "internal",
            format!("an owner read answered {other:?}"),
        )),
    }
}

/// End move `spec` whose driver is gone, wherever it stopped, from what the
/// two groups' own rows say (not from what the driver last wrote):
///
/// - taken by the target: done (the tenant's default group records it);
/// - given away by the source: the target takes it (the decision is made);
/// - frozen for it: the source thaws now, without waiting for the deadline
///   (nothing was given away, so the move is off);
/// - before the freeze: the move is off.
///
/// A move that is off loses the target's copy, a chunk a call. Safe to run
/// while the driver still lives: every step it would take next is refused
/// once the move is off, and it calls the move off itself.
pub async fn settle(g: &MoveGroups, spec: &MoveSpec, limit: u32) -> Result<Settled, MoveFailed> {
    let ours = |o: &OwnerRow| o.move_id.as_deref() == Some(spec.id.as_str());
    let record = |version: u64| MoveOp::Record {
        namespace: spec.namespace.clone(),
        group: spec.to,
        version,
    };
    let dst = owner_in(&*g.target, spec).await?;
    if let Some(d) = dst
        .as_ref()
        .filter(|o| ours(o) && o.here(spec.to) == mv::Here::Active)
    {
        if !spec.namespace.is_empty() {
            let _ = write(&*g.home, &spec.tenant, record(d.version)).await;
        }
        return Ok(Settled::Moved);
    }
    let src = owner_in(&*g.source, spec).await?;
    if let Some(s) = src
        .as_ref()
        .filter(|o| ours(o) && o.state == Some(OwnerState::Moved) && o.group == spec.to)
    {
        let take = MoveSpec {
            version: s.version,
            ..spec.clone()
        };
        write(
            &*g.target,
            &spec.tenant,
            MoveOp::Take {
                spec: take,
                kv_next: s.kv_next.unwrap_or(0),
            },
        )
        .await?;
        if !spec.namespace.is_empty() {
            let _ = write(&*g.home, &spec.tenant, record(s.version)).await;
        }
        return Ok(Settled::Moved);
    }
    if src
        .as_ref()
        .is_some_and(|o| ours(o) && o.state == Some(OwnerState::Frozen))
    {
        write(
            &*g.source,
            &spec.tenant,
            MoveOp::Thaw { spec: spec.clone() },
        )
        .await?;
    }
    if let Some(d) = dst
        .as_ref()
        .filter(|o| ours(o) && o.state == Some(OwnerState::Arriving))
    {
        let drop = MoveSpec {
            version: d.version,
            ..spec.clone()
        };
        let done = one_chunk(
            &*g.target,
            &spec.tenant,
            MoveOp::DropArrived { spec: drop, limit },
        )
        .await?;
        return Ok(if done {
            Settled::CalledOff
        } else {
            Settled::Pending
        });
    }
    Ok(Settled::CalledOff)
}

/// What [`check_after_restore`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RestoreChecked {
    /// Namespaces marked as given away: they left after the restored state.
    pub away: Vec<String>,
    /// Namespaces held frozen: they arrived after the restored state.
    pub held: Vec<String>,
}

/// Rule 4 for group `me` (`here`), restored or recovered: from the catalog's
/// moves, for each namespace the latest move that gave it away and named
/// `me`. Left from here: marked as the target's. Came here: held frozen
/// unless the restored rows say it was taken by that very move. Then the
/// group's hold is released. Moves called off, and moves before their
/// give-away, change nothing: the restored state is theirs.
/// `here` reaches the group's leader (its rows are read and written there);
/// `local` is this node's own facade of it, whose hold is released.
pub async fn check_after_restore(
    here: &dyn Rsm,
    local: &dyn Rsm,
    me: usize,
    moves: &[crate::rsm::catalog::MoveRow],
) -> Result<RestoreChecked, MoveFailed> {
    use std::collections::BTreeMap;
    let given = |m: &crate::rsm::catalog::MoveRow| {
        m.step != "calledOff"
            && (m.steps.iter().any(|s| s.step == "givenAway")
                || matches!(
                    m.step.as_str(),
                    "givenAway" | "taken" | "keeping" | "cleaning" | "done"
                ))
    };
    let mut latest: BTreeMap<(String, String), &crate::rsm::catalog::MoveRow> = BTreeMap::new();
    for m in moves
        .iter()
        .filter(|m| (m.from == me || m.to == me) && given(m))
    {
        let k = (m.tenant.clone(), m.namespace.clone());
        if latest.get(&k).is_none_or(|l| l.started_us < m.started_us) {
            latest.insert(k, m);
        }
    }
    let mut out = RestoreChecked::default();
    for m in latest.values() {
        let spec = MoveSpec {
            id: m.id.clone(),
            tenant: m.tenant.clone(),
            namespace: m.namespace.clone(),
            from: m.from,
            to: m.to,
            version: 0,
        };
        let row = owner_in(here, &spec).await?;
        let ours = row
            .as_ref()
            .is_some_and(|o| o.move_id.as_deref() == Some(m.id.as_str()));
        if m.from == me {
            if !(ours
                && row
                    .as_ref()
                    .is_some_and(|o| o.state == Some(OwnerState::Moved)))
            {
                write(here, &m.tenant, MoveOp::RestoredAway { spec }).await?;
                out.away.push(m.namespace.clone());
            }
        } else if !(ours && row.as_ref().is_some_and(|o| o.here(me) == mv::Here::Active)) {
            write(here, &m.tenant, MoveOp::RestoredHold { spec }).await?;
            out.held.push(m.namespace.clone());
        }
    }
    local.release_restore_hold();
    Ok(out)
}

/// Undo move `spec` (the move as it ran, from its source to its target): the
/// source drops the copy it kept, then the namespace moves back as any move
/// does, with a new version. `g` is the groups of the move being undone.
pub async fn undo(
    g: &MoveGroups,
    spec: &MoveSpec,
    back_id: &str,
    opts: MoveOptions,
    report: &(dyn Fn(&Progress) + Send + Sync),
) -> Result<Moved, MoveFailed> {
    if !cleanup(&*g.source, spec, opts.drop_limit).await? {
        return Err(MoveFailed::of(
            "cleanup_waits",
            "the kept copy is still being deleted; undo again shortly",
        ));
    }
    let back = MoveGroups {
        source: g.target.clone(),
        target: g.source.clone(),
        home: g.home.clone(),
    };
    let spec = MoveSpec {
        id: back_id.to_string(),
        tenant: spec.tenant.clone(),
        namespace: spec.namespace.clone(),
        from: spec.to,
        to: spec.from,
        version: 0,
    };
    run(&back, spec, opts, report).await
}

/// Move namespace `spec.namespace` of `spec.tenant` from `spec.from` to
/// `spec.to`. `spec.version` is filled from the source's owner row.
pub async fn run(
    g: &MoveGroups,
    mut spec: MoveSpec,
    opts: MoveOptions,
    report: &(dyn Fn(&Progress) + Send + Sync),
) -> Result<Moved, MoveFailed> {
    if spec.from == spec.to {
        return Err(MoveFailed::of(
            "same_sub_cluster",
            "the namespace already lives there",
        ));
    }
    // 1. What moves.
    let s = survey(&*g.source, &spec).await?;
    if !s.outside_routes.is_empty() {
        return Err(MoveFailed::of(
            "splits_a_route",
            format!(
                "a route or a stream query of the namespace names queues outside it: {}",
                s.outside_routes.join(", ")
            ),
        ));
    }
    if s.deleting {
        return Err(MoveFailed::of(
            "namespace_deleting",
            "partitions of the namespace are being deleted; try again once they are gone",
        ));
    }
    // Times the target stamps after the move follow the source's: refused
    // when the two clocks surely differ by more than the tolerance.
    let (src, src_doubt) = clock_offset(&*g.source).await?;
    let (dst, dst_doubt) = clock_offset(&*g.target).await?;
    let skew_us = (src - dst).abs() - src_doubt - dst_doubt;
    if skew_us > opts.max_skew_ms as i64 * 1000 {
        return Err(MoveFailed::of(
            "clock_skew",
            format!(
                "the clocks of the two sub-clusters' leaders differ by at least {} ms, above the \
                 {} ms tolerance (QUEEN_RAFT_MAX_CLOCK_SKEW_MS)",
                skew_us / 1000,
                opts.max_skew_ms
            ),
        ));
    }
    let version = s.owner.as_ref().map_or(1, |o| o.version);
    spec.version = version + 1;
    let mut run = Run {
        g,
        spec: spec.clone(),
        opts,
        parts: Vec::new(),
        queues_sent: Default::default(),
        progress: Progress {
            step: "registered",
            bytes_copied: 0,
            bytes_total: 0,
            rows_copied: 0,
            rows_total: s.rows,
            passes: 0,
            estimated_pause_ms: None,
            paused_ms: None,
        },
        report,
    };
    run.step("registered");
    // 2. Arriving.
    write(
        &*g.target,
        &spec.tenant,
        MoveOp::Arrive {
            spec: spec.clone(),
            aliases: s.aliases.clone(),
        },
    )
    .await?;
    run.dies("registered")?;
    let result = run_copy(&mut run, &s).await;
    match result {
        Ok(moved) => Ok(moved),
        Err(e) if e.given_away || e.code == DRIVER_DIED => Err(e),
        Err(e) => {
            run.call_off().await;
            run.step("calledOff");
            Err(e)
        }
    }
}

async fn run_copy(run: &mut Run<'_>, s: &Survey) -> Result<Moved, MoveFailed> {
    let spec = run.spec.clone();
    // 3. Messages, while clients keep working: from each partition's floor
    //    when only what consumers still need is copied.
    if run.opts.skip_consumed {
        let at: std::collections::HashMap<u64, u64> =
            floors(&*run.g.source, &spec).await?.into_iter().collect();
        if at.is_empty()
            && !s.partitions.is_empty()
            && crate::rsm::dedup::record_index_mode() == crate::rsm::dedup::IndexMode::Segment
        {
            tracing::warn!(
                target: "rsm",
                move_id = %spec.id,
                tenant = %spec.tenant,
                namespace = %spec.namespace,
                "move: skipConsumed requested under DEDUP_INDEX=segment; copying full history \
                 because dedup hashes live in the message files"
            );
        }
        for p in &s.partitions {
            let i = run.part_index(p.pid, &p.queue);
            run.parts[i].floor = at.get(&p.pid).copied();
        }
    }
    run.step("copyingMessages");
    for p in &s.partitions {
        let i = run.part_index(p.pid, &p.queue);
        run.copy_records(i, p.last_offset).await?;
    }
    run.dies("copyingMessages")?;
    // 4. Rows, while clients keep working: a whole copy, then passes of what
    //    changed, until one is small (part 4b).
    run.check_cancel()?;
    run.step("copyingRows");
    let mut restarts = 0u32;
    let mut rows = run.copy_all_rows().await?;
    run.dies("copyingRows")?;
    if run.opts.lose_changes_once {
        run.unfollow().await;
    }
    run.step("following");
    let last_pass = loop {
        let started = Instant::now();
        let pass = async {
            run.catch_up().await?;
            run.copy_changes(false).await
        }
        .await;
        let n = match pass {
            Ok(n) => n,
            Err(e) if e.code == mv::CHANGES_LOST && restarts < MAX_RESTARTS => {
                restarts += 1;
                tracing::warn!(target: "rsm", move_id = %spec.id, restarts, "move: the source lost the changes it followed; the rows are copied again");
                rows = run.copy_all_rows().await?;
                continue;
            }
            Err(e) => return Err(e),
        };
        rows += n;
        run.progress.passes += 1;
        run.progress.rows_copied = rows;
        run.dies("following")?;
        run.check_cancel()?;
        let took = started.elapsed();
        // The pause is about the last pass again: what changed meanwhile.
        run.progress.estimated_pause_ms = Some(took.as_millis() as u64);
        let fits = (took.as_millis() as u64) * 2 <= run.opts.freeze_max_ms;
        if (n <= SMALL_PASS && fits) || run.progress.passes >= MAX_PASSES {
            break (n, took);
        }
    };
    if (last_pass.1.as_millis() as u64) > run.opts.freeze_max_ms {
        return Err(MoveFailed::of(
            "pause_too_long",
            format!(
                "the namespace changes as fast as it copies: after {} passes, the last one \
                 copied {} rows in {} ms, above the {} ms pause allowed \
                 (QUEEN_MOVE_FREEZE_MAX_MS)",
                run.progress.passes,
                last_pass.0,
                last_pass.1.as_millis(),
                run.opts.freeze_max_ms
            ),
        ));
    }
    // 5. Freeze.
    if let Some(h) = &run.opts.before_freeze {
        h.0.notify_one();
        h.1.notified().await;
    }
    // Once no step across namespaces is open on it: the source refuses the
    // freeze until then, and new steps of it meanwhile.
    let steps_end = Instant::now() + Duration::from_millis(run.opts.steps_wait_ms);
    loop {
        let frozen = write(
            &*run.g.source,
            &spec.tenant,
            MoveOp::Freeze {
                spec: spec.clone(),
                max_ms: run.opts.freeze_max_ms,
            },
        )
        .await;
        match frozen {
            Ok(_) => break,
            Err(e) if e.code == crate::rsm::planner::moving::STEPS_OPEN => {
                if Instant::now() >= steps_end {
                    return Err(MoveFailed::of(
                        &e.code,
                        format!(
                            "{} (still after {} ms, QUEEN_MOVE_STEPS_WAIT_MS)",
                            e.message, run.opts.steps_wait_ms
                        ),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => return Err(e),
        }
    }
    let frozen_at = Instant::now();
    run.step("frozen");
    run.dies("frozen")?;
    run.check_floors().await?;
    if let Some(d) = run.opts.stall_after_freeze {
        tokio::time::sleep(d).await;
    }
    // 6. The last pass: the last records, the partitions gone, the rows
    //    changed since the last pass and every partition row. The freeze is
    //    applied on the node that follows: nothing of the namespace changes
    //    after it.
    let fin = run.catch_up().await?;
    run.drop_vanished(&fin).await?;
    match run.copy_changes(true).await {
        Ok(n) => rows += n,
        Err(e) if e.code == mv::CHANGES_LOST => {
            // Lost now: every row again, frozen (a longer pause, the same copy).
            run.clear().await?;
            rows = run.copy_rows(false).await?;
        }
        Err(e) => return Err(e),
    }
    run.unfollow().await;
    run.progress.rows_copied = rows;
    // 7. Compare.
    let a = digest(&*run.g.source, &spec, &run.cut()).await?;
    let b = digest(&*run.g.target, &spec, &[]).await?;
    if a != b {
        return Err(MoveFailed::of(
            "copy_differs",
            format!("the copy differs from the source: {a:?} against {b:?}"),
        ));
    }
    run.check_cancel()?;
    // 8. The decision.
    run.step("givenAway");
    write(
        &*run.g.source,
        &spec.tenant,
        MoveOp::GiveAway { spec: spec.clone() },
    )
    .await?;
    run.dies("givenAway")?;
    // From here the move only goes forward. The take needs the source's KV
    // counter as it gave the namespace away: without it a key's version
    // could go back, so it is read until it is.
    let take_end = Instant::now() + Duration::from_secs(600);
    let kv_next = loop {
        let owner = call(
            &*run.g.source,
            &spec.tenant,
            MoveReq::Owner {
                tenant: spec.tenant.clone(),
                namespace: spec.namespace.clone(),
            },
        )
        .await;
        match owner {
            Ok(MoveOut::Owner(Some(o)))
                if o.state == Some(OwnerState::Moved)
                    && o.move_id.as_deref() == Some(spec.id.as_str()) =>
            {
                break o.kv_next.unwrap_or(0);
            }
            _ if Instant::now() < take_end => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            _ => {
                return Err(MoveFailed {
                    code: "outcome_unknown".into(),
                    message: "the source gave the namespace away and its row cannot be read; \
                              the target's watcher takes it"
                        .into(),
                    given_away: true,
                })
            }
        }
    };
    loop {
        match write(
            &*run.g.target,
            &spec.tenant,
            MoveOp::Take {
                spec: spec.clone(),
                kv_next,
            },
        )
        .await
        {
            Ok(_) => break,
            Err(e) if Instant::now() < take_end => {
                tracing::warn!(target: "rsm", code = %e.code, "move: the take did not land; again");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(mut e) => {
                e.given_away = true;
                return Err(e);
            }
        }
    }
    let paused = frozen_at.elapsed();
    run.progress.paused_ms = Some(paused.as_millis() as u64);
    run.step("taken");
    run.dies("taken")?;
    // The tenant's default group names the new owner (not needed for a home
    // move: the source and target wrote `ns/` themselves, and the cluster
    // catalog records `home/<tenant>`).
    if !spec.namespace.is_empty() {
        let _ = write(
            &*run.g.home,
            &spec.tenant,
            MoveOp::Record {
                namespace: spec.namespace.clone(),
                group: spec.to,
                version: spec.version,
            },
        )
        .await;
    }
    run.step("keeping");
    Ok(Moved {
        paused,
        rows,
        bytes: run.progress.bytes_copied,
        passes: run.progress.passes,
        restarts,
    })
}
