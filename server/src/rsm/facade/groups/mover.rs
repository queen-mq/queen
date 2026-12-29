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
//! 6. The target closes the copy, and both sides are compared. A difference
//!    calls the move off.
//! 7. The source gives the namespace away: the decision. Then the target
//!    takes it, raising its KV counter above the source's, and the tenant's
//!    default group records where it lives.
//!
//! Before the give-away any failure calls the move off: the source thaws and
//! the target drops what it copied; nothing changed for clients. After it,
//! the driver only goes forward: it retries the take until it lands.
//!
//! While a namespace moves there are two copies of it, and neither goes on a
//! guess. The target's goes once the source's own row says that the move is
//! off for good ([`Said::Off`]); the source's once its new owner's row says
//! that it has the namespace ([`took`]). A group that does not answer proves
//! nothing: both copies stay, and it is asked again.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::rsm::catalog::MoveRow;
use crate::rsm::facade::{Deadline, ReqCtx, Rsm, RsmError};
use crate::rsm::moving::{
    self as mv, FeedEnd, MoveOp, MoveOut, MoveReq, MoveSpec, OwnerRow, OwnerState, RowCursor,
    Survey, WireRow,
};
use crate::rsm::store::{keys, rows, Keyspace};

mod directory;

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

/// Why a move did not happen: it was called off, unless it is still `open`.
#[derive(Clone, Debug)]
pub struct MoveFailed {
    pub code: String,
    pub message: String,
    /// The driver stops, and the move is not over: its source does not say
    /// whether it gave the namespace away, or it did and the target has not
    /// taken it yet. Both copies stay; the groups' watchers go on with it
    /// ([`watch`]), and the catalog says how it ended ([`settle`]).
    pub open: bool,
    /// The group answered no: it did nothing of what it was asked.
    refused: bool,
}

impl MoveFailed {
    pub(super) fn of(code: &str, message: impl Into<String>) -> MoveFailed {
        MoveFailed {
            code: code.to_string(),
            message: message.into(),
            open: false,
            refused: false,
        }
    }
}

impl From<RsmError> for MoveFailed {
    fn from(e: RsmError) -> MoveFailed {
        match e {
            RsmError::Rejected { code, message } => MoveFailed {
                code,
                message,
                open: false,
                refused: true,
            },
            other => MoveFailed::of(other.code(), other.to_string()),
        }
    }
}

/// An answer worth sending again: nothing ran, or it may run later.
pub(super) fn retryable(e: &RsmError) -> bool {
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
            max_skew_ms: crate::config::env_u64("QUEEN_RAFT_MAX_CLOCK_SKEW_MS").unwrap_or(500),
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

/// One call of a move. A retryable answer (no leader yet, a leader change, a
/// busy group) is sent again for a while, under the same id: the first one may
/// still be on its way, and the group takes one of them. Landing late under an
/// id of its own, an import put an older row back over a newer one.
pub(super) async fn call(g: &dyn Rsm, tenant: &str, req: MoveReq) -> Result<MoveOut, MoveFailed> {
    let end = Instant::now() + Duration::from_secs(30);
    let request_id = ctx(tenant).request_id;
    loop {
        let ctx = ReqCtx {
            request_id,
            ..ctx(tenant)
        };
        match g.moving(ctx, req.clone()).await {
            Ok(out) => return Ok(out),
            Err(e) if retryable(&e) && Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => return Err(e.into()),
        }
    }
}

pub(super) async fn write(g: &dyn Rsm, tenant: &str, op: MoveOp) -> Result<(), MoveFailed> {
    match call(g, tenant, MoveReq::Write(op)).await? {
        MoveOut::Written { .. } => Ok(()),
        other => Err(MoveFailed::of(
            "internal",
            format!("a write answered {other:?}"),
        )),
    }
}

/// Send chunk `op` of a clear, a drop or a cleanup: whether none is left, as
/// the owner row says it. The command's own answer does not: one with nothing
/// to do is answered at the place in the log of whatever was on its way then
/// (2026-12-23: a target that other clients kept busy was cleared for good).
async fn chunk(g: &dyn Rsm, op: MoveOp) -> Result<bool, MoveFailed> {
    let Some(spec) = op.spec().cloned() else {
        return Err(MoveFailed::of("internal", "a chunk of no move"));
    };
    write(g, &spec.tenant, op.clone()).await?;
    let row = owner_in(g, &spec).await?;
    let ours = row.filter(|r| r.move_id.as_deref() == Some(spec.id.as_str()));
    Ok(match op {
        MoveOp::Clear { copy, .. } => ours.is_some_and(|r| r.copy >= copy),
        MoveOp::DropArrived { .. } => !ours.is_some_and(|r| r.state == Some(OwnerState::Arriving)),
        _ => !ours.is_some_and(|r| r.state == Some(OwnerState::Moved)),
    })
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
    /// When this driver last asked the source to freeze; `None`: it never
    /// did, and no one else does for its move.
    frozen_at: Option<Instant>,
    /// Whole copies of the rows started, and how many of them again.
    copies: u32,
    restarts: u32,
    /// The last of the source's answers with changes that arrived.
    got: u64,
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

    /// The source follows the namespace's changes from here, for the whole
    /// copy that comes next (again from nothing when it did for another).
    async fn follow(&mut self) -> Result<(), MoveFailed> {
        let out = call(
            &*self.g.source,
            &self.spec.tenant,
            MoveReq::Follow {
                tenant: self.spec.tenant.clone(),
                namespace: self.spec.namespace.clone(),
                move_id: self.spec.id.clone(),
                copy: self.copies + 1,
            },
        )
        .await?;
        self.got = 0;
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

    /// Before a whole copy of the rows: the target keeps of the namespace only
    /// its partitions and their records.
    async fn clear(&mut self) -> Result<(), MoveFailed> {
        self.copies += 1;
        let clear = MoveOp::Clear {
            spec: self.spec.clone(),
            limit: self.opts.drop_limit,
            copy: self.copies,
        };
        while !chunk(&*self.g.target, clear.clone()).await? {}
        Ok(())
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
                    got: self.got,
                },
            )
            .await?;
            first = false;
            let MoveOut::Changes { rows, left, answer } = out else {
                return Err(MoveFailed::of(
                    "internal",
                    "changes answered something else",
                ));
            };
            self.got = answer;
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

    /// Call the move off, and say what its source said then: it may have
    /// given the namespace away, with only the answer lost.
    async fn call_off(&self) -> Said {
        call_off(self.g, &self.spec).await.unwrap_or_else(|e| {
            tracing::warn!(target: "rsm", move_id = %self.spec.id, code = %e.code, error = %e.message, "move: the source does not answer the call-off");
            Said::Open
        })
    }
}

/// What a move's source says of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Said {
    /// It gave the namespace to the move's target, at this version, with its
    /// KV counter there.
    Gave {
        version: u64,
        kv_next: u64,
        feed: Option<FeedEnd>,
    },
    /// The move is off for good: the source refuses its freeze and its
    /// give-away from now on.
    Off,
    /// Neither yet.
    Open,
}

/// What `o`, the source's own row, says of move `spec`. A move gives its
/// namespace the version after its source's, and a call-off uses that version
/// up (`Planner::plan_thaw`): a source at the move's version whose row does
/// not name its target never gives the namespace to it.
fn says(spec: &MoveSpec, o: &OwnerRow) -> Said {
    // The source takes its copy back (`Planner::plan_take_back`): the row
    // names the target until it is shut out, and gives it nothing.
    if o.undoes.as_deref() == Some(spec.id.as_str()) {
        return Said::Off;
    }
    let ours = o.move_id.as_deref() == Some(spec.id.as_str());
    // Without the move's id: a release before 2026-12-22 cleaned the source
    // up and kept only where the namespace went.
    if o.group == spec.to && (ours || o.version >= spec.version) {
        return Said::Gave {
            version: o.version,
            kv_next: o.kv_next.unwrap_or(0),
            feed: o.feed.as_ref().and_then(|f| f.end),
        };
    }
    if ours && matches!(o.state, Some(OwnerState::Frozen | OwnerState::Moved)) {
        return Said::Open;
    }
    // Active under the move's id: called off by a release that left the
    // version as it was.
    if ours || o.version >= spec.version {
        return Said::Off;
    }
    Said::Open
}

/// [`says`] for a source with no row of the namespace. It is not the tenant's
/// default group, and the namespace left it: by a later move, when `home`,
/// the default group's row, names another owner at the move's version or
/// above. Anything else proves nothing, and the target's copy may be the only
/// one: a release before 2026-12-22 cleaned the source up without asking.
fn says_without_a_row(spec: &MoveSpec, home: Option<&OwnerRow>) -> Said {
    let later = home.is_some_and(|h| {
        h.move_id.as_deref() != Some(spec.id.as_str())
            && h.group != spec.to
            && h.version >= spec.version
    });
    if later {
        Said::Off
    } else {
        Said::Open
    }
}

/// How long a call-off waits for its source to say one thing or the other: a
/// give-away planned before it may still be on its way to being durable.
const CALL_OFF_WAIT: Duration = Duration::from_secs(10);

/// Call move `spec` off at its source, unless the source gave the namespace
/// away, and answer what the source's row says then. The row is read after the
/// call-off, whatever that answered: an answer may be lost, and "nothing to
/// do" is what a source answers that already gave the namespace away.
async fn call_off(g: &MoveGroups, spec: &MoveSpec) -> Result<Said, MoveFailed> {
    let end = Instant::now() + CALL_OFF_WAIT;
    let mut asked = None;
    loop {
        let said = match owner_in(&*g.source, spec).await? {
            Some(o) => says(spec, &o),
            // Nothing arrives at the target: there is nothing to be sure of.
            None if spec.version == 0 => Said::Off,
            None if asked == Some(true) => {
                let home = owner_in(&*g.home, spec).await?;
                return Ok(says_without_a_row(spec, home.as_ref()));
            }
            None => Said::Open,
        };
        if said != Said::Open || (asked.is_some() && Instant::now() >= end) {
            return Ok(said);
        }
        if asked.is_some() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let thaw = MoveOp::Thaw { spec: spec.clone() };
        asked = Some(write(&*g.source, &spec.tenant, thaw).await.is_ok());
    }
}

/// The tenant's default group names the target as the namespace's owner, at
/// `version`. Not for a home move: its source and target wrote `ns/`
/// themselves, and the cluster catalog records `home/<tenant>`. When it does
/// not land, the source tells the default group before its own row goes
/// ([`watch`]).
async fn record(g: &MoveGroups, spec: &MoveSpec, version: u64) {
    if spec.namespace.is_empty() {
        return;
    }
    let op = MoveOp::Record {
        namespace: spec.namespace.clone(),
        group: spec.to,
        version,
    };
    let _ = write(&*g.home, &spec.tenant, op).await;
}

fn p_done(next: Option<u64>, upto: i64) -> bool {
    next.is_some_and(|n| n as i64 > upto)
}

/// The target drops what a called-off move copied, until nothing is left:
/// `true` then (bounded: a node that keeps refusing leaves it to the next try).
pub async fn drop_arrived(target: &dyn Rsm, spec: &MoveSpec, limit: u32) -> bool {
    let end = Instant::now() + Duration::from_secs(120);
    let drop = MoveOp::DropArrived {
        spec: spec.clone(),
        limit,
    };
    while Instant::now() < end {
        match chunk(target, drop.clone()).await {
            Ok(true) => return true,
            Ok(false) => {}
            Err(e) if waits(&e) => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(_) => return false,
        }
    }
    false
}

/// The source's cleanup after the keep time: its kept rows go, a chunk at a
/// time, until nothing is left. `Ok(true)` once done.
pub async fn cleanup(source: &dyn Rsm, spec: &MoveSpec, limit: u32) -> Result<bool, MoveFailed> {
    let end = Instant::now() + Duration::from_secs(300);
    let clean = MoveOp::Cleanup {
        spec: spec.clone(),
        limit,
    };
    while Instant::now() < end {
        match chunk(source, clean.clone()).await {
            Ok(true) => return Ok(true),
            Ok(false) => {}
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
    /// Kept copies past their keep time that stay: no group says yet that it
    /// has the namespace.
    pub waiting: usize,
}

/// One [`chunk`], for who comes back for the next: one that has to wait is not
/// the last.
async fn one_chunk(g: &dyn Rsm, op: MoveOp) -> Result<bool, MoveFailed> {
    match chunk(g, op).await {
        Err(e) if waits(&e) => Ok(false),
        out => out,
    }
}

/// How long [`watch`] waits for another group's answer. A look goes over
/// every namespace that moves, and a group that does not answer must not hold
/// the others up: it is asked again at the next look.
const ASK_WAIT: Duration = Duration::from_secs(5);

/// How often [`watch`] says which kept copies wait past their keep time.
const WAITING_SAID_EVERY_US: i64 = 60_000_000;

/// The other groups, as one look of [`watch`] asks them.
struct Asks<'a> {
    group: &'a (dyn Fn(usize) -> Option<Arc<dyn Rsm>> + Send + Sync),
    /// Those that did not answer in this look: not asked again in it.
    silent: std::collections::HashSet<usize>,
}

impl Asks<'_> {
    async fn send(&mut self, g: usize, tenant: &str, req: MoveReq) -> Option<MoveOut> {
        if self.silent.contains(&g) {
            return None;
        }
        let at = (self.group)(g)?;
        let ctx = ReqCtx::new(tenant, Deadline::after(ASK_WAIT));
        match at.moving(ctx, req).await {
            Ok(out) => Some(out),
            Err(e) => {
                tracing::debug!(target: "rsm", group = g, error = %e, "moves: a group did not answer the watcher; asked again at the next look");
                if !matches!(e, RsmError::Rejected { .. }) {
                    self.silent.insert(g);
                }
                None
            }
        }
    }

    /// Group `g`'s owner row of the namespace `l` lists; `None`: it did not
    /// answer.
    async fn owner(&mut self, g: usize, l: &mv::ListedOwner) -> Option<Option<OwnerRow>> {
        let req = MoveReq::Owner {
            tenant: l.tenant.clone(),
            namespace: l.namespace.clone(),
        };
        match self.send(g, &l.tenant, req).await? {
            MoveOut::Owner(o) => Some(o),
            _ => None,
        }
    }
}

/// Whether `o`, the row of the group that move `spec` gave its namespace to,
/// says that the group took it: the row is at the move's version, or at a
/// later one (it may have passed the namespace on since). Not while the
/// namespace still arrives there, and not while the group holds it after a
/// restore from before the take ([`check_after_restore`]): what it has then
/// is older than what it was given.
fn took(spec: &MoveSpec, o: &OwnerRow) -> bool {
    let waits = o.move_id.as_deref() == Some(spec.id.as_str())
        && matches!(o.state, Some(OwnerState::Arriving | OwnerState::Frozen));
    o.version >= spec.version && !waits
}

/// The owner of the namespace whose copy group `me` keeps (`l`), and its
/// version, as a group that has it says; `None` while none does. That is the
/// group the move named, or, when that one does not say so, the owner that
/// the tenant's default group names (`home`, its row): the namespace moved on
/// from the target, which keeps no row of it once its own copy is gone.
async fn owner_after(
    asks: &mut Asks<'_>,
    me: usize,
    l: &mv::ListedOwner,
    spec: &MoveSpec,
    home: Option<&OwnerRow>,
) -> Option<(usize, u64)> {
    let r = &l.row;
    if let Some(Some(o)) = asks.owner(r.group, l).await {
        if took(spec, &o) {
            // On its way back there by a later move: it names the group that
            // still has it, at a version that is not its own yet.
            let back = o.state == Some(OwnerState::Arriving);
            return Some(if back {
                (r.group, r.version)
            } else {
                (o.group, o.version)
            });
        }
    }
    let on = home
        .map(|h| h.group)
        .filter(|g| *g != me && *g != r.group)?;
    let o = asks.owner(on, l).await??;
    (o.here(on) == mv::Here::Active && o.version > r.version).then_some((on, o.version))
}

/// Whether the namespace `l` lists, which group `here` gave up by `spec`, went
/// with its tenant's home, as a part of it, and the group that has the home now
/// says so. That is how a namespace leaves that a home had placed in its own
/// group, when the group that kept a copy of the home takes it back
/// (`cluster/take_back.rs`): there it has no row of its own, so no group ever
/// names an owner for it.
async fn went_with_its_home(
    asks: &mut Asks<'_>,
    here: &dyn Rsm,
    l: &mv::ListedOwner,
    spec: &MoveSpec,
) -> Result<bool, MoveFailed> {
    if l.namespace.is_empty() {
        return Ok(false);
    }
    let home = MoveSpec {
        namespace: String::new(),
        ..spec.clone()
    };
    let left = owner_in(here, &home).await?;
    if !left.is_some_and(|o| o.move_id.as_deref() == Some(spec.id.as_str())) {
        return Ok(false);
    }
    let of_home = mv::ListedOwner {
        namespace: String::new(),
        ..l.clone()
    };
    let there = asks.owner(l.row.group, &of_home).await.flatten();
    Ok(there.is_some_and(|o| took(&home, &o)))
}

/// One look at the namespaces that are not active in group `me` (`here`,
/// which this node leads), and the steps that end their moves with no
/// driver left: after the freeze the two groups finish alone.
///
/// - Frozen past its deadline: the move is off, the namespace active again.
/// - Arriving: the source says. Given away to here by this move (its copy
///   still kept or not): take it. Off for good: the copy goes. Neither yet:
///   the copy goes once the catalog's register of moves says that this one was
///   called off, and else waits for the give-away, the deadline or its driver.
/// - Given away, past the keep time: once the new owner says that it has the
///   namespace, and the tenant's default group names it, the kept rows go, a
///   chunk a look. Until then they stay: they may be the only copy, and this
///   group's row the only one that says where the namespace went.
///
/// Nothing in a group restored or recovered, until it has checked the
/// catalog's moves: its rows say what was so before.
///
/// `group` gives the handle of another group, local or remote; `home` the
/// default group of a tenant; `called_off` whether the register says that a
/// move is over and was called off.
pub async fn watch(
    me: usize,
    here: &dyn Rsm,
    group: &(dyn Fn(usize) -> Option<Arc<dyn Rsm>> + Send + Sync),
    home: &(dyn Fn(&str) -> usize + Send + Sync),
    called_off: &(dyn Fn(&str) -> bool + Send + Sync),
    limit: u32,
) -> Result<Watched, MoveFailed> {
    let mut w = Watched::default();
    if here.restore_held() {
        return Ok(w);
    }
    let MoveOut::Listed { now_us, rows } = call(here, "", MoveReq::Listed).await? else {
        return Err(MoveFailed::of("internal", "a list answered something else"));
    };
    let of = |l: &mv::ListedOwner, id: &str, from: usize, to: usize| MoveSpec {
        id: id.to_string(),
        tenant: l.tenant.clone(),
        namespace: l.namespace.clone(),
        from,
        to,
        version: l.row.version,
    };
    // The frozen ones first: clients wait for them, and no other group is
    // asked.
    for l in &rows {
        let r = &l.row;
        let (Some(id), Some(OwnerState::Frozen)) = (&r.move_id, r.state) else {
            continue;
        };
        if r.deadline_us.is_some_and(|d| now_us >= d) {
            let spec = of(l, id, me, r.to.unwrap_or(me));
            write(here, &l.tenant, MoveOp::Expire { spec }).await?;
            w.thawed += 1;
        }
    }
    let mut asks = Asks {
        group,
        silent: Default::default(),
    };
    let mut waiting = Vec::new();
    for l in &rows {
        let r = &l.row;
        let Some(id) = &r.move_id else { continue };
        match r.state {
            // A copy that is taken back: nothing arrives, and it is no copy to
            // drop. `cluster/take_back.rs` goes on with it.
            Some(OwnerState::Arriving) if r.comes_back() => {}
            // The drop began: it goes on to its end, and the source, which may
            // be lost, has nothing more to say about it.
            Some(OwnerState::Arriving) if r.cleaning => {
                let spec = of(l, id, r.from.unwrap_or(r.group), me);
                one_chunk(here, MoveOp::DropArrived { spec, limit }).await?;
                w.dropped += 1;
            }
            Some(OwnerState::Arriving) => {
                let Some(from) = r.from else { continue };
                let spec = of(l, id, from, me);
                let said = match asks.owner(from, l).await {
                    Some(Some(o)) => says(&spec, &o),
                    Some(None) => match asks.owner(home(&l.tenant), l).await {
                        Some(h) => says_without_a_row(&spec, h.as_ref()),
                        None => continue,
                    },
                    None => continue,
                };
                match said {
                    // Its driver tells the source nothing of a move that never
                    // froze the namespace ([`run`]). This copy came after its
                    // end, or came back with a restore.
                    Said::Open if !called_off(id) => {}
                    Said::Gave { kv_next, feed, .. } => {
                        let take = MoveOp::Take {
                            spec,
                            kv_next,
                            feed,
                        };
                        write(here, &l.tenant, take).await?;
                        w.taken += 1;
                    }
                    Said::Off | Said::Open => {
                        one_chunk(here, MoveOp::DropArrived { spec, limit }).await?;
                        w.dropped += 1;
                    }
                }
            }
            Some(OwnerState::Moved) if r.keep_until_us.is_some_and(|k| now_us >= k) => {
                let spec = of(l, id, me, r.group);
                let at_home = asks.owner(home(&l.tenant), l).await;
                let named = at_home.as_ref().and_then(Option::as_ref);
                // One that names this group does not have the namespace, and what
                // is kept here may be all there is.
                let found = owner_after(&mut asks, me, l, &spec, named).await;
                let Some((owner, version)) = found.filter(|(owner, _)| *owner != me) else {
                    if went_with_its_home(&mut asks, here, l, &spec).await? {
                        one_chunk(here, MoveOp::Cleanup { spec, limit }).await?;
                        w.cleaned += 1;
                    } else {
                        waiting.push(format!("{}/{} (to {})", l.tenant, l.namespace, r.group));
                    }
                    continue;
                };
                // The default group is told where the namespace went when it
                // does not know (it had no leader as the move ended), and says
                // it at the next look. A home's own row stays (`ns/`).
                let known = named.map_or(1, |h| h.version) >= version;
                if !l.namespace.is_empty() && !known {
                    if at_home.is_some() {
                        let op = MoveOp::Record {
                            namespace: l.namespace.clone(),
                            group: owner,
                            version,
                        };
                        asks.send(home(&l.tenant), &l.tenant, MoveReq::Write(op))
                            .await;
                    }
                    w.waiting += 1;
                    continue;
                }
                one_chunk(here, MoveOp::Cleanup { spec, limit }).await?;
                w.cleaned += 1;
            }
            _ => {}
        }
    }
    if !waiting.is_empty() {
        w.waiting += waiting.len();
        static SAID_US: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
        let last = SAID_US.load(std::sync::atomic::Ordering::Relaxed);
        if now_us.saturating_sub(last) >= WAITING_SAID_EVERY_US {
            SAID_US.store(now_us, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(target: "rsm", group = me, namespaces = %waiting.join(", "), "moves: copies kept past their keep time stay: the sub-cluster they moved to does not say that it has them");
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
pub(super) async fn owner_in(g: &dyn Rsm, spec: &MoveSpec) -> Result<Option<OwnerRow>, MoveFailed> {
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
/// - taken by the target: done (the tenant's default group records it), at
///   any time later, the source's kept copy long gone or not;
/// - given away by the source: the target takes it (the decision is made);
/// - anything before: the source calls the move off now, without waiting for
///   a freeze's deadline, and its row says so before anything else is done.
///
/// A move that is off loses the target's copy, a chunk a call. Safe to run
/// while the driver still lives, cut off from the catalog: the source takes
/// either the driver's give-away or this call-off, never both. A source that
/// does not say which it took leaves the move open: an error, and both copies
/// stay.
pub async fn settle(g: &MoveGroups, spec: &MoveSpec, limit: u32) -> Result<Settled, MoveFailed> {
    let ours = |o: &OwnerRow| o.move_id.as_deref() == Some(spec.id.as_str());
    let dst = owner_in(&*g.target, spec).await?;
    let taken = dst.as_ref().filter(|o| o.here(spec.to) == mv::Here::Active);
    if let Some(d) = taken.filter(|o| ours(o)) {
        record(g, spec, d.version).await;
        return Ok(Settled::Moved);
    }
    // A target of an older release kept no id on the row it took (a version
    // above 1: a move's, no placement's), and a source that is not the
    // default group keeps no row once its copy is gone. In the default group
    // no row is no proof: the namespace lives there.
    if let Some(d) = taken.filter(|o| o.move_id.is_none() && o.version > 1) {
        if !spec.namespace.is_empty()
            && owner_in(&*g.source, spec).await?.is_none()
            && owner_in(&*g.home, spec).await?.is_some()
        {
            record(g, spec, d.version).await;
            return Ok(Settled::Moved);
        }
    }
    let arriving = dst
        .as_ref()
        .filter(|o| ours(o) && o.state == Some(OwnerState::Arriving));
    // The version the move takes the namespace at: the target's row has it.
    let spec = MoveSpec {
        version: arriving.map_or(0, |o| o.version),
        ..spec.clone()
    };
    match call_off(g, &spec).await? {
        Said::Gave {
            version,
            kv_next,
            feed,
        } => {
            // A source marked after a restore has the version it had then.
            let version = version.max(spec.version);
            let spec = MoveSpec { version, ..spec };
            let take = MoveOp::Take {
                spec: spec.clone(),
                kv_next,
                feed,
            };
            write(&*g.target, &spec.tenant, take).await?;
            record(g, &spec, version).await;
            Ok(Settled::Moved)
        }
        Said::Off if arriving.is_none() => {
            // Its arrival may still be on its way there. The version it would
            // take, the one after the source's, is used up now: the target
            // drops its mark when it lands, and does not keep it for good.
            let row = owner_in(&*g.source, &spec).await?;
            if !row.as_ref().is_some_and(ours) {
                let version = row.map_or(1, |o| o.version) + 1;
                let thaw = MoveOp::Thaw {
                    spec: MoveSpec {
                        version,
                        ..spec.clone()
                    },
                };
                write(&*g.source, &spec.tenant, thaw).await?;
            }
            Ok(Settled::CalledOff)
        }
        Said::Off => {
            let drop = MoveOp::DropArrived {
                spec: spec.clone(),
                limit,
            };
            Ok(match one_chunk(&*g.target, drop).await? {
                true => Settled::CalledOff,
                false => Settled::Pending,
            })
        }
        Said::Open => Err(MoveFailed::of(
            "outcome_unknown",
            format!(
                "sub-cluster {} does not say whether it gave the namespace away: the copy in \
                 sub-cluster {} stays until it does",
                spec.from, spec.to
            ),
        )),
    }
}

/// What [`check_after_restore`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RestoreChecked {
    /// Namespaces marked as given away: they left after the restored state.
    pub away: Vec<String>,
    /// Namespaces held frozen: they arrived after the restored state.
    pub held: Vec<String>,
    /// Namespaces of the tenants whose home is here that live elsewhere since:
    /// the restored directory did not say so.
    pub elsewhere: Vec<String>,
    /// Queues, ephemeral declarations and aliases of the namespaces that live
    /// elsewhere, made since: the restored directory did not name them, or
    /// named another namespace for them.
    pub written: usize,
    /// Those that it named and that are gone since.
    pub removed: usize,
}

/// Whether move `m`, as its row in the catalog has it, gave its namespace away.
fn gave_away(m: &MoveRow) -> bool {
    m.step != "calledOff"
        && (m.steps.iter().any(|s| s.step == "givenAway")
            || matches!(
                m.step.as_str(),
                "givenAway" | "taken" | "keeping" | "cleaning" | "done"
            ))
}

/// Whether move `m`, not over in the catalog, gave its namespace away. It
/// names group `me`, restored or recovered, whose row of the namespace is
/// `row`. The catalog's row follows the driver, a second behind it, and says
/// "givenAway" before the source is asked to: the other group knows.
async fn gave_away_open(
    g: &MoveGroups,
    m: &MoveRow,
    me: usize,
    row: Option<&OwnerRow>,
) -> Result<bool, MoveFailed> {
    let ours = |o: &OwnerRow| o.move_id.as_deref() == Some(m.id.as_str());
    let arriving = |o: &OwnerRow| ours(o) && o.state == Some(OwnerState::Arriving);
    let spec = MoveSpec {
        id: m.id.clone(),
        tenant: m.tenant.clone(),
        namespace: m.namespace.clone(),
        from: m.from,
        to: m.to,
        version: row.filter(|o| arriving(o)).map_or(0, |o| o.version),
    };
    if m.to == me {
        // The copy here lacks what came after the restored state: the move is
        // off, unless its source gave the namespace away already.
        return match call_off(g, &spec).await? {
            Said::Gave { .. } => Ok(true),
            Said::Off => Ok(false),
            Said::Open => Err(MoveFailed::of(
                "outcome_unknown",
                format!(
                    "move {}: sub-cluster {} does not say whether it gave the namespace away",
                    m.id, m.from
                ),
            )),
        };
    }
    // Called off here before the restored state.
    if row.is_some_and(|o| ours(o) && o.here(me) == mv::Here::Active) {
        return Ok(false);
    }
    Ok(match owner_in(&*g.target, &spec).await {
        // Whole once its driver was about to have it given away: it compares
        // the two copies before.
        Ok(Some(o)) if arriving(&o) => gave_away(m),
        Ok(o) => o.is_some_and(|o| ours(&o) || o.here(m.to) == mv::Here::Active),
        Err(_) => gave_away(m),
    })
}

/// The namespaces that live in group `g` under a row of their own, or arrive
/// there.
pub(super) async fn living(g: usize, other: &dyn Rsm) -> Result<Vec<mv::ListedOwner>, MoveFailed> {
    let what = "which namespaces live there";
    match directory::ask(g, other, "", MoveReq::Living, what).await? {
        MoveOut::Listed { rows, .. } => Ok(rows),
        out => Err(directory::unexpected(g, &out)),
    }
}

/// How many of those that live in a sub-cluster are named to the person who
/// wants to retire it.
const STILL_NAMED: usize = 20;

/// What lives in group `g`, a tenant's home without a row among it: the first
/// [`STILL_NAMED`] by tenant and namespace (`""`: the tenant's home), and how
/// many there are.
pub(super) async fn still_in(
    g: usize,
    other: &dyn Rsm,
) -> Result<(Vec<(String, String)>, usize), MoveFailed> {
    let req = MoveReq::StillHere { first: STILL_NAMED };
    match directory::ask(g, other, "", req, "what still lives there").await? {
        MoveOut::StillHere { first, total } => Ok((first, total)),
        out => Err(directory::unexpected(g, &out)),
    }
}

/// The namespaces that the directories in group `g` place in group `me`.
pub(super) async fn placed_in(
    me: usize,
    g: usize,
    other: &dyn Rsm,
) -> Result<Vec<mv::ListedOwner>, MoveFailed> {
    let what = format!("which namespaces it places in sub-cluster {me}");
    let req = MoveReq::PlacedIn { group: me };
    match directory::ask(g, other, "", req, &what).await? {
        MoveOut::Listed { rows, .. } => Ok(rows),
        out => Err(directory::unexpected(g, &out)),
    }
}

/// Namespaces that one [`MoveOp::RestoredHere`] names, at most: it is one log
/// entry, of about 100 bytes each.
const PLACED_AT_ONCE: usize = 1_000;

/// Give the namespaces that were placed in group `me` (`here`) after its
/// backup their rows again, as the directories in the `others` have them.
async fn placed_since(
    here: &dyn Rsm,
    me: usize,
    others: &[(usize, Arc<dyn Rsm>)],
) -> Result<(), MoveFailed> {
    let said = others.iter().map(|(g, other)| placed_in(me, *g, &**other));
    for rows in futures_util::future::try_join_all(said).await? {
        for of_tenant in rows.chunk_by(|a, b| a.tenant == b.tenant) {
            for some in of_tenant.chunks(PLACED_AT_ONCE) {
                let placed = some.iter().map(|l| (l.namespace.clone(), l.row.version));
                let op = MoveOp::RestoredHere {
                    placed: placed.collect(),
                };
                write(here, &some[0].tenant, op).await?;
            }
        }
    }
    Ok(())
}

/// Rule 4 for group `me` (`here`), restored or recovered: from the catalog's
/// moves, for each namespace the latest move that gave it away and named
/// `me`. Left from here: marked as the group's where it lives now, by the
/// latest move of all (this group names it to others when it is the tenant's
/// default group, and the namespace may have moved on since). Came here: held
/// frozen unless the restored rows say it was taken by that very move, or a
/// later one began to take it on from here. Then the group's hold is released.
/// Moves called off, and moves before their give-away, change nothing: the
/// restored state is theirs. For a move that is not over in the catalog, the
/// other group says which it is ([`gave_away_open`]).
///
/// The directory of a tenant whose home is here (`home`) is as old as the
/// restored state too. What went from one other group to another since, or was
/// placed since, no move that names this group tells: each of the `others`
/// says which namespaces live there, and the directory takes what is newer.
/// Until 2026-12-23 it did not: the restored home sent every call of such a
/// namespace, for good, to the group it had left, or served it itself. They say
/// as well which queues, ephemeral declarations and aliases these namespaces
/// have, and the directory names those, and no other of them ([`directory`]).
///
/// No move tells either which namespaces were placed in `me` itself since: the
/// directories in the `others` do ([`placed_since`]). Until 2026-12-23 nobody
/// asked them. Such a namespace counted as a part of its tenant's home as the
/// backup has it. When that home had left since, what there was of the
/// namespace was deleted with the home's stale rows, and the calls for it, that
/// the home sent here, were sent back.
///
/// `here` reaches the group's leader (its rows are read and written there);
/// `local` is this node's own facade of it, whose hold is released; `groups`
/// gives the groups of a move. A group that does not answer: an error, and the
/// hold stays.
pub async fn check_after_restore(
    here: &dyn Rsm,
    local: &dyn Rsm,
    me: usize,
    moves: &[MoveRow],
    groups: &(dyn Fn(&MoveRow) -> MoveGroups + Send + Sync),
    others: &[(usize, Arc<dyn Rsm>)],
    home: &(dyn Fn(&str) -> bool + Send + Sync),
) -> Result<RestoreChecked, MoveFailed> {
    let spec_of = |m: &MoveRow| MoveSpec {
        id: m.id.clone(),
        tenant: m.tenant.clone(),
        namespace: m.namespace.clone(),
        from: m.from,
        to: m.to,
        version: 0,
    };
    // The latest move of each namespace that gave it away, and of those the
    // latest that names this group. An open move between two others is not
    // among them: its end tells the default group.
    type Latest<'a> = std::collections::BTreeMap<(&'a str, &'a str), &'a MoveRow>;
    let (mut last, mut named) = (Latest::new(), Latest::new());
    for m in moves {
        let names_me = m.from == me || m.to == me;
        let gave = if m.ended() || m.step == "taken" {
            gave_away(m)
        } else if names_me {
            let row = owner_in(here, &spec_of(m)).await?;
            gave_away_open(&groups(m), m, me, row.as_ref()).await?
        } else {
            false
        };
        if !gave {
            continue;
        }
        let k = (m.tenant.as_str(), m.namespace.as_str());
        for (latest, counts) in [(&mut last, true), (&mut named, names_me)] {
            if counts && latest.get(&k).is_none_or(|l| l.started_us < m.started_us) {
                latest.insert(k, m);
            }
        }
    }
    // Before a home that left is marked: its stale rows are those of every
    // namespace here that has no row of its own.
    placed_since(here, me, others).await?;
    let mut out = RestoreChecked::default();
    // For the same reason the homes come last: a namespace that a move brought
    // here after the backup has its own row once it is held. Until 2026-12-23 a
    // tenant's home was judged first. When it had left, its stale rows took
    // those of such a namespace with them out of the indexes the sweeps walk:
    // released later, its timers never fired and its KV rows never expired.
    let (homes, namespaces): (Vec<_>, Vec<_>) =
        named.iter().partition(|((_, ns), _)| ns.is_empty());
    for (k, m) in namespaces.into_iter().chain(homes) {
        let row = owner_in(here, &spec_of(m)).await?;
        if m.from == me {
            let now = last[k];
            let knows = row.as_ref().is_some_and(|o| {
                matches!(o.here(me), mv::Here::Moved { to } | mv::Here::Elsewhere { group: to } if to == now.to)
            });
            if !knows {
                let spec = spec_of(now);
                write(here, &m.tenant, MoveOp::RestoredAway { spec }).await?;
                out.away.push(m.namespace.clone());
            }
        } else {
            // Active under the id of this move, or of a later one that was
            // called off here. A row an older release took names no move: held.
            let id = row.as_ref().and_then(|o| o.move_id.as_deref());
            let since = |l: &MoveRow| id == Some(l.id.as_str()) && l.started_us >= m.started_us;
            let active = row.as_ref().is_some_and(|o| o.here(me) == mv::Here::Active);
            if !(active && moves.iter().any(since)) {
                let spec = spec_of(m);
                write(here, &m.tenant, MoveOp::RestoredHold { spec }).await?;
                out.held.push(m.namespace.clone());
            }
        }
    }
    directory::correct(here, me, others, home, &mut out).await?;
    local.release_restore_hold();
    Ok(out)
}

/// The home of `tenant` is in group `me` (`here`) and does not serve yet, for
/// its directory is as old as a kept copy or a backup
/// ([`OwnerRow::has_old_directory`]): it says from now on what the `others`
/// have, as that of a restored home does ([`check_after_restore`]).
pub(super) async fn correct_directory(
    here: &dyn Rsm,
    me: usize,
    others: &[(usize, Arc<dyn Rsm>)],
    tenant: &str,
) -> Result<(), MoveFailed> {
    let home = |t: &str| t == tenant;
    let mut out = RestoreChecked::default();
    directory::correct(here, me, others, &home, &mut out).await
}

/// Undo move `spec` (the move as it ran, from its source to its target): the
/// source drops the copy it kept, then the namespace moves back as any move
/// does, with a new version. `g` is the groups of the move being undone. The
/// target says first that the namespace is active there: one that does not,
/// or that holds it after a restore from before it took it, may have nothing
/// to move back, and the kept copy is then the only one.
pub async fn undo(
    g: &MoveGroups,
    spec: &MoveSpec,
    back_id: &str,
    opts: MoveOptions,
    report: &(dyn Fn(&Progress) + Send + Sync),
) -> Result<Moved, MoveFailed> {
    let there = owner_in(&*g.target, spec).await?;
    if !there.is_some_and(|o| o.here(spec.to) == mv::Here::Active) {
        return Err(MoveFailed::of(
            crate::rsm::planner::moving::MOVE_NOT_HERE,
            format!(
                "the namespace is not active in sub-cluster {}: there is nothing to move back, \
                 and sub-cluster {} keeps its copy",
                spec.to, spec.from
            ),
        ));
    }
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
        frozen_at: None,
        copies: 0,
        restarts: 0,
        got: 0,
        report,
    };
    run.step("registered");
    // 2. Arriving.
    let arrive = MoveOp::Arrive {
        spec: spec.clone(),
        aliases: s.aliases.clone(),
    };
    let arrived = write(&*g.target, &spec.tenant, arrive).await;
    // Unknown, and the target may still take it later.
    let unsure = arrived.is_err();
    let copied = match arrived {
        Ok(_) => {
            run.dies("registered")?;
            run_copy(&mut run, &s).await
        }
        // The target takes no part in it.
        Err(e) if e.refused => return Err(e),
        // It may hold the namespace as arriving: called off below.
        Err(e) => Err(e),
    };
    let failed = match copied {
        Ok(()) => return finish(&mut run).await,
        Err(e) if e.code == DRIVER_DIED => return Err(e),
        Err(e) => e,
    };
    run.unfollow().await;
    let limit = run.opts.drop_limit;
    // This driver alone freezes the namespace for its move. Before it asked
    // to, nothing was given away, whatever the source would say, and the move
    // is over once the target's copy is gone. The source is not told: its row
    // would place a namespace that has none, and keep it from going along with
    // its tenant's home.
    let not_given = run.frozen_at.is_none() && !unsure;
    if not_given && drop_arrived(&*g.target, &run.spec, limit).await {
        run.step("calledOff");
        return Err(failed);
    }
    match run.call_off().await {
        // What a target that does not answer keeps, its own watcher drops.
        Said::Off => {
            if !not_given {
                drop_arrived(&*g.target, &run.spec, limit).await;
            }
            run.step("calledOff");
            Err(failed)
        }
        // Only the answer to the give-away was lost.
        Said::Gave { .. } => finish(&mut run).await,
        Said::Open => Err(MoveFailed {
            message: format!(
                "{} (sub-cluster {} does not say whether it gave the namespace away: both copies \
                 stay, and the move ends once it does)",
                failed.message, spec.from
            ),
            open: true,
            ..failed
        }),
    }
}

/// Steps 3 to 8: the copy, the freeze and the give-away.
async fn run_copy(run: &mut Run<'_>, s: &Survey) -> Result<(), MoveFailed> {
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
            Err(e) if e.code == mv::CHANGES_LOST && run.restarts < MAX_RESTARTS => {
                run.restarts += 1;
                tracing::warn!(target: "rsm", move_id = %spec.id, restarts = run.restarts, "move: the source lost the changes it followed; the rows are copied again");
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
        run.frozen_at = Some(Instant::now());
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
    run.frozen_at = Some(Instant::now());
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
    // 7. Compare, once the target takes nothing more of the copy: a call sent
    //    twice may still arrive.
    let cut = run.cut();
    let (a, b) = tokio::join!(digest(&*run.g.source, &spec, &cut), async {
        let close = MoveOp::Close { spec: spec.clone() };
        write(&*run.g.target, &spec.tenant, close).await?;
        digest(&*run.g.target, &spec, &[]).await
    });
    let (a, b) = (a?, b?);
    if a != b {
        // A freeze has an end: past it the source serves its clients again,
        // and the two sides differ for that alone (Jepsen 2026-12-24: a
        // network cut longer than the freeze). Of a source that still holds
        // the freeze, the copy lacks something or has too much.
        let row = owner_in(&*run.g.source, &spec).await?;
        if row.is_some_and(|o| says(&spec, &o) == Said::Off) {
            return Err(MoveFailed::of(
                crate::rsm::planner::moving::MOVE_NOT_HERE,
                "the namespace is not frozen for this move any more (called off, or past its \
                 deadline): its clients write again",
            ));
        }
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
    run.dies("givenAway")
}

/// The source gave the namespace away: from here the move only goes forward.
async fn finish(run: &mut Run<'_>) -> Result<Moved, MoveFailed> {
    let spec = run.spec.clone();
    // The take needs the source's KV counter as it gave the namespace away:
    // without it a key's version could go back, so it is read until it is.
    let take_end = Instant::now() + Duration::from_secs(600);
    let (kv_next, feed) = loop {
        match owner_in(&*run.g.source, &spec)
            .await
            .map(|o| o.map(|o| says(&spec, &o)))
        {
            Ok(Some(Said::Gave { kv_next, feed, .. })) => break (kv_next, feed),
            _ if Instant::now() < take_end => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            _ => {
                return Err(MoveFailed {
                    open: true,
                    ..MoveFailed::of(
                        "outcome_unknown",
                        "the source gave the namespace away and its row cannot be read; the \
                         target's watcher takes it",
                    )
                })
            }
        }
    };
    loop {
        let take = MoveOp::Take {
            spec: spec.clone(),
            kv_next,
            feed,
        };
        match write(&*run.g.target, &spec.tenant, take).await {
            Ok(_) => break,
            Err(e) if Instant::now() < take_end => {
                tracing::warn!(target: "rsm", code = %e.code, "move: the take did not land; again");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => return Err(MoveFailed { open: true, ..e }),
        }
    }
    let paused = run.frozen_at.map_or(Duration::ZERO, |at| at.elapsed());
    run.progress.paused_ms = Some(paused.as_millis() as u64);
    run.step("taken");
    run.dies("taken")?;
    record(run.g, &spec, spec.version).await;
    run.step("keeping");
    Ok(Moved {
        paused,
        rows: run.progress.rows_copied,
        bytes: run.progress.bytes_copied,
        passes: run.progress.passes,
        restarts: run.restarts,
    })
}
