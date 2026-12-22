//! A queue delete that cannot kill the cluster, and a partition name that is
//! never taken twice (2.12).
//!
//! Until 2.12 a queue's delete was ONE entry: `QueueDelete` (apply sweeps both
//! name indexes for every partition), a `GarbageAdd` naming every partition
//! (a garbage row and a gauge settlement each) and a first chunk. A queue with
//! 2.6 million partitions made that entry cost about 0.6 KB a partition in one
//! open store transaction on every node, at once, and again at every boot that
//! replayed it: three brokers near their memory limit died and kept dying.
//! It also let a name be taken twice: `QueueDelete` dropped the name while
//! the old partition was still being swept, a push re-created the name with a
//! new pid, and the old pid's last chunk (`del_partition`, which deletes the
//! name row without asking whose it is) deleted the NEW partition's name. The
//! next push made a third partition, and the key's messages were split over
//! two. Apply must stay as it is (a 2.11 node and a 2.12 node end in the same
//! state), so the fix is what a 2.12 leader plans:
//!
//! - the partitions go first and the name goes last ([`run_queue_delete`]):
//!   pages of at most [`PAGE_PIDS`] partitions, each one entry of
//!   `GarbageAdd` + a first `DeleteChunk` while the queue row is still there,
//!   finished before the next page; `QueueDelete` alone once the queue has no
//!   partition at all. No entry of a delete names more than [`PAGE_PIDS`]
//!   partitions;
//! - the planner creates no partition under a name whose row still points at
//!   a partition a queue or tenant delete is sweeping
//!   ([`Planner::check_name_free`]), and plans `QueueDelete` or `TenantPurge`
//!   only for what holds no partition ([`Planner::check_drops_are_empty`]);
//! - while a delete runs, this leader refuses pushes into its queue with a
//!   retry ([`Deleting`]), so the delete converges and no client is told
//!   "queued" for a message that is deleted a moment later.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::rsm::batcher::Reply;
use crate::rsm::effect::{Effect, GarbageScope, Pid};
use crate::rsm::facade::RsmError;
use crate::rsm::store::{HeedStore, Reads, Store, TypedReads};

use super::{Layered, Overlay, Planner, Refusal};

/// The most partitions one entry of a delete names: a page of
/// [`run_queue_delete`], and every chunk after it.
pub const PAGE_PIDS: usize = 4096;
/// The rows one `DeleteChunk` deletes (what the facade always sent).
pub const CHUNK_ROWS: u32 = 1_000;
/// The refusal of a `QueueDelete` or `TenantPurge` whose queue still holds a
/// partition: the delete removes the partitions first, then asks again.
pub const QUEUE_NOT_EMPTY: &str = "queue_not_empty";
/// The refusal of a push into a queue this leader is deleting.
pub const QUEUE_DELETING: &str = "queue_deleting";
/// The refusal of a partition created under a name a delete is still sweeping.
pub const PARTITION_DELETING: &str = "partition_deleting";

/// `QUEEN_QUEUE_DELETE_HOLD_MS`: how long after the last step of a queue
/// delete this leader still refuses pushes into that queue.
pub const HOLD_MS_DEFAULT: u64 = 30_000;
/// `QUEEN_QUEUE_DELETE_EXTRA_PAGES`: how many pages a delete may take beyond
/// the partitions it counted when it began, before it answers that the queue
/// is still being written.
pub const EXTRA_PAGES_DEFAULT: u64 = 8;

/// The queues this leader is deleting, so a push into one is refused with a
/// retry ([`QUEUE_DELETING`]) instead of being answered `queued` for a
/// message the delete takes a moment later — or making the delete chase new
/// partitions for ever.
///
/// Leader-local and best effort: marked by the planner when it plans a step of
/// a delete, cleared by the `QueueDelete` that ends it, and dropped on its own
/// [`Deleting::hold_us`] after the last step (a delete whose request went
/// away). A new leader starts empty; the names stay right without it
/// ([`Planner::check_name_free`], [`Planner::check_drops_are_empty`]).
/// The check is on every push: an atomic count first, the lock and one map
/// lookup only while a delete runs.
#[derive(Debug)]
pub struct Deleting {
    count: AtomicUsize,
    hold_us: i64,
    /// `(tenant, queue) → the planner's stamp until which pushes are refused`.
    marks: Mutex<HashMap<(String, String), i64>>,
    /// The planner's stamp from which a push drops the marks past their hold
    /// ([`Deleting::holds`]): never later than the earliest one's end.
    sweep_at: AtomicI64,
}

/// The least time between two sweeps of the marks past their hold: however
/// many deletes run, a push walks the marks at most this often.
const SWEEP_EVERY_US: i64 = 1_000_000;

impl Default for Deleting {
    fn default() -> Self {
        Deleting::new(HOLD_MS_DEFAULT)
    }
}

impl Deleting {
    pub fn new(hold_ms: u64) -> Deleting {
        Deleting {
            count: AtomicUsize::new(0),
            hold_us: (hold_ms.min(i64::MAX as u64 / 1_000) as i64).saturating_mul(1_000),
            marks: Mutex::new(HashMap::new()),
            sweep_at: AtomicI64::new(i64::MAX),
        }
    }

    fn marks(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), i64>> {
        // A panic under this lock leaves a plain map behind: still usable.
        self.marks.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A step of the delete of `tenant/queue` was planned at `now_us`.
    pub(crate) fn mark(&self, tenant: &str, queue: &str, now_us: i64) {
        let until = now_us.saturating_add(self.hold_us);
        let mut m = self.marks();
        m.insert((tenant.to_string(), queue.to_string()), until);
        self.count.store(m.len(), Ordering::Release);
        // Under the lock, like every other write of it.
        self.sweep_at.fetch_min(until, Ordering::Relaxed);
    }

    /// The delete of `tenant/queue` ended (`queue: None`: every queue of the
    /// tenant, its purge).
    pub(crate) fn clear(&self, tenant: &str, queue: Option<&str>) {
        if self.count.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut m = self.marks();
        m.retain(|(t, q), _| !(t == tenant && queue.is_none_or(|x| x == q)));
        self.count.store(m.len(), Ordering::Release);
    }

    /// Whether a push into `tenant/queue` planned at `now_us` is refused.
    pub(crate) fn holds(&self, tenant: &str, queue: &str, now_us: i64) -> bool {
        if self.count.load(Ordering::Acquire) == 0 {
            return false;
        }
        let mut m = self.marks();
        // The marks past their hold go at a push to ANY queue, not only to
        // their own: one left by a delete nobody ended (its request went away
        // on a node that forwards its commands) would otherwise keep every
        // push of this leader on this lock for as long as it leads. A walk of
        // the marks only once the earliest has ended, and at most every
        // [`SWEEP_EVERY_US`]: thousands of deletes at once cost a push one
        // lookup, not a walk.
        if now_us >= self.sweep_at.load(Ordering::Relaxed) {
            m.retain(|_, until| *until > now_us);
            let earliest = m.values().copied().min().unwrap_or(i64::MAX);
            self.sweep_at.store(
                earliest.max(now_us.saturating_add(SWEEP_EVERY_US)),
                Ordering::Relaxed,
            );
            self.count.store(m.len(), Ordering::Release);
        }
        // A mark past its hold that no sweep has taken yet holds nothing.
        m.get(&(tenant.to_string(), queue.to_string()))
            .is_some_and(|until| *until > now_us)
    }
}

impl<'a, R: Reads + ?Sized> Planner<'a, R> {
    /// D2: a partition about to be CREATED under `tenant/queue/partition`
    /// ([`Planner::pid_of`] found no live one). Refused with a retry while the
    /// name's row still points at a partition a queue or tenant delete is
    /// sweeping — committed garbage, or garbage an entry in flight makes: that
    /// partition's last chunk deletes the name row whichever pid it points at
    /// by then, and a partition created now would lose its name to it (the
    /// next push would make a third one). A group delete's garbage does not
    /// count: there the partition lives on. Read only on the create path.
    pub(crate) fn check_name_free(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
        partition: &str,
    ) -> Result<(), Refusal> {
        let mut held: Vec<Pid> = Vec::with_capacity(2);
        if let Layered::Found(pid) = ov.pid_lookup(tenant, queue, partition) {
            held.push(pid);
        }
        // The committed row too, even under an overlay that masks it: a
        // delete in flight that sweeps the names still leaves its pids'
        // chunks to come.
        if let Some(pid) = self
            .reads()
            .pid_of(tenant, queue, partition)
            .map_err(super::store_err)?
        {
            if !held.contains(&pid) {
                held.push(pid);
            }
        }
        for pid in held {
            // Not a footprint key: what makes a pid garbage is a delete's
            // command, which the footprint scheduler plans on its own (S3).
            let sweeping = ov.gone_keeps_name(pid)
                || self
                    .quietly(|| self.reads().garbage(pid))
                    .map_err(super::store_err)?
                    .is_some_and(|g| !matches!(g.scope, GarbageScope::Group { .. }));
            if sweeping {
                return Err(Refusal::retry(
                    PARTITION_DELETING,
                    format!(
                        "partition {partition} of {queue} is still being deleted: \
                         push again in a moment"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// [`Planner::pid_of`] for a caller that creates the partition when there
    /// is none: `None` only when the name is free ([`Planner::check_name_free`]).
    pub(crate) fn pid_or_free_name(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: &str,
        partition: &str,
    ) -> Result<Option<Pid>, Refusal> {
        match self.pid_of(ov, tenant, queue, partition)? {
            Some(pid) => Ok(Some(pid)),
            None => {
                self.check_name_free(ov, tenant, queue, partition)?;
                Ok(None)
            }
        }
    }

    /// D4: a push into a queue this leader is deleting is refused with a
    /// retry.
    pub(crate) fn check_not_deleting(&self, tenant: &str, queue: &str) -> Result<(), Refusal> {
        if self.cfg.deleting.holds(tenant, queue, self.now_us) {
            return Err(Refusal::retry(
                QUEUE_DELETING,
                format!("queue {queue} is being deleted: push again once its delete has finished"),
            ));
        }
        Ok(())
    }

    /// D3: `QueueDelete` and `TenantPurge` sweep the name indexes of what they
    /// drop, so they are planned only when it holds no partition at all —
    /// committed (live or still being swept) or created in flight. Otherwise
    /// refused with a retry: the delete removes the partitions first
    /// ([`run_queue_delete`]). An entry of that shape written by an older
    /// leader still applies as it always did; a 2.12 leader does not plan one.
    pub(crate) fn check_drops_are_empty(
        &self,
        ov: &Overlay,
        effects: &[Effect],
    ) -> Result<(), Refusal> {
        for e in effects {
            let (tenant, queue) = match e {
                Effect::QueueDelete { tenant, queue } => (tenant, Some(queue.as_str())),
                Effect::TenantPurge { tenant } => (tenant, None),
                _ => continue,
            };
            if let Some(q) = self.holds_partitions(ov, tenant, queue)? {
                return Err(Refusal::retry(
                    QUEUE_NOT_EMPTY,
                    format!(
                        "queue {q} still has partitions: a delete removes them before the queue"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The first queue of `tenant` (only `queue`, when named) that holds a
    /// partition in the merged view.
    fn holds_partitions(
        &self,
        ov: &Overlay,
        tenant: &str,
        queue: Option<&str>,
    ) -> Result<Option<String>, Refusal> {
        if let Some((_, c)) = ov
            .created_parts()
            .into_iter()
            .find(|(_, c)| c.tenant == tenant && queue.is_none_or(|q| c.queue == q))
        {
            return Ok(Some(c.queue.clone()));
        }
        let mut queues: Vec<String> = Vec::new();
        match queue {
            Some(q) => queues.push(q.to_string()),
            None => {
                self.reads()
                    .scan_queues(tenant, usize::MAX, &mut |name, _| {
                        queues.push(name.to_string());
                        true
                    })
                    .map_err(super::store_err)?;
            }
        }
        for q in queues {
            let mut any = false;
            self.reads()
                .scan_queue_partitions(tenant, &q, None, 1, &mut |_| {
                    any = true;
                    false
                })
                .map_err(super::store_err)?;
            if any {
                return Ok(Some(q));
            }
        }
        Ok(None)
    }

    /// A page's `GarbageAdd` names the partitions its runner read as live. A
    /// second runner of the same delete (a `DELETE` sent again, to another
    /// node, while the first still runs) may have made some of them garbage
    /// since, and apply would then take their share out of every group's
    /// `pending` gauge a second time, and start their sweep again. The leader
    /// drops them here, where the answer is exact (committed garbage, or
    /// garbage an entry in flight makes); a `GarbageAdd` left with none goes.
    /// A group delete's garbage does not count: the wider delete replaces it.
    pub(crate) fn drop_pids_already_swept(
        &self,
        ov: &Overlay,
        effects: &mut Vec<Effect>,
    ) -> Result<(), Refusal> {
        let wide = |s: &GarbageScope| !matches!(s, GarbageScope::Group { .. });
        let mut failed = None;
        for e in effects.iter_mut() {
            let Effect::GarbageAdd { pids, scope, .. } = e else {
                continue;
            };
            if !wide(scope) {
                continue;
            }
            pids.retain(|pid| {
                if failed.is_some() || ov.gone_keeps_name(*pid) {
                    return failed.is_some();
                }
                // Not a footprint key, as in `check_name_free`.
                match self.quietly(|| self.reads().garbage(*pid)) {
                    Ok(g) => !g.is_some_and(|g| wide(&g.scope)),
                    Err(e) => {
                        failed = Some(e);
                        true
                    }
                }
            });
        }
        if let Some(e) = failed {
            return Err(super::store_err(e));
        }
        effects.retain(
            |e| !matches!(e, Effect::GarbageAdd { pids, scope, .. } if pids.is_empty() && wide(scope)),
        );
        Ok(())
    }

    /// D4's marks, for a command planned: a step of a queue delete (a page's
    /// `GarbageAdd`, a chunk) marks its queue while the queue row is there; the
    /// `QueueDelete` or `TenantPurge` that ends it clears it.
    pub(crate) fn note_delete_steps(
        &self,
        ov: &Overlay,
        effects: &[Effect],
    ) -> Result<(), Refusal> {
        for e in effects {
            match e {
                Effect::GarbageAdd {
                    pids,
                    scope: GarbageScope::Queue,
                    ..
                }
                | Effect::DeleteChunk {
                    pids,
                    scope: GarbageScope::Queue,
                    ..
                } => {
                    let Some(first) = pids.first() else {
                        continue;
                    };
                    if let Some((tenant, queue)) = self.partition_names(ov, *first)? {
                        if self.queue_cfg(ov, &tenant, &queue)?.is_some() {
                            self.cfg.deleting.mark(&tenant, &queue, self.now_us);
                        }
                    }
                }
                Effect::QueueDelete { tenant, queue } => {
                    self.cfg.deleting.clear(tenant, Some(queue))
                }
                Effect::TenantPurge { tenant } => self.cfg.deleting.clear(tenant, None),
                // No step of one queue's delete.
                Effect::GarbageAdd {
                    scope: GarbageScope::Tenant | GarbageScope::Group { .. },
                    ..
                }
                | Effect::DeleteChunk {
                    scope: GarbageScope::Tenant | GarbageScope::Group { .. },
                    ..
                }
                | Effect::Noop
                | Effect::QueueUpsert { .. }
                | Effect::GroupUpsert { .. }
                | Effect::GroupDelete { .. }
                | Effect::PartitionCreate { .. }
                | Effect::PartitionDelete { .. }
                | Effect::Append { .. }
                | Effect::CursorSet { .. }
                | Effect::CursorDelete { .. }
                | Effect::DlqInsert { .. }
                | Effect::DlqDelete { .. }
                | Effect::Watermark { .. }
                | Effect::KvPut { .. }
                | Effect::KvDelete { .. }
                | Effect::TimerUpsert { .. }
                | Effect::TimerDelete { .. }
                | Effect::TimerBackoff { .. }
                | Effect::StreamsQueryUpsert { .. }
                | Effect::StreamsStatePut { .. }
                | Effect::StreamsStateDelete { .. }
                | Effect::TraceAppend { .. }
                | Effect::TraceExpire { .. }
                | Effect::FlagSet { .. }
                | Effect::QuotaSet { .. }
                | Effect::EphemeralConfigSet { .. }
                | Effect::EphemeralConfigDelete { .. }
                | Effect::RequestIdsExpire { .. }
                | Effect::ClusterVersionSet { .. }
                | Effect::MembershipNote { .. }
                | Effect::TraceRecord { .. }
                | Effect::TraceTrim { .. }
                | Effect::ImportRows { .. }
                | Effect::CountersRaise { .. }
                | Effect::MoveUnindex { .. }
                | Effect::MoveDrop { .. } => {}
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The delete itself, as the receiver runs it
// ---------------------------------------------------------------------------

/// What a delete needs from the node that runs it: committed state, and a way
/// to submit one command (a fresh request id each: a repeated id is answered
/// as the first command, not run). The facade runs it on the leader in the
/// background, or in the request on a node that forwards; the tests run it
/// over the planner and apply directly.
#[async_trait::async_trait]
pub trait DeleteSteps: Send + Sync {
    fn store(&self) -> Arc<HeedStore>;
    async fn submit(&self, effects: Vec<Effect>) -> Result<Reply, RsmError>;
}

/// How a queue delete ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeleteEnd {
    /// There was no such queue.
    NotFound,
    /// The queue and every partition it had are gone.
    Deleted { partitions: u64 },
    /// New partitions kept appearing past the bound
    /// (`QUEEN_QUEUE_DELETE_EXTRA_PAGES`): the queue is still being written.
    StillWritten { left: u64 },
}

/// What a running delete has left, for an answer given before it ends.
#[derive(Debug, Default)]
pub struct Progress {
    pub left: AtomicU64,
}

/// A delete's answer from the batcher, as an error where it is one. A refusal
/// keeps its code: the caller tells [`QUEUE_NOT_EMPTY`] from the rest.
fn reply_result(reply: Reply) -> Result<Result<(), Refusal>, RsmError> {
    match reply {
        Reply::Done { .. } => Ok(Ok(())),
        Reply::Refused(r) if r.code == crate::rsm::link::STANDBY_CODE => Err(RsmError::Standby),
        Reply::Refused(r) if r.code == QUEUE_NOT_EMPTY => Ok(Err(r)),
        Reply::Refused(r) if r.retryable => Err(RsmError::Retry { leader_hint: None }),
        Reply::Refused(r) => Err(RsmError::Rejected {
            code: r.code,
            message: r.message,
        }),
        Reply::Retry { hint } => Err(RsmError::Retry {
            leader_hint: hint.map(|h| h.to_string()),
        }),
    }
}

async fn read<T: Send + 'static>(
    steps: &dyn DeleteSteps,
    f: impl FnOnce(&dyn TypedReadsDyn) -> crate::rsm::store::Result<T> + Send + 'static,
) -> Result<T, RsmError> {
    let store = steps.store();
    tokio::task::spawn_blocking(move || store.read(|r| f(r)))
        .await
        .map_err(|e| RsmError::Internal(format!("delete read: {e}")))?
        .map_err(|e| RsmError::Internal(format!("delete read: {e}")))
}

/// The reads a delete makes, as one object-safe view of the store.
trait TypedReadsDyn {
    fn queues(&self, tenant: &str) -> crate::rsm::store::Result<Vec<String>>;
    fn queue_exists(&self, tenant: &str, queue: &str) -> crate::rsm::store::Result<bool>;
    fn count_partitions(&self, tenant: &str, queue: &str) -> crate::rsm::store::Result<u64>;
    /// The first `limit` partitions of the queue, each with whether a queue
    /// or tenant delete is sweeping it already.
    fn first_partitions(
        &self,
        tenant: &str,
        queue: &str,
        limit: usize,
    ) -> crate::rsm::store::Result<Vec<(Pid, bool)>>;
    /// Which of `pids` are still garbage.
    fn still_garbage(&self, pids: &[Pid]) -> crate::rsm::store::Result<Vec<Pid>>;
}

impl<T: TypedReads + ?Sized> TypedReadsDyn for T {
    fn queues(&self, tenant: &str) -> crate::rsm::store::Result<Vec<String>> {
        let mut queues = Vec::new();
        self.scan_queues(tenant, usize::MAX, &mut |q, _| {
            queues.push(q.to_string());
            true
        })?;
        Ok(queues)
    }

    fn queue_exists(&self, tenant: &str, queue: &str) -> crate::rsm::store::Result<bool> {
        Ok(self.queue(tenant, queue)?.is_some())
    }

    fn count_partitions(&self, tenant: &str, queue: &str) -> crate::rsm::store::Result<u64> {
        let mut n = 0u64;
        self.scan_queue_partitions(tenant, queue, None, usize::MAX, &mut |_| {
            n += 1;
            true
        })?;
        Ok(n)
    }

    fn first_partitions(
        &self,
        tenant: &str,
        queue: &str,
        limit: usize,
    ) -> crate::rsm::store::Result<Vec<(Pid, bool)>> {
        let mut pids = Vec::with_capacity(limit.min(PAGE_PIDS));
        self.scan_queue_partitions(tenant, queue, None, limit, &mut |pid| {
            pids.push(pid);
            true
        })?;
        let mut out = Vec::with_capacity(pids.len());
        for pid in pids {
            let swept = self
                .garbage(pid)?
                .is_some_and(|g| !matches!(g.scope, GarbageScope::Group { .. }));
            out.push((pid, swept));
        }
        Ok(out)
    }

    fn still_garbage(&self, pids: &[Pid]) -> crate::rsm::store::Result<Vec<Pid>> {
        let mut out = Vec::new();
        for pid in pids {
            if self.is_garbage(*pid)? {
                out.push(*pid);
            }
        }
        Ok(out)
    }
}

fn wall_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Chunk `pids` (at most [`PAGE_PIDS`]) until none of them is garbage. The
/// resume point is in each garbage row, so a chunk after a retry or a leader
/// change starts where the last one stopped.
pub async fn finish_chunks(
    steps: &dyn DeleteSteps,
    pids: &[Pid],
    scope: GarbageScope,
) -> Result<(), RsmError> {
    if pids.is_empty() {
        return Ok(());
    }
    loop {
        let check = pids.to_vec();
        let pending = read(steps, move |r| r.still_garbage(&check)).await?;
        if pending.is_empty() {
            return Ok(());
        }
        let chunk = vec![Effect::DeleteChunk {
            pids: pending,
            scope: scope.clone(),
            resume: Vec::new(),
            limit: CHUNK_ROWS,
        }];
        // Only a drop is refused as not empty; a chunk never is.
        if reply_result(steps.submit(chunk).await?)?.is_err() {
            return Err(RsmError::Retry { leader_hint: None });
        }
    }
}

/// D1: delete `tenant/queue`, the partitions first and the name last.
///
/// While the queue has partitions: the first [`PAGE_PIDS`] of them in one
/// entry — `GarbageAdd` for those no delete is sweeping yet and a first
/// `DeleteChunk` for all — then chunks until they are gone, and the next page.
/// A queue of three partitions is two entries: the page and the
/// `QueueDelete`. Each page is finished before the next is read, so the read
/// of the next starts at the head of an index that only shrinks.
///
/// A queue that gets new partitions while it is deleted (the push hold is
/// best effort) is chased for `extra_pages` pages beyond the ones it had when
/// the delete began; then the answer is [`DeleteEnd::StillWritten`].
pub async fn run_queue_delete(
    steps: &dyn DeleteSteps,
    tenant: &str,
    queue: &str,
    extra_pages: u64,
    progress: &Progress,
) -> Result<DeleteEnd, RsmError> {
    let (t, q) = (tenant.to_string(), queue.to_string());
    let (exists, total) = read(steps, move |r| {
        Ok((r.queue_exists(&t, &q)?, r.count_partitions(&t, &q)?))
    })
    .await?;
    if !exists {
        return Ok(DeleteEnd::NotFound);
    }
    progress.left.store(total, Ordering::Relaxed);
    let mut pages_left = total.div_ceil(PAGE_PIDS as u64) + extra_pages;
    let mut deleted = 0u64;
    loop {
        let (t, q) = (tenant.to_string(), queue.to_string());
        let page = read(steps, move |r| r.first_partitions(&t, &q, PAGE_PIDS)).await?;
        if page.is_empty() {
            let end = vec![Effect::QueueDelete {
                tenant: tenant.to_string(),
                queue: queue.to_string(),
            }];
            match reply_result(steps.submit(end).await?)? {
                Ok(()) => {
                    progress.left.store(0, Ordering::Relaxed);
                    return Ok(DeleteEnd::Deleted {
                        partitions: deleted,
                    });
                }
                // A partition created in flight, or committed since the read.
                Err(_) if pages_left > 0 => {
                    pages_left -= 1;
                    continue;
                }
                Err(_) => return Ok(DeleteEnd::StillWritten { left: 1 }),
            }
        }
        if pages_left == 0 {
            let (t, q) = (tenant.to_string(), queue.to_string());
            let left = read(steps, move |r| r.count_partitions(&t, &q)).await?;
            return Ok(DeleteEnd::StillWritten { left });
        }
        pages_left -= 1;
        let all: Vec<Pid> = page.iter().map(|(pid, _)| *pid).collect();
        let fresh: Vec<Pid> = page
            .iter()
            .filter(|(_, swept)| !swept)
            .map(|(pid, _)| *pid)
            .collect();
        if !fresh.is_empty() {
            let effects = vec![
                Effect::GarbageAdd {
                    pids: fresh,
                    scope: GarbageScope::Queue,
                    deleted_at_us: wall_us(),
                },
                Effect::DeleteChunk {
                    pids: all.clone(),
                    scope: GarbageScope::Queue,
                    resume: Vec::new(),
                    limit: CHUNK_ROWS,
                },
            ];
            if reply_result(steps.submit(effects).await?)?.is_err() {
                return Err(RsmError::Retry { leader_hint: None });
            }
        }
        finish_chunks(steps, &all, GarbageScope::Queue).await?;
        deleted += all.len() as u64;
        let left = progress.left.load(Ordering::Relaxed);
        progress
            .left
            .store(left.saturating_sub(all.len() as u64), Ordering::Relaxed);
    }
}

/// D6: purge `tenant`. Its queues are deleted one by one through
/// [`run_queue_delete`], then `TenantPurge` drops what has no partition
/// (KV, timers, quotas, the names). A queue that appears meanwhile is
/// deleted too, for at most `extra_pages` more rounds. Answers the number of
/// partitions deleted, or `None` when the tenant is still being written.
pub async fn run_tenant_purge(
    steps: &dyn DeleteSteps,
    tenant: &str,
    extra_pages: u64,
) -> Result<Option<u64>, RsmError> {
    let mut deleted = 0u64;
    let mut rounds = extra_pages.max(1);
    loop {
        let t = tenant.to_string();
        let queues = read(steps, move |r| r.queues(&t)).await?;
        for q in &queues {
            let progress = Progress::default();
            match run_queue_delete(steps, tenant, q, extra_pages, &progress).await? {
                DeleteEnd::Deleted { partitions } => deleted += partitions,
                DeleteEnd::NotFound => {}
                DeleteEnd::StillWritten { .. } => return Ok(None),
            }
        }
        let purge = vec![Effect::TenantPurge {
            tenant: tenant.to_string(),
        }];
        match reply_result(steps.submit(purge).await?)? {
            Ok(()) => return Ok(Some(deleted)),
            Err(_) if rounds > 0 => rounds -= 1,
            Err(_) => return Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Deleting;
    use std::sync::atomic::Ordering;

    /// A mark nobody clears (a delete whose request went away on a node that
    /// forwards its commands) is dropped once its hold has passed, by the
    /// next push to any queue: the count every push reads first goes back to
    /// zero, so pushes stop taking the lock.
    #[test]
    fn a_mark_past_its_hold_is_dropped_by_the_next_push_to_any_queue() {
        let d = Deleting::new(1_000);
        d.mark("t", "a", 0);
        d.mark("t", "b", 500_000);
        assert!(d.holds("t", "a", 999_999), "inside its hold");
        assert!(!d.holds("t2", "a", 999_999), "another tenant's queue");
        assert_eq!(d.count.load(Ordering::Acquire), 2);
        // 1.2 s: a's hold has passed, b's has not. A push to a third queue.
        assert!(!d.holds("t", "other", 1_200_000));
        assert_eq!(d.count.load(Ordering::Acquire), 1, "a's mark is gone");
        assert!(d.holds("t", "b", 1_200_000));
        assert!(!d.holds("t", "a", 1_200_000));
        // 2 s: b's hold has passed too. It holds nothing, swept or not (the
        // marks are walked at most once a second).
        assert!(!d.holds("t", "b", 2_000_000));
        assert!(!d.holds("t", "other", 2_300_000));
        assert_eq!(d.count.load(Ordering::Acquire), 0, "no mark is left");
        // A new delete after that is seen, and swept in its turn.
        d.mark("t", "c", 3_000_000);
        assert!(d.holds("t", "c", 3_999_999));
        assert!(!d.holds("t", "other", 4_000_000));
        assert_eq!(d.count.load(Ordering::Acquire), 0, "c's mark is gone");
    }

    /// Many deletes at once: a push looks its own queue up and walks the
    /// marks at most once a second, whatever their number.
    #[test]
    fn a_push_walks_the_marks_at_most_once_a_second() {
        let d = Deleting::new(1_000);
        for i in 0..1_000 {
            d.mark("t", &format!("q{i}"), i);
        }
        // The first mark's hold ends at 1 s: that push walks them (q0 goes).
        assert!(!d.holds("t", "other", 1_000_000));
        assert_eq!(d.count.load(Ordering::Acquire), 999);
        let next = d.sweep_at.load(Ordering::Relaxed);
        assert_eq!(next, 2_000_000, "not before a second has passed");
        // Until then a push drops nothing, and an ended mark holds nothing.
        assert!(!d.holds("t", "q5", 1_000_500));
        assert!(d.holds("t", "q999", 1_000_500));
        assert_eq!(d.count.load(Ordering::Acquire), 999, "no walk in between");
        assert!(!d.holds("t", "other", 2_000_000));
        assert_eq!(d.count.load(Ordering::Acquire), 0);
    }
}
