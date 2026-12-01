//! The receiver's side of a queue delete (2.12, `planner/deleting.rs` holds
//! the protocol): one delete per queue name on this node, a second `DELETE`
//! joins it, and on the leader it goes on in the background after the request
//! that started it has had its answer.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::sync::watch;

use super::{ApiOut, RaftFacade, ReqCtx, RsmError};
use crate::rsm::batcher::{Command, CommandTx, Reply};
use crate::rsm::effect::Effect;
use crate::rsm::planner::deleting::{self, DeleteEnd, DeleteSteps, Progress};
use crate::rsm::planner::EffectsCommand;
use crate::rsm::replicator::Replicator;
use crate::rsm::store::HeedStore;

/// How long one command of a background delete may wait for its answer.
const STEP_DEADLINE: Duration = Duration::from_secs(30);
/// What a waiting request keeps of its deadline to write its answer.
const ANSWER_MARGIN: Duration = Duration::from_millis(100);

/// `QUEEN_QUEUE_DELETE_EXTRA_PAGES` ([`deleting::EXTRA_PAGES_DEFAULT`]).
pub(in crate::rsm::facade) fn extra_pages() -> u64 {
    std::env::var("QUEEN_QUEUE_DELETE_EXTRA_PAGES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(deleting::EXTRA_PAGES_DEFAULT)
}

type Outcome = Option<Result<DeleteEnd, RsmError>>;

/// One delete running on this node.
struct Job {
    progress: Progress,
    done: watch::Sender<Outcome>,
}

/// The deletes running on this node, by `(tenant, queue)`.
#[derive(Default)]
pub(in crate::rsm::facade) struct DeleteJobs {
    jobs: Mutex<HashMap<(String, String), Arc<Job>>>,
    background: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl DeleteJobs {
    fn jobs(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), Arc<Job>>> {
        self.jobs.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The running delete of `key`, or a new one (`true`).
    fn join_or_start(&self, key: &(String, String)) -> (Arc<Job>, bool) {
        let mut jobs = self.jobs();
        if let Some(j) = jobs.get(key) {
            return (j.clone(), false);
        }
        let (done, _) = watch::channel(None);
        let job = Arc::new(Job {
            progress: Progress::default(),
            done,
        });
        jobs.insert(key.clone(), job.clone());
        (job, true)
    }

    fn end(&self, key: &(String, String), job: &Arc<Job>, outcome: Result<DeleteEnd, RsmError>) {
        {
            let mut jobs = self.jobs();
            if jobs.get(key).is_some_and(|j| Arc::ptr_eq(j, job)) {
                jobs.remove(key);
            }
        }
        job.done.send_replace(Some(outcome));
    }

    /// Stop every background delete (the facade's shutdown): they hold the
    /// batcher's channel and the store. A stopped delete leaves its queue
    /// with fewer partitions; `DELETE` again finishes it.
    pub(in crate::rsm::facade) async fn stop_all(&self) {
        let handles: Vec<_> =
            std::mem::take(&mut *self.background.lock().unwrap_or_else(|p| p.into_inner()));
        for h in handles {
            h.abort();
            let _ = h.await;
        }
    }
}

/// Removes an in-request delete from the registry when its request goes away
/// before it ends (its joiners then answer that it is still running).
struct InlineGuard<'a> {
    jobs: &'a DeleteJobs,
    key: (String, String),
    job: Arc<Job>,
}

impl Drop for InlineGuard<'_> {
    fn drop(&mut self) {
        let mut jobs = self.jobs.jobs();
        if jobs
            .get(&self.key)
            .is_some_and(|j| Arc::ptr_eq(j, &self.job))
        {
            jobs.remove(&self.key);
        }
    }
}

/// The steps of a delete run on the leader, after its request may be gone:
/// the same path [`RaftFacade::submit`] takes there.
struct LeaderSteps {
    store: Arc<HeedStore>,
    engine: Arc<crate::rsm::consume::Engine>,
    cmd_tx: CommandTx,
    gate: Arc<crate::rsm::facade::gate::WriteGate>,
    tenant: String,
}

#[async_trait::async_trait]
impl DeleteSteps for LeaderSteps {
    fn store(&self) -> Arc<HeedStore> {
        self.store.clone()
    }

    async fn submit(&self, effects: Vec<Effect>) -> Result<Reply, RsmError> {
        let cmd = Command::Effects(EffectsCommand {
            request_id: crate::util::uuidv7_bytes(),
            tenant: self.tenant.clone(),
            effects,
        });
        self.gate
            .check(&self.engine, &cmd, crate::rsm::facade::gate::Origin::Local)?;
        crate::rsm::facade::intake::submit_here(
            &self.engine,
            || Some(self.cmd_tx.clone()),
            cmd,
            Instant::now() + STEP_DEADLINE,
            None,
        )
        .await
    }
}

/// The steps of a delete run inside its request: a node that forwards its
/// commands to the leader, and a tenant purge.
pub(in crate::rsm::facade) struct RequestSteps<'a> {
    pub(in crate::rsm::facade) facade: &'a RaftFacade,
    pub(in crate::rsm::facade) ctx: ReqCtx,
}

#[async_trait::async_trait]
impl DeleteSteps for RequestSteps<'_> {
    fn store(&self) -> Arc<HeedStore> {
        self.facade.store.clone()
    }

    async fn submit(&self, effects: Vec<Effect>) -> Result<Reply, RsmError> {
        let ctx = super::next_command(&self.ctx);
        let cmd = Command::Effects(EffectsCommand {
            request_id: ctx.request_id,
            tenant: ctx.tenant.clone(),
            effects,
        });
        self.facade.submit(&ctx, cmd).await
    }
}

impl RaftFacade {
    /// How many queue deletes run on this node.
    #[cfg(test)]
    pub(crate) fn deletes_running(&self) -> usize {
        self.deletes.jobs().len()
    }

    /// What the running delete of `queue` has left, if one runs.
    #[cfg(test)]
    pub(crate) fn delete_left(&self, tenant: &str, queue: &str) -> Option<u64> {
        self.deletes
            .jobs()
            .get(&(tenant.to_string(), queue.to_string()))
            .map(|j| j.progress.left.load(Ordering::Relaxed))
    }

    /// `DELETE /api/v1/resources/queues/:queue` (D1, D5): the partitions
    /// first and the name last (`run_queue_delete`). `200 deleted` once
    /// everything is gone; `202 deleting` with what is left when the
    /// request's deadline comes first — on the leader the delete goes on, and
    /// a `DELETE` of the same queue joins it.
    pub(super) async fn api_delete_queue(
        &self,
        ctx: ReqCtx,
        queue: &str,
    ) -> Result<ApiOut, RsmError> {
        let key = (ctx.tenant.clone(), queue.to_string());
        let (job, started) = self.deletes.join_or_start(&key);
        let mut done = job.done.subscribe();
        let wait = ctx.deadline.remaining().saturating_sub(ANSWER_MARGIN);
        let background = !self.offload || self.repl.role().is_leader();
        let outcome: Outcome = if started && !background {
            // A node that forwards: the delete runs in this request, and stops
            // with it.
            let _guard = InlineGuard {
                jobs: &self.deletes,
                key: key.clone(),
                job: job.clone(),
            };
            let steps = RequestSteps {
                facade: self,
                ctx: ctx.clone(),
            };
            let run =
                deleting::run_queue_delete(&steps, &key.0, &key.1, extra_pages(), &job.progress);
            match tokio::time::timeout(wait, run).await {
                Ok(r) => {
                    self.deletes.end(&key, &job, r.clone());
                    Some(r)
                }
                Err(_) => None,
            }
        } else {
            if started {
                let steps = LeaderSteps {
                    store: self.store.clone(),
                    engine: self.engine.clone(),
                    cmd_tx: self.cmd_tx.clone(),
                    gate: self.gate.clone(),
                    tenant: key.0.clone(),
                };
                let jobs = self.deletes.clone();
                let (k, j) = (key.clone(), job.clone());
                let handle = tokio::spawn(async move {
                    let r =
                        deleting::run_queue_delete(&steps, &k.0, &k.1, extra_pages(), &j.progress)
                            .await;
                    jobs.end(&k, &j, r);
                });
                let mut bg = self
                    .deletes
                    .background
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                bg.retain(|h| !h.is_finished());
                bg.push(handle);
            }
            match tokio::time::timeout(wait, done.wait_for(Option::is_some)).await {
                Ok(Ok(v)) => v.clone(),
                // Its runner went away (a request on a forwarding node), or
                // the deadline came first.
                Ok(Err(_)) | Err(_) => None,
            }
        };
        match outcome {
            Some(Ok(DeleteEnd::NotFound)) => Ok(ApiOut::json(
                200,
                json!({"deleted":false,"existed":false,"queue":queue,"message":"Queue not found, nothing was deleted"}).to_string(),
            )),
            Some(Ok(DeleteEnd::Deleted { .. })) => Ok(ApiOut::json(
                200,
                json!({"deleted":true,"existed":true,"queue":queue}).to_string(),
            )),
            Some(Ok(DeleteEnd::StillWritten { left })) => Ok(ApiOut::json(
                503,
                json!({
                    "deleted": false,
                    "code": "queue_still_written",
                    "error": format!(
                        "{queue} kept getting new partitions while it was being deleted: stop writing to it and delete it again"
                    ),
                    "queue": queue,
                    "partitionsLeft": left,
                })
                .to_string(),
            )),
            Some(Err(e)) => Err(e),
            None => Ok(ApiOut::json(
                202,
                json!({
                    "deleted": false,
                    "deleting": true,
                    "queue": queue,
                    "partitionsLeft": job.progress.left.load(Ordering::Relaxed),
                })
                .to_string(),
            )),
        }
    }
}
