//! The consume loop.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use queen_protocol::{AckResult, AckStatus, Message};

use crate::error::{Error, Result};
use crate::queue::QueueBuilder;

/// Cooperative shutdown signal for a running consumer.
///
/// Cloneable and cheap; hand one copy to the consumer and keep another to stop
/// it. Workers check it between polls and between messages, so a stop takes
/// effect at most one in-flight handler later — never mid-message, which would
/// leave a claim in limbo.
#[derive(Clone, Default)]
pub struct Cancel(Arc<CancelInner>);

impl std::fmt::Debug for Cancel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cancel")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

#[derive(Default)]
struct CancelInner {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Cancel {
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask the consumer to wind down.
    pub fn cancel(&self) {
        self.0.flag.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.flag.load(Ordering::SeqCst)
    }

    /// Resolves once cancelled.
    pub async fn cancelled(&self) {
        loop {
            // Register BEFORE checking the flag. `notify_waiters` wakes only
            // futures that already exist, so check-then-register loses a
            // cancel() that lands between the two — a waiter parked for its
            // full timeout on a token that was already fired. Registered
            // first, a cancel after the check still wakes this future; the
            // loop re-checks because a `Notify` wake alone proves nothing.
            let notified = self.0.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// What a consumer did before it stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ConsumeSummary {
    pub processed: u64,
    pub acked: u64,
    pub nacked: u64,
    pub stopped_by: StopReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StopReason {
    /// Hit the configured message limit.
    Limit,
    /// Went quiet for longer than the idle timeout.
    Idle,
    /// A [`Cancel`] was triggered.
    Cancelled,
    /// Stopped on an error. `consume` and `consume_batch` return that error,
    /// not a summary, so no summary carries this reason; it is the `Default`.
    /// A dropped consume future returns nothing at all.
    #[default]
    Ended,
}

/// What `consume` and `consume_batch` answer, before any request, for a builder
/// with [`QueueBuilder::commit_on_delivery`].
const COMMIT_ON_DELIVERY_IN_CONSUME: &str =
    "commit_on_delivery is a pop option; consume always leases its messages";

struct Shared {
    supervision: Option<Arc<crate::supervision::ConsumerSupervision>>,
    processed: AtomicU64,
    acked: AtomicU64,
    nacked: AtomicU64,
    stop: AtomicBool,
    reason: std::sync::Mutex<StopReason>,
}

impl QueueBuilder {
    /// Consume one message at a time.
    ///
    /// The handler's error type only needs to be printable; a returned error
    /// nacks the message (when `auto_ack` is on, the default) and the reason is
    /// recorded on the DLQ row if that nack exhausts the retry budget. With
    /// `auto_ack(false)` the loop sends nothing: a failed message comes back
    /// when its lease expires.
    ///
    /// # A handler that panics
    ///
    /// A panic fails the message like a returned error: it is nacked with
    /// `handler panicked: <the panic's text>` as the reason, its retry budget
    /// and the DLQ apply, and the consumer goes on with the next message. So a
    /// message that always panics ends in the DLQ instead of stopping the
    /// consumer. The panic hook still prints the panic. A build with
    /// `panic = "abort"` exits, as on any panic.
    ///
    /// # Stopping
    ///
    /// A [`Cancel`] stops the consumer gracefully: each worker finishes and
    /// settles the message in hand, and the call returns its summary. Dropping
    /// the future (a timeout, the losing branch of a `select!`, an aborted
    /// parent task) stops it at once: its workers and their lease renewals are
    /// aborted where they are, and nothing more is sent. A message whose
    /// handler was running is not settled; it comes back when its lease
    /// expires, as after a crash.
    ///
    /// # Ordering after a nack
    ///
    /// A nack releases the failed message's *partition* and clamps that
    /// partition's cursor at it, so its later messages in the same claimed
    /// batch *will* be redelivered. The loop skips them rather than processing
    /// messages whose acks the broker would reject anyway. The other partitions
    /// of a multi-partition pop are still leased to this worker, so their
    /// messages are handled now, not after the lease expires.
    ///
    /// With `auto_ack(false)` nothing is nacked, and the loop abandons the rest
    /// of the batch after a failure: the handler's ack of a later message could
    /// otherwise commit the failed one.
    pub async fn consume<F, Fut, E>(&self, handler: F) -> Result<ConsumeSummary>
    where
        F: Fn(Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send,
        E: std::fmt::Display + Send,
    {
        let handler = Arc::new(handler);
        self.run(move |msgs, ctx| {
            let handler = Arc::clone(&handler);
            async move {
                let mut nacked_partitions = std::collections::HashSet::new();
                for msg in msgs {
                    if ctx.should_stop() {
                        break;
                    }
                    if nacked_partitions.contains(&msg.partition_id) {
                        continue;
                    }
                    let observation = ctx.shared.supervision.as_ref().map(|s| s.handler());
                    let outcome = call_handler(|| handler(msg.clone())).await;
                    if let Some(observation) = observation { observation.finish(outcome.is_ok()); }
                    let ok = ctx.settle(&msg, outcome).await;
                    ctx.bump_processed();
                    // See the ordering note above. `settle` has logged
                    // whether a nack was sent and whether it landed.
                    if !ok && !ctx.auto_ack() {
                        tracing::warn!(
                            transaction_id = %msg.transaction_id,
                            "handler failed; abandoning the rest of this batch (it will be redelivered)"
                        );
                        break;
                    }
                    if !ok {
                        tracing::warn!(
                            transaction_id = %msg.transaction_id,
                            partition_id = %msg.partition_id,
                            "handler failed; skipping the rest of its partition in this batch (it will be redelivered)"
                        );
                        nacked_partitions.insert(msg.partition_id.clone());
                    }
                    if ctx.limit_reached() {
                        break;
                    }
                }
            }
        })
        .await
    }

    /// Consume a whole claimed batch per call.
    ///
    /// One ack (or nack) covers the batch, which is a round-trip cheaper than
    /// per-message settling when the handler is naturally vectorised. A panic
    /// fails the batch like a returned error, and stopping works as for
    /// [`Self::consume`].
    pub async fn consume_batch<F, Fut, E>(&self, handler: F) -> Result<ConsumeSummary>
    where
        F: Fn(Vec<Message>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send,
        E: std::fmt::Display + Send,
    {
        let handler = Arc::new(handler);
        self.run(move |msgs, ctx| {
            let handler = Arc::clone(&handler);
            async move {
                let n = msgs.len() as u64;
                let observation = ctx.shared.supervision.as_ref().map(|s| s.handler());
                let outcome = call_handler(|| handler(msgs.clone())).await;
                if let Some(observation) = observation {
                    observation.finish(outcome.is_ok());
                }
                ctx.settle_batch(&msgs, outcome).await;
                ctx.bump_processed_by(n);
            }
        })
        .await
    }

    async fn run<F, Fut>(&self, process: F) -> Result<ConsumeSummary>
    where
        F: Fn(Vec<Message>, WorkerCtx) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = ()> + Send,
    {
        if self.commit_on_delivery {
            return Err(Error::Invalid(COMMIT_ON_DELIVERY_IN_CONSUME.into()));
        }
        if self.queue.is_none() && self.namespace.is_none() && self.task.is_none() {
            return Err(Error::Invalid(
                "consume needs a queue, or a namespace/task to discover one".into(),
            ));
        }

        let supervision = crate::supervision::ConsumerSupervision::new(self)?;
        let publisher = supervision.as_ref().map(|s| s.start());
        let shared = Arc::new(Shared {
            supervision,
            processed: AtomicU64::new(0),
            acked: AtomicU64::new(0),
            nacked: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            reason: std::sync::Mutex::new(StopReason::Ended),
        });

        // The workers live in a JoinSet, which aborts them when it is dropped:
        // dropping this future (a timeout, the losing branch of a `select!`, an
        // aborted parent task) stops them. A JoinHandle dropped on its own
        // would detach its task and leave it consuming.
        let mut workers = tokio::task::JoinSet::new();
        for id in 0..self.concurrency {
            let builder = self.clone();
            let shared = Arc::clone(&shared);
            let process = process.clone();
            let cancel = self.cancel.clone();
            // Taken before the task starts, so a worker aborted before its
            // first poll still counts itself out of the supervision report.
            let guard = shared.supervision.as_ref().map(|s| s.worker());
            workers.spawn(async move {
                let _guard = guard;
                worker(id, builder, shared, cancel, process).await
            });
        }

        let mut first_error = None;
        while let Some(joined) = workers.join_next().await {
            let failed = match joined {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => e,
                // A handler's panic is caught and settled as a failure, so
                // this is a panic in the loop itself. Stop the other workers
                // too, each after the message in hand, and report it now
                // rather than when they stop on their own.
                Err(e) => {
                    stop_with(&shared, StopReason::Ended);
                    Error::Network(format!("consumer task panicked: {e}"))
                }
            };
            first_error.get_or_insert(failed);
        }

        if let Some(publisher) = publisher {
            let _ = publisher.await;
        }

        if let Some(e) = first_error {
            return Err(e);
        }

        let stopped_by = *shared.reason.lock().unwrap();
        Ok(ConsumeSummary {
            processed: shared.processed.load(Ordering::Relaxed),
            acked: shared.acked.load(Ordering::Relaxed),
            nacked: shared.nacked.load(Ordering::Relaxed),
            stopped_by,
        })
    }
}

async fn worker<F, Fut>(
    id: usize,
    builder: QueueBuilder,
    shared: Arc<Shared>,
    cancel: Option<Cancel>,
    process: F,
) -> Result<()>
where
    F: Fn(Vec<Message>, WorkerCtx) -> Fut + Send,
    Fut: Future<Output = ()> + Send,
{
    let mut last_message = Instant::now();

    loop {
        if shared.stop.load(Ordering::SeqCst) {
            break;
        }
        if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
            stop_with(&shared, StopReason::Cancelled);
            break;
        }
        if let Some(limit) = builder.limit {
            if shared.processed.load(Ordering::SeqCst) >= limit {
                stop_with(&shared, StopReason::Limit);
                break;
            }
        }
        if let Some(idle) = builder.idle {
            if last_message.elapsed() >= idle {
                stop_with(&shared, StopReason::Idle);
                break;
            }
        }

        // Always a leased pop: consume settles messages itself, and a commit
        // at delivery would lose the batch on a handler crash. `run` refuses a
        // builder with commit_on_delivery before it gets here.
        let popped = match builder.pop_once(false).await {
            Ok(m) => m,
            Err(e) => {
                if e.is_terminal_refusal() {
                    // A suspended cluster or a gated feature never resolves;
                    // hot-looping on it helps nobody.
                    tracing::error!(worker = id, error = %e, "consumer stopping: terminal refusal");
                    stop_with(&shared, StopReason::Ended);
                    return Err(e);
                }
                if e.is_retryable() {
                    tracing::warn!(worker = id, error = %e, "poll failed; backing off");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                stop_with(&shared, StopReason::Ended);
                return Err(e);
            }
        };

        if popped.is_empty() {
            if !builder.wait {
                // Without long-polling an empty queue would spin the CPU. The
                // delay is the broker's advised pacing when this pop engaged
                // autopilot and the broker had an opinion — it knows the arrival
                // rate on this queue and this client does not — otherwise the
                // historical 100ms.
                tokio::time::sleep(crate::autopilot::empty_poll_delay(
                    popped.autopilot.as_ref(),
                ))
                .await;
            }
            continue;
        }

        let popped = popped.messages;

        last_message = Instant::now();

        // Keep the claim alive for as long as the handler runs. The guard ends
        // the renewal however this batch ends: after the handler, or with the
        // worker when it is aborted mid-handler. A bare JoinHandle would detach
        // the task, and the lease would be extended for the life of the process.
        let renewal = builder.renew_lease.and_then(|interval| {
            let lease = popped.first()?.lease_id.clone();
            if lease.is_empty() {
                return None;
            }
            let inner = Arc::clone(&builder.inner);
            Some(AbortOnDrop(tokio::spawn(renew(inner, lease, interval))))
        });

        let ctx = WorkerCtx {
            builder: builder.clone(),
            shared: Arc::clone(&shared),
            cancel: cancel.clone(),
        };
        process(popped, ctx).await;
        drop(renewal);
    }

    Ok(())
}

fn stop_with(shared: &Shared, reason: StopReason) {
    if !shared.stop.swap(true, Ordering::SeqCst) {
        *shared.reason.lock().unwrap() = reason;
    }
}

/// Aborts its task when dropped, so the task cannot outlive its owner.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Extend `lease` every `interval` until the task is aborted, or until the
/// broker says the lease is gone: every later extend would fail the same way.
async fn renew(inner: Arc<crate::inner::Inner>, lease: String, interval: Duration) {
    let path = format!("/api/v1/lease/{}/extend", crate::queue::urlencode(&lease));
    let opts = crate::http::Opts::route(crate::namespace_router::RouteHint::lease_id(&lease));
    loop {
        tokio::time::sleep(interval).await;
        let out: Result<Option<serde_json::Value>> = inner.http.post_empty(&path, &opts).await;
        match out {
            Ok(Some(answer)) if lease_gone(&answer) => {
                tracing::warn!(
                    lease_id = %lease,
                    "lease renewal refused: the lease is gone (expired, or released by an ack or \
                     nack), so its messages can be redelivered while the handler still runs"
                );
                return;
            }
            Ok(_) => {}
            Err(e) => tracing::error!(error = %e, "lease renewal failed"),
        }
    }
}

/// An extend answer that extended nothing. The broker answers HTTP 200 either
/// way: `{"success": false}` from a 2.x broker, `[{"success": false}]` from
/// the C++ one.
fn lease_gone(answer: &serde_json::Value) -> bool {
    let item = answer.as_array().and_then(|a| a.first()).unwrap_or(answer);
    item.get("success") == Some(&serde_json::Value::Bool(false))
}

/// Run one handler call with its panic caught: a panic comes back as the error
/// `handler panicked: <text>`, so the message is settled as failed and the
/// worker goes on. Uncaught, it would end the worker's task with the message
/// unsettled. Both the call that builds the future and each poll can panic.
async fn call_handler<Fut, E>(call: impl FnOnce() -> Fut) -> std::result::Result<(), String>
where
    Fut: Future<Output = std::result::Result<(), E>>,
    E: std::fmt::Display,
{
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::task::Poll;

    // AssertUnwindSafe: after a panic the handler's own state may be broken,
    // as after any panic. The next messages show it, and a handler that keeps
    // panicking sends its messages to the DLQ.
    let fut = match catch_unwind(AssertUnwindSafe(call)) {
        Ok(fut) => fut,
        Err(panic) => return Err(panicked(panic)),
    };
    let mut fut = std::pin::pin!(fut);
    let outcome =
        std::future::poll_fn(
            |cx| match catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(cx))) {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(out)) => Poll::Ready(Ok(out)),
                Err(panic) => Poll::Ready(Err(panic)),
            },
        )
        .await;
    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(panic) => Err(panicked(panic)),
    }
}

/// The nack reason for a caught panic.
fn panicked(panic: Box<dyn std::any::Any + Send>) -> String {
    let text = panic
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic that carried no text".into());
    format!("handler panicked: {text}")
}

/// Handed to the per-batch processor so it can settle messages and observe the
/// stop conditions without reaching back into the builder.
#[derive(Clone)]
pub struct WorkerCtx {
    builder: QueueBuilder,
    shared: Arc<Shared>,
    cancel: Option<Cancel>,
}

impl WorkerCtx {
    fn auto_ack(&self) -> bool {
        self.builder.auto_ack
    }

    fn should_stop(&self) -> bool {
        self.shared.stop.load(Ordering::SeqCst)
            || self.cancel.as_ref().is_some_and(|c| c.is_cancelled())
    }

    fn limit_reached(&self) -> bool {
        self.builder
            .limit
            .is_some_and(|l| self.shared.processed.load(Ordering::SeqCst) >= l)
    }

    fn bump_processed(&self) {
        self.shared.processed.fetch_add(1, Ordering::SeqCst);
    }

    fn bump_processed_by(&self, n: u64) {
        self.shared.processed.fetch_add(n, Ordering::SeqCst);
    }

    /// Ack or nack one message. Returns whether the handler succeeded.
    ///
    /// With `auto_ack(false)` nothing is sent: the handler settles its messages
    /// itself, and one whose handler failed comes back when its lease expires.
    ///
    /// The broker refuses an ack with HTTP 200 and `success: false` on the
    /// item, so the verdict is read and a refusal is logged. The counters still
    /// record what the loop decided, not what the broker confirmed.
    async fn settle<E: std::fmt::Display>(
        &self,
        msg: &Message,
        outcome: std::result::Result<(), E>,
    ) -> bool {
        let tx = &msg.transaction_id;
        if !self.builder.auto_ack {
            if let Err(err) = &outcome {
                tracing::warn!(
                    transaction_id = %tx,
                    reason = %err,
                    "handler failed; not nacked, since auto_ack is off"
                );
            }
            return outcome.is_ok();
        }
        match outcome {
            Ok(()) => {
                match self
                    .builder
                    .inner
                    .ack_one(msg, AckStatus::Completed, None)
                    .await
                {
                    Ok(r) if r.success => {}
                    Ok(r) => tracing::error!(
                        transaction_id = %tx,
                        error = refusal(&r),
                        "ack refused by the broker"
                    ),
                    Err(e) => tracing::error!(transaction_id = %tx, error = %e, "ack failed"),
                }
                self.shared.acked.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(err) => {
                let reason = err.to_string();
                match self
                    .builder
                    .inner
                    .ack_one(msg, AckStatus::Failed, Some(reason.clone()))
                    .await
                {
                    Ok(r) if r.success => {
                        tracing::warn!(transaction_id = %tx, reason, "message nacked")
                    }
                    Ok(r) => tracing::error!(
                        transaction_id = %tx,
                        reason,
                        error = refusal(&r),
                        "nack refused by the broker"
                    ),
                    Err(e) => {
                        tracing::error!(transaction_id = %tx, reason, error = %e, "nack failed")
                    }
                }
                self.shared.nacked.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Settle a whole batch with one request. The same rules as [`Self::settle`].
    async fn settle_batch<E: std::fmt::Display>(
        &self,
        msgs: &[Message],
        outcome: std::result::Result<(), E>,
    ) {
        if msgs.is_empty() {
            return;
        }
        if !self.builder.auto_ack {
            if let Err(err) = &outcome {
                tracing::warn!(
                    count = msgs.len(),
                    reason = %err,
                    "batch handler failed; not nacked, since auto_ack is off"
                );
            }
            return;
        }
        let (status, reason) = match outcome {
            Ok(()) => (AckStatus::Completed, None),
            Err(e) => (AckStatus::Failed, Some(e.to_string())),
        };
        let what = if status == AckStatus::Completed {
            "batch ack"
        } else {
            "batch nack"
        };
        match self.builder.inner.ack_batch(msgs, status, reason).await {
            Ok(results) => {
                let refused: Vec<&AckResult> = results.iter().filter(|r| !r.success).collect();
                if let Some(first) = refused.first() {
                    let (count, error) = (refused.len(), refusal(first));
                    tracing::error!(
                        count,
                        of = msgs.len(),
                        error,
                        "{what} refused by the broker"
                    );
                }
            }
            Err(e) => tracing::error!(count = msgs.len(), error = %e, "{what} failed"),
        }
        let n = msgs.len() as u64;
        if status == AckStatus::Completed {
            self.shared.acked.fetch_add(n, Ordering::Relaxed);
        } else {
            self.shared.nacked.fetch_add(n, Ordering::Relaxed);
        }
    }
}

/// The broker's reason for refusing an ack item.
fn refusal(r: &AckResult) -> &str {
    r.error.as_deref().unwrap_or("no reason given")
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use super::*;
    use crate::config::Config;
    use crate::Queen;

    /// A builder pointed at a port that refuses, giving up after one attempt.
    /// The tests below either never reach the network or expect the call that
    /// does to fail immediately.
    fn builder() -> QueueBuilder {
        Queen::connect(Config::new("http://127.0.0.1:1").retry_attempts(1))
            .expect("one http:// URL is a valid configuration")
            .queue("orders")
    }

    fn shared() -> Arc<Shared> {
        Arc::new(Shared {
            supervision: None,
            processed: AtomicU64::new(0),
            acked: AtomicU64::new(0),
            nacked: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            reason: std::sync::Mutex::new(StopReason::Ended),
        })
    }

    fn ctx(builder: QueueBuilder, shared: &Arc<Shared>, cancel: Option<Cancel>) -> WorkerCtx {
        WorkerCtx {
            builder,
            shared: Arc::clone(shared),
            cancel,
        }
    }

    fn message(transaction_id: &str) -> Message {
        Message {
            id: format!("m-{transaction_id}"),
            transaction_id: transaction_id.to_string(),
            trace_id: None,
            data: serde_json::json!({ "n": 1 }),
            producer_sub: None,
            headers: None,
            created_at: "2026-08-04T10:00:00Z".into(),
            partition_id: "p1".into(),
            partition: "Default".into(),
            lease_id: "L1".into(),
            consumer_group: "workers".into(),
            offset: None,
        }
    }

    /// Consume with a handler that does nothing, for the paths that stop before
    /// a message is ever delivered.
    async fn consume_noop(b: &QueueBuilder) -> Result<ConsumeSummary> {
        tokio::time::timeout(
            Duration::from_secs(10),
            b.consume(|_| async { Ok::<(), Infallible>(()) }),
        )
        .await
        .expect("consume never returned: a stop condition was not checked before polling")
    }

    #[tokio::test]
    async fn cancel_is_observable_from_a_clone() {
        let a = Cancel::new();
        let b = a.clone();
        assert!(!b.is_cancelled());
        a.cancel();
        assert!(b.is_cancelled());
        // and resolves immediately once already cancelled
        b.cancelled().await;
    }

    #[tokio::test]
    async fn cancelled_resolves_when_triggered_later() {
        let a = Cancel::new();
        let b = a.clone();
        let waiter = tokio::spawn(async move { b.cancelled().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        a.cancel();
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("cancelled() never resolved")
            .unwrap();
    }

    #[test]
    fn the_first_stop_reason_wins() {
        let shared = Shared {
            supervision: None,
            processed: AtomicU64::new(0),
            acked: AtomicU64::new(0),
            nacked: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            reason: std::sync::Mutex::new(StopReason::Ended),
        };
        stop_with(&shared, StopReason::Limit);
        stop_with(&shared, StopReason::Idle);
        assert_eq!(*shared.reason.lock().unwrap(), StopReason::Limit);
    }

    #[tokio::test]
    async fn cancelling_twice_is_harmless_and_shows_up_in_debug() {
        let c = Cancel::new();
        assert!(!c.is_cancelled());
        assert!(format!("{c:?}").contains("false"), "{c:?}");

        c.cancel();
        // A second cancel must not panic on the notifier or unset the flag:
        // shutdown paths routinely fire this from more than one place.
        c.cancel();
        assert!(c.is_cancelled());
        assert!(format!("{c:?}").contains("true"), "{c:?}");

        tokio::time::timeout(Duration::from_millis(500), c.cancelled())
            .await
            .expect("cancelled() must resolve at once when the flag is already set");
    }

    // These three stop conditions are checked at the top of the worker loop,
    // before the first poll. That is what makes them observable at all here:
    // the broker is unreachable, so a consumer that polled first would spend the
    // test backing off instead of returning.
    #[tokio::test]
    async fn a_cancelled_consumer_stops_before_it_polls() {
        let cancel = Cancel::new();
        cancel.cancel();
        let summary = consume_noop(&builder().concurrency(4).cancel(cancel))
            .await
            .expect("a consumer that was asked to stop did not fail, it stopped");
        assert_eq!(summary.stopped_by, StopReason::Cancelled);
        assert_eq!(summary.processed, 0, "nothing was ever delivered");
    }

    #[tokio::test]
    async fn a_limit_already_reached_stops_before_the_first_poll() {
        let summary = consume_noop(&builder().limit(0))
            .await
            .expect("limit(0) is a no-op consumer, not an error");
        assert_eq!(summary.stopped_by, StopReason::Limit);
        assert_eq!(summary.processed, 0);
    }

    #[tokio::test]
    async fn an_already_elapsed_idle_timeout_stops_before_the_first_poll() {
        let summary = consume_noop(&builder().idle(Duration::ZERO))
            .await
            .expect("an idle consumer stops, it does not fail");
        assert_eq!(summary.stopped_by, StopReason::Idle);
    }

    #[tokio::test]
    async fn consuming_without_addressing_is_refused_before_any_worker_starts() {
        let queen = Queen::connect(Config::new("http://127.0.0.1:1"))
            .expect("one http:// URL is a valid configuration");
        let err = queen
            .queue_opt(None)
            .consume(|_| async { Ok::<(), Infallible>(()) })
            .await
            .expect_err("a consumer with nothing to poll must say so");
        assert!(err.to_string().contains("queue"), "{err}");

        let err = queen
            .queue_opt(None)
            .consume_batch(|_| async { Ok::<(), Infallible>(()) })
            .await
            .expect_err("consume_batch has the same requirement");
        assert!(err.to_string().contains("queue"), "{err}");
    }

    // `limit` counts across all workers, not per worker — a promise the crate
    // docs make explicitly. A per-worker counter would let `concurrency(4)`
    // with `limit(10)` process forty messages.
    #[test]
    fn the_limit_is_shared_by_every_worker() {
        let shared = shared();
        let a = ctx(builder().limit(10), &shared, None);
        let b = ctx(builder().limit(10), &shared, None);

        for _ in 0..9 {
            a.bump_processed();
        }
        assert!(
            !b.limit_reached(),
            "9 of 10 processed, yet a worker already considers the limit reached"
        );

        b.bump_processed();
        assert!(
            a.limit_reached(),
            "the tenth message was counted by the other worker; both workers must stop"
        );
        assert_eq!(shared.processed.load(Ordering::SeqCst), 10);
    }

    // A batch is counted whole, so `consume_batch` can overshoot the limit —
    // but it must never *undershoot* it and keep polling forever.
    #[test]
    fn a_batch_counts_every_message_and_may_overshoot_the_limit() {
        let shared = shared();
        let c = ctx(builder().limit(5), &shared, None);
        c.bump_processed_by(7);
        assert_eq!(shared.processed.load(Ordering::SeqCst), 7);
        assert!(
            c.limit_reached(),
            "an overshooting batch still ends the run"
        );
    }

    #[test]
    fn a_worker_stops_on_either_the_shared_flag_or_its_cancel_token() {
        let shared = shared();
        let cancel = Cancel::new();
        let cancellable = ctx(builder(), &shared, Some(cancel.clone()));
        let plain = ctx(builder(), &shared, None);
        assert!(!cancellable.should_stop());
        assert!(!plain.should_stop());

        // The token is checked between messages too, not only between polls:
        // otherwise a cancel during a long batch would be ignored until the
        // whole claim had been processed.
        cancel.cancel();
        assert!(cancellable.should_stop());
        assert!(
            !plain.should_stop(),
            "one consumer's token must not stop a worker that was never given it"
        );

        stop_with(&shared, StopReason::Limit);
        assert!(
            plain.should_stop(),
            "one worker hitting the limit must stop the others mid-batch"
        );
    }

    #[tokio::test]
    async fn manual_ack_mode_reports_the_outcome_without_settling_anything() {
        let shared = shared();
        let c = ctx(builder().auto_ack(false), &shared, None);
        let msg = message("t1");

        assert!(c.settle(&msg, Ok::<(), Infallible>(())).await);
        assert!(!c.settle(&msg, Err("boom")).await);
        c.settle_batch(&[msg], Ok::<(), Infallible>(())).await;

        assert_eq!(
            (
                shared.acked.load(Ordering::Relaxed),
                shared.nacked.load(Ordering::Relaxed)
            ),
            (0, 0),
            "auto_ack(false) hands settling to the caller, so the summary must not claim acks the \
             client never sent"
        );
    }

    // The summary counts what the consumer *decided*, not what the broker
    // confirmed: a failed ack is logged and the loop carries on. Pinned so that
    // reading `acked` as "committed" stays a documented mistake rather than an
    // accident, and so that a handler that succeeded is never reported as
    // nacked just because its ack did not land.
    #[tokio::test]
    async fn an_ack_that_never_reached_the_broker_is_still_counted() {
        let shared = shared();
        let c = ctx(builder(), &shared, None);
        let msg = message("t1");

        assert!(
            c.settle(&msg, Ok::<(), Infallible>(())).await,
            "the handler succeeded; a failed ack must not turn that into a nack"
        );
        assert_eq!(shared.acked.load(Ordering::Relaxed), 1);
        assert_eq!(shared.nacked.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_handler_error_nacks_and_tells_the_loop_to_abandon_the_batch() {
        let shared = shared();
        let c = ctx(builder(), &shared, None);

        assert!(
            !c.settle(&message("t1"), Err("boom")).await,
            "settle must return false so the loop drops the rest of the claim: everything after a \
             nack is redelivered anyway"
        );
        assert_eq!(shared.nacked.load(Ordering::Relaxed), 1);
        assert_eq!(shared.acked.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_batch_settles_once_and_counts_every_message_in_it() {
        let shared = shared();
        let c = ctx(builder(), &shared, None);
        let msgs = vec![message("t1"), message("t2"), message("t3")];

        c.settle_batch(&msgs, Ok::<(), Infallible>(())).await;
        assert_eq!(
            shared.acked.load(Ordering::Relaxed),
            3,
            "one ack per message"
        );

        c.settle_batch(&msgs, Err("boom")).await;
        assert_eq!(
            shared.nacked.load(Ordering::Relaxed),
            3,
            "one handler error nacks the whole batch, not just the message that failed"
        );

        // An empty batch is not a settle: a pop that returned nothing would
        // otherwise ack a claim that does not exist.
        c.settle_batch(&[], Ok::<(), Infallible>(())).await;
        assert_eq!(shared.acked.load(Ordering::Relaxed), 3);
    }
}
