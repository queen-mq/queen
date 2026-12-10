#![doc = include_str!("../README.md")]
use std::time::Duration;

use laravel::queue::{Driver, Drivers, LEASE, QueueSizes, Reservation, ReservedJob};
use laravel::{Error, Result};
use queen_mq::{Message, SubscriptionMode, TimerStatus, TransactionBuilder, uuid::uuidv7_bytes};
use serde::{Deserialize, Serialize};

pub use queen_mq::{Config, Queen};

/// Register the Queen connection factory in Laravel's service registry.
pub fn register(drivers: &mut Drivers, client: Queen) {
    drivers.extend("queen", move |_, _| {
        let driver = QueenDriver::new(client.clone());
        async move { Ok(driver) }
    });
}

const GROUP: &str = "laravel-rust";
const TIMER_PREFIX: &str = "laravel-rust:";

#[derive(Clone)]
pub struct QueenDriver {
    client: Queen,
}

#[derive(Serialize, Deserialize)]
struct JobBody {
    payload: String,
    completed_attempts: u32,
}

pub struct QueenJob {
    driver: QueenDriver,
    queue: String,
    message: Message,
    body: JobBody,
}

fn broker_queue(queue: &str) -> String {
    format!("laravel-rust-{queue}")
}

impl QueenDriver {
    pub fn new(client: Queen) -> Self {
        Self { client }
    }

    fn enqueue(
        &self,
        tx: TransactionBuilder,
        queue: &str,
        partition: &str,
        body: &JobBody,
        delay: Duration,
    ) -> Result<TransactionBuilder> {
        if delay.is_zero() {
            return Ok(tx.push_to(queue, partition, body)?);
        }
        let key = format!("{TIMER_PREFIX}{}", queen_mq::uuid::uuidv7());
        let op = self
            .client
            .timers()
            .schedule(queue, &key, delay)
            .partition(partition)
            .payload_json(body)?
            .operation()?;
        Ok(tx.timer(op))
    }

    async fn depth(&self, queue: &str) -> Result<(u64, u64)> {
        let value = match self.client.admin().queue_depth(queue, Some(GROUP)).await {
            Err(e)
                if e.status() == Some(404)
                    && e.body().is_some_and(|b| b["error"] == "Queue not found") =>
            {
                return Ok((0, 0));
            }
            result => result?,
        };
        let count = |field: &str| {
            value[field]
                .as_u64()
                .ok_or_else(|| Error::msg(format!("Queen queue depth lacks {field}")))
        };
        Ok((count("ready")?, count("processing")?))
    }

    async fn cancel_delayed(&self, queue: &str) -> Result<u64> {
        let timers = self.client.timers();
        let mut after: Option<String> = None;
        let mut count = 0;
        loop {
            let mut query = timers.list(queue).limit(1000);
            if let Some(key) = &after {
                query = query.after(key);
            }
            let page = query.send().await?;
            for timer in page
                .rows
                .iter()
                .filter(|row| row.timer_key.starts_with(TIMER_PREFIX))
            {
                let result = timers.cancel(queue, &timer.timer_key).await?;
                match result.status {
                    TimerStatus::Cancelled => {}
                    TimerStatus::Absent => continue,
                    status => {
                        return Err(Error::msg(format!(
                            "Cannot clear Queen timer {}: {status:?}",
                            timer.timer_key
                        )));
                    }
                }
                count += 1;
            }
            if !page.truncated {
                return Ok(count);
            }
            after = Some(
                page.next_after
                    .filter(|next| Some(next) > after.as_ref())
                    .ok_or_else(|| Error::msg("Queen timer list did not advance"))?,
            );
        }
    }
}

impl Driver for QueenDriver {
    type Job = QueenJob;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> Result<()> {
        // A Queen partition runs one job at a time. Bound the number of lanes per queue.
        let partition = (uuidv7_bytes()[15] % 64).to_string();
        let body = JobBody {
            payload,
            completed_attempts: 0,
        };
        self.enqueue(
            self.client.transaction(),
            &broker_queue(queue),
            &partition,
            &body,
            delay,
        )?
        .commit()
        .await?;
        Ok(())
    }

    async fn reserve(&self, queues: &[String]) -> Result<Option<Self::Job>> {
        for queue in queues {
            let delivery = self
                .client
                .queue(broker_queue(queue))
                .group(GROUP)
                .subscription_mode(SubscriptionMode::All)
                .wait(false)
                .lease_seconds(LEASE.as_secs() as i32)
                .pop_one_with_attempt()
                .await?;
            if let Some((mut message, attempt)) = delivery {
                let mut body: JobBody = serde_json::from_value(message.data.take())?;
                body.completed_attempts = body.completed_attempts.saturating_add(attempt);
                return Ok(Some(QueenJob {
                    driver: self.clone(),
                    queue: queue.clone(),
                    message,
                    body,
                }));
            }
        }
        Ok(None)
    }

    async fn sizes(&self, queue: &str) -> Result<Option<QueueSizes>> {
        let queue = broker_queue(queue);
        let (pending, reserved) = self.depth(&queue).await?;
        Ok(Some(QueueSizes {
            pending,
            reserved,
            delayed: self.client.timers().count(&queue, TIMER_PREFIX).await?,
            approximate: true,
            ..QueueSizes::default()
        }))
    }

    async fn clear(&self, queue: &str) -> Result<u64> {
        let queue = broker_queue(queue);
        let delayed = self.cancel_delayed(&queue).await?;
        let (ready, reserved) = self.depth(&queue).await?;
        if ready > 0 || reserved > 0 {
            let result = self
                .client
                .admin()
                .seek_consumer_group_to_end(GROUP, &queue)
                .await?;
            if result["success"] != true {
                return Err(Error::msg(format!(
                    "Queen could not clear {queue}: {result}"
                )));
            }
        }
        Ok(delayed.saturating_add(ready).saturating_add(reserved))
    }
}

impl QueenJob {
    async fn settle(&self, tx: TransactionBuilder) -> Result<Reservation> {
        let result = tx.commit_response().await?;
        if result.success {
            Ok(Reservation::Held)
        } else if result.reason.as_deref() == Some("rejected_ack") {
            Ok(Reservation::Lost)
        } else {
            Err(Error::msg(result.error.unwrap_or_else(|| {
                "Queen rolled back the job transaction".into()
            })))
        }
    }
}

impl ReservedJob for QueenJob {
    fn queue(&self) -> &str {
        &self.queue
    }
    fn payload(&self) -> &str {
        &self.body.payload
    }
    fn attempts(&self) -> u32 {
        self.body.completed_attempts
    }

    async fn renew(&self) -> Result<Reservation> {
        Ok(
            if self
                .driver
                .client
                .renew(&self.message, Some(LEASE.as_secs() as i32))
                .await?
            {
                Reservation::Held
            } else {
                Reservation::Lost
            },
        )
    }

    async fn delete(&self) -> Result<Reservation> {
        self.settle(self.driver.client.transaction().ack(&self.message))
            .await
    }

    async fn release(&self, delay: Duration) -> Result<Reservation> {
        let tx = self.driver.client.transaction().ack(&self.message);
        self.settle(self.driver.enqueue(
            tx,
            &broker_queue(&self.queue),
            &self.message.partition,
            &self.body,
            delay,
        )?)
        .await
    }
}
