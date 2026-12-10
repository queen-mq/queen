use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::config::{Env, queue::ConnectionConfig};
use laravel::container::Inject;
use laravel::queue::{Attempt, Driver, Queueable, Reservation, ReservedJob, job};
use laravel::testing::MakesConsoleRequests;
use queen_laravel_rust::QueenDriver;
use queen_mq::{Queen, uuid::uuidv7};

#[derive(Clone, Default)]
struct Runs(Arc<Mutex<Vec<u32>>>);

#[derive(Queueable)]
struct Example;

#[job(tries = 2)]
impl Example {
    async fn handle(self, runs: Inject<Runs>, attempt: &Attempt) {
        runs.0.lock().unwrap().push(attempt.number());
        if attempt.number() == 1 {
            attempt.release(Duration::ZERO);
        }
    }
}

fn client() -> Queen {
    Queen::connect_to(std::env::var("QUEEN_TEST_URL").expect("set QUEEN_TEST_URL to a test broker"))
        .unwrap()
}

async fn next_job(
    driver: &QueenDriver,
    queues: &[String],
) -> laravel::Result<queen_laravel_rust::QueenJob> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(job) = driver.reserve(queues).await? {
                return Ok(job);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?
}

#[tokio::test]
#[ignore = "requires a Queen broker"]
async fn laravel_worker_runs_a_released_job_twice() -> laravel::Result<()> {
    let queue = uuidv7();
    let runs = Runs::default();
    let seen = runs.clone();
    let client = client();
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.queue.default = "queen".into();
            config
                .queue
                .add_connection("queen", ConnectionConfig::custom("queen").queue(queue));
            config.queue.failed = laravel::config::queue::FailedJobs::Discard;
        })
        .with_services(move |services| {
            services.instance(runs);
            queen_laravel_rust::register(services.queue(), client);
        })
        .create();
    app.scope(async || Example.dispatch().await).await?;
    tokio::time::timeout(
        Duration::from_secs(20),
        app.command("queue:work --stop-when-empty"),
    )
    .await
    .unwrap()
    .assert_successful();
    assert_eq!(*seen.0.lock().unwrap(), [1, 2]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a Queen broker"]
async fn priority_delay_clear_and_lost_lease() -> laravel::Result<()> {
    let driver = QueenDriver::new(client());
    let queues = [uuidv7(), uuidv7()];
    let (high, low) = (&queues[0], &queues[1]);
    driver
        .push(high, "timer only".into(), Duration::from_secs(600))
        .await?;
    assert_eq!(driver.sizes(high).await?.unwrap().delayed, 1);
    assert_eq!(driver.clear(high).await?, 1);
    assert_eq!(driver.sizes(high).await?.unwrap().total(), 0);
    let payload = " { \"id\": 42 } ";
    driver.push(low, "low".into(), Duration::ZERO).await?;
    driver.push(high, payload.into(), Duration::ZERO).await?;
    let high_job = driver.reserve(&queues).await?.unwrap();
    assert_eq!(
        (high_job.queue(), high_job.payload(), high_job.attempts()),
        (high.as_str(), payload, 1)
    );
    assert_eq!(high_job.renew().await?, Reservation::Held);
    assert_eq!(
        high_job.release(Duration::from_secs(2)).await?,
        Reservation::Held
    );
    assert_eq!(high_job.release(Duration::ZERO).await?, Reservation::Lost);
    assert_eq!(driver.sizes(high).await?.unwrap().delayed, 1);
    let low_job = driver.reserve(&queues).await?.unwrap();
    assert_eq!(low_job.queue(), low);
    assert_eq!(low_job.delete().await?, Reservation::Held);
    assert!(driver.reserve(&queues).await?.is_none());

    let retry = next_job(&driver, &queues).await?;
    assert_eq!((retry.payload(), retry.attempts()), (payload, 2));
    driver
        .push(high, "later".into(), Duration::from_secs(600))
        .await?;
    let sizes = driver.sizes(high).await?.unwrap();
    assert_eq!((sizes.reserved, sizes.delayed, sizes.total()), (1, 1, 2));
    assert_eq!(driver.clear(high).await?, 2);
    assert_eq!(retry.release(Duration::ZERO).await?, Reservation::Lost);
    assert_eq!(driver.sizes(high).await?.unwrap().total(), 0);
    assert!(driver.reserve(&queues).await?.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a Queen broker"]
async fn expired_delivery_counts_toward_laravel_attempts() -> laravel::Result<()> {
    let client = client();
    let driver = QueenDriver::new(client.clone());
    let queue = uuidv7();
    driver.push(&queue, "crash".into(), Duration::ZERO).await?;
    let (abandoned, attempt) = client
        .queue(format!("laravel-rust-{queue}"))
        .group("laravel-rust")
        .subscription_mode(queen_mq::SubscriptionMode::All)
        .wait(false)
        .lease_seconds(1)
        .pop_one_with_attempt()
        .await?
        .unwrap();
    assert_eq!(attempt, 1);
    let queued = [queue];
    let job = next_job(&driver, &queued).await?;
    assert_eq!((job.payload(), job.attempts()), ("crash", 2));
    assert!(!client.renew(&abandoned, None).await?);
    assert_eq!(job.delete().await?, Reservation::Held);
    Ok(())
}
