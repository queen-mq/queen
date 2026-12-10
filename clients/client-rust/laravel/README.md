# Queen queues for Laravel Rust

Use QueenMQ with Laravel Rust 0.3 jobs and the standard `laravel queue:work` worker. The driver requires Rust 1.99 or later.

## Installation

From your Laravel application, add the driver from crates.io:

```sh
cargo add queen-laravel-rust@0.1
```

To test a local Queen checkout, use `cargo add --path ../queen/clients/client-rust/laravel` instead.

Register the connection where the application is built. Export `QUEEN_URL` with the broker URL and set `QUEUE_CONNECTION=queen` for both the dispatcher and worker. If the broker requires authentication, export `QUEEN_TOKEN` in both processes.

```rust,no_run
use laravel::{Application, config::queue::ConnectionConfig};
use queen_laravel_rust::{Config, Queen, register};

fn application() -> laravel::Result<Application> {
    let mut config = Config::new(std::env::var("QUEEN_URL")?);
    if let Ok(token) = std::env::var("QUEEN_TOKEN") {
        config = config.bearer_token(token);
    }
    let queen = Queen::connect(config)?;
    Ok(Application::configure()
        .with_config(|config, _| {
            config.queue.add_connection("queen", ConnectionConfig::custom("queen"));
        })
        .with_services(move |services| register(services.queue(), queen))
        .create())
}
```

Dispatch jobs using Laravel's `.dispatch().await?`. To prioritise the `high` queue, start the worker with `laravel queue:work queen --queue=high,default`.

The Laravel queue `emails` uses the Queen queue `laravel-rust-emails` and the consumer group `laravel-rust`. Reserve these queues for this driver. Jobs share 64 partitions so several workers can make progress concurrently. Delivery is at least once. Writing an idempotent job handler makes redelivery after a worker crash safe.

Laravel owns retries and failed-job storage. Queen preserves the original payload, renews the worker's lease, and commits each release and its replacement delivery together. Delayed jobs use Queen timers. Queue sizes are approximate while workers are active. Clearing a queue cancels its job timers and advances the Laravel group's cursor.

To run the worker and delivery tests against a disposable Queen broker:

```sh
QUEEN_TEST_URL=http://127.0.0.1:6632 cargo test --locked --test worker -- --ignored
```
