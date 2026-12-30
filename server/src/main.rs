// The twin-list rule of lib.rs: this binary compiles the library's modules
// itself, so what only the library's embedders reach (`queen::Broker`, e.g. the
// ephemeral configure/delete calls) is unused here. Those modules carry
// `#[allow(dead_code)]` in this root; the library target still checks them.
mod auth;
mod config;
mod encryption;
// EPHEMERAL_QUEUES.md §3.2 — the in-RAM queue class. In BOTH crate roots (the
// twin-list rule of lib.rs).
#[allow(dead_code)]
mod ephemeral;
mod frames;
#[allow(dead_code)]
mod handlers;
// The cluster's health score (health_score.rs), GET /api/v1/status/health.
// Twin of the `mod health_score;` in lib.rs.
#[allow(dead_code)]
mod health_score;
mod httpget;
#[cfg(feature = "server")]
mod proxy_embed;
// The Kafka wire facade run IN-PROCESS (PLAN_SINGLE_BINARY.md W2): with
// `QUEEN_KAFKA_EMBEDDED=true` the queen-kafka library runs inside this process on
// its own runtime, calling the broker through the router — no child.
#[cfg(feature = "kafka")]
mod kafka_inproc;
// Locks: `POST /api/v1/locks`, turned into KV calls by the node that received
// it. Twin of the `mod locks;` in lib.rs (the twin-list rule of its header).
#[allow(dead_code)]
mod locks;
// Namespaces: the unit that commits together, and the raft group each lives
// in. Twin of the `mod namespaces;` in lib.rs.
#[allow(dead_code)]
mod namespaces;
// The memory guard: refuses heavy reads and storage-growing writes near the
// memory limit. Twin of the `mod memguard;` in lib.rs.
#[allow(dead_code)]
mod memguard;
// The memory plan and the byte budgets (membudget.rs). Twin of the
// `mod membudget;` in lib.rs.
#[allow(dead_code)]
mod membudget;
// A client that does not take its answer is closed (stallio.rs). Twin of
// the `mod stallio;` in lib.rs.
#[allow(dead_code)]
mod metrics;
#[allow(dead_code)]
mod notify;
mod obs;
mod stallio;
// The broker→broker forwarding client. Twin of the `mod peerclient;` in lib.rs
// (the twin-list rule of lib.rs's header).
mod peerclient;
// The Postgres connectors run IN-PROCESS (PLAN_PG_CONNECTORS.md §6): every node
// runs every connector document on its own runtime, reaching the state machine
// directly — no child, no second binary.
#[cfg(feature = "pg")]
mod pg_inproc;
#[allow(dead_code)]
mod quota;
// The replicated state machine: the broker's storage. Twin of the `mod rsm;`
// in lib.rs (the twin-list rule of lib.rs's header).
#[allow(dead_code)]
mod rsm;
// The S3 / data-lake sink run IN-PROCESS: with `QUEEN_S3_EMBEDDED=true` the
// queen-s3 library runs inside this process on its own runtime, on every node,
// reading this node's own state — no child, no second binary.
#[cfg(feature = "s3")]
mod s3_inproc;
// What a scoped client may reach (twin of `mod scope;` in lib.rs).
mod scope;
#[allow(dead_code)]
mod switches;
mod syscollect;
mod tenant;
mod util;
// Twin of the `mod test_alloc;` in lib.rs. Here mimalloc stays the allocator,
// so it counts nothing and its memory tests only check their answers.
#[cfg(test)]
#[allow(dead_code)]
mod test_alloc;

/// Broker version, embedded from server.json at build time (see build.rs). Single
/// source of truth shared with the Docker image tag (build.sh) and /health.
pub const VERSION: &str = env!("QUEEN_VERSION");

/// Memory hunts only (`--features jemalloc-prof`): jemalloc with its heap
/// profiler as the process allocator. `MALLOC_CONF=prof:true,...` turns the
/// profiler on at start; the default build keeps the system allocator.
#[cfg(feature = "jemalloc-prof")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// The process allocator: mimalloc. A push's payload is allocated on an HTTP
/// worker and freed on the planner's lane threads; glibc malloc takes the
/// allocating arena's lock for every such free, and at a few hundred
/// thousand messages a second the lanes spent most of their time blocked on
/// it (measured 2026-09-23: 62% of a lane's wall off-CPU in `cfree`).
/// mimalloc hands a cross-thread free back without a lock.
#[cfg(not(feature = "jemalloc-prof"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The accept backlog asked of the kernel, which caps it at
/// `net.core.somaxconn` (4096 on current kernels).
const LISTEN_BACKLOG: u32 = 4096;

/// Bind an HTTP listener with a real accept backlog. `TcpListener::bind` asks
/// for 128 (mio copies the standard library's value; `ss -ltn` on the VM showed
/// `LISTEN 0 128`), and a burst of reconnects overflows that: the kernel drops
/// the handshakes and the clients stall on retransmits for seconds (measured
/// 2026-09-23, 2.3M `ListenOverflows` on the benchmark broker).
async fn bind_listener(addr: &str) -> std::io::Result<tokio::net::TcpListener> {
    let mut last = None;
    for sa in tokio::net::lookup_host(addr).await? {
        let sock = if sa.is_ipv4() {
            tokio::net::TcpSocket::new_v4()?
        } else {
            tokio::net::TcpSocket::new_v6()?
        };
        sock.set_reuseaddr(true)?;
        match sock.bind(sa) {
            Ok(()) => return sock.listen(LISTEN_BACKLOG),
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "no address to bind")
    }))
}

/// [`bind_listener`], waiting up to `wait` while another process has the port,
/// as the raft port is waited for (rsm/boot_wait.rs). `setting` gives this node
/// another port.
async fn bind_when_free(
    addr: &str,
    setting: &str,
    wait: std::time::Duration,
) -> std::io::Result<tokio::net::TcpListener> {
    let port = rsm::boot_wait::Needed::port("the client port", setting, wait);
    rsm::boot_wait::until_free_async(port, || bind_listener(addr)).await
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    rt.block_on(async_main());
    // Bound teardown of any in-flight blocking tasks (cold cache warms,
    // background group loads) so an overloaded broker exits within seconds of
    // "shutdown complete" instead of hanging minutes on Tokio's blocking pool
    // drop.
    rt.shutdown_timeout(std::time::Duration::from_secs(5));
}

async fn async_main() {
    #[cfg(target_os = "linux")]
    let thp_off = transparent_huge_pages_off();
    // LOGGING_PLAN.md Phase 0: install the tracing subscriber (honours
    // LOG_LEVEL/RUST_LOG) and the panic hook BEFORE anything can log or panic.
    obs::init();
    obs::install_panic_hook();
    #[cfg(target_os = "linux")]
    if thp_off {
        tracing::info!(target: "boot", "transparent huge pages off for this process");
    }
    run_raft(config::load()).await;
}

/// Transparent huge pages off for this process. mimalloc asks for them on its
/// arenas (`madvise(MADV_HUGEPAGE)`), and once the page cache has taken the
/// free memory the kernel compacts on the fault path to make one: on three
/// nodes at 480-600k msg/s every node stalled together for seconds, and a
/// 10-minute soak did not recover; with them off the same soak ran clean
/// (2026-09-28). The flag is the process's (`PR_SET_THP_DISABLE`), so it holds
/// for memory mapped before this call too. `MIMALLOC_ALLOW_THP=1` keeps them.
#[cfg(target_os = "linux")]
fn transparent_huge_pages_off() -> bool {
    let keep = std::env::var("MIMALLOC_ALLOW_THP").is_ok_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes"
        )
    });
    // SAFETY: PR_SET_THP_DISABLE reads no memory; the unused arguments must
    // be zero, passed at the width the kernel reads them.
    !keep
        && unsafe {
            libc::prctl(
                libc::PR_SET_THP_DISABLE,
                1 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        } == 0
}

/// The broker boot: auth, the replicated state machine, the router (the
/// proxy in front of it when `QUEEN_PROXY_EMBEDDED=true`), the in-process Kafka
/// facade when enabled, and the listeners. Shutdown hands leadership off first.
async fn run_raft(cfg: config::Config) {
    // Crash points (§13.5), off unless QUEEN_TEST_FAULTS is set. Read once here,
    // before any command can reach a fault point (test/raft/crash arms them).
    rsm::faults::init_from_env();
    // This process is the broker: a storage error the operating system
    // caused ends it with 75 to be restarted (rsm/fatal.rs; the embedded
    // library keeps the node stopped instead).
    rsm::fatal::mark_broker_binary();
    // Enough file descriptors for the connection cap and the node's own
    // files, before anything opens (2.12, rsm/fatal.rs).
    rsm::fatal::raise_nofile_limit(port_max_connections() as u64);

    // Auth (fail fast on bad key material).
    if let Err(e) = cfg.auth.validate() {
        obs::fatal(format!("invalid JWT auth configuration: {e}"));
    }
    let authenticator = auth::Authenticator::new(cfg.auth.clone());
    if cfg.auth.enabled && authenticator.uses_jwks() {
        match authenticator.fetch_jwks().await {
            Ok(n) => tracing::info!(target: "auth", keys = n, "JWKS pre-fetch OK"),
            Err(e) => {
                tracing::warn!(target: "auth", error = %e, "JWKS pre-fetch failed (will retry on demand)")
            }
        }
        let a = authenticator.clone();
        let interval = authenticator.jwks_refresh_interval();
        tokio::spawn(async move {
            static JWKS_FAIL: obs::Sampler = obs::Sampler::new(60_000);
            loop {
                tokio::time::sleep(interval).await;
                if let Err(e) = a.fetch_jwks().await {
                    if let Some(suppressed) = JWKS_FAIL.tick_now() {
                        tracing::warn!(target: "auth", error = %e, suppressed, "JWKS refresh failed");
                    }
                }
            }
        });
    }

    config::log_effective(&cfg);

    // §11.1 — the data directory is required. Create it now; the state machine
    // refuses to open a directory it cannot use.
    if cfg.raft_dir.trim().is_empty() {
        obs::fatal("QUEEN_RAFT_DIR is required (the broker's data directory, §11.1)");
    }
    if let Err(e) = std::fs::create_dir_all(&cfg.raft_dir) {
        tracing::warn!(
            target: "boot",
            dir = %cfg.raft_dir,
            error = %e,
            "could not create the raft data directory"
        );
    }

    // One broker a data directory: a second one would write to the files of
    // the one that runs (rsm/boot_wait.rs). The lock is kept until the process
    // ends, not until this function does: the raft groups' threads outlive it.
    let boot_wait = rsm::boot_wait::boot_wait();
    match rsm::boot_wait::lock_dir(std::path::Path::new(&cfg.raft_dir), boot_wait).await {
        Ok(lock) => std::mem::forget(lock),
        Err(e) => obs::fatal(e),
    }

    // A disk too full to open on: wait for room instead of failing the first
    // write and being restarted into the same wall (2.12, rsm/fatal.rs).
    rsm::fatal::wait_for_room(std::path::Path::new(&cfg.raft_dir)).await;

    // Install the state-machine builder before `build_raft_state` builds the
    // facade. First-write-wins.
    rsm::facade::set_builder(rsm::facade::real::real_builder);

    // The Kafka facade, IN-PROCESS (kafka_inproc.rs). Resolved HERE, before the
    // state machine opens and the listener binds: the one knob with no default
    // (QUEEN_KAFKA_ADVERTISED_ADDR) is unfixable by retrying, so boot dies on it
    // naming the fix.
    #[cfg(feature = "kafka")]
    let kafka_cfg = if cfg.kafka_facade.enabled {
        match kafka_inproc::preflight() {
            Ok(c) => Some(c),
            Err(e) => obs::fatal(format!("QUEEN_KAFKA_EMBEDDED=true: {e}")),
        }
    } else {
        None
    };
    #[cfg(not(feature = "kafka"))]
    if cfg.kafka_facade.enabled {
        tracing::warn!(
            target: "kafka",
            "QUEEN_KAFKA_EMBEDDED=true, but this binary was built without the `kafka` \
             feature: no Kafka listener is started"
        );
    }
    // The S3 sink, IN-PROCESS (s3_inproc.rs). Resolved here for the same
    // reason: the variables with no default (bucket, endpoint, region, queues,
    // keypair) are unfixable by retrying, so boot dies naming the one missing.
    #[cfg(feature = "s3")]
    let s3_cfg = if cfg.s3_sink.enabled {
        match s3_inproc::preflight() {
            Ok(c) => Some(c),
            Err(e) => obs::fatal(format!("QUEEN_S3_EMBEDDED=true: {e}")),
        }
    } else {
        None
    };
    #[cfg(not(feature = "s3"))]
    if cfg.s3_sink.enabled {
        tracing::warn!(
            target: "queen-s3",
            "QUEEN_S3_EMBEDDED=true, but this binary was built without the `s3` \
             feature: no sink is started"
        );
    }

    // The Postgres connectors (pg_inproc.rs): their node knobs (QUEEN_PG_*) are
    // read HERE, strictly, whether or not this node runs the manager — a value
    // out of range is unfixable by retrying, and the connectors API reads the
    // egress policy from them on every node.
    #[cfg(feature = "pg")]
    let pg_knobs = match pg_inproc::preflight(&cfg.server_id, proxy_embed::enabled()) {
        Ok(k) => k,
        Err(e) => obs::fatal(format!("Postgres connectors: {e}")),
    };
    #[cfg(not(feature = "pg"))]
    if cfg.pg_connectors.requested {
        tracing::warn!(
            target: "queen-pg",
            "QUEEN_PG_CONNECTORS=true, but this binary was built without the `pg` feature: \
             no connector runs and /api/v1/connectors is not served"
        );
    }

    let state = match handlers::raft::build_raft_state(&cfg) {
        Ok(s) => s,
        Err(e) => obs::fatal(format!("raft state init failed: {e}")),
    };

    // The event-loop lag probe and the 1 Hz parked sampler: the dashboard
    // collector flushes them with everything else.
    metrics::spawn_samplers(state.metrics.clone());
    // The memory guard: reads the memory limit and this process's anonymous
    // memory every 250 ms; the router refuses heavy reads and
    // storage-growing writes near the limit (memguard.rs).
    memguard::spawn();
    // The memory plan every budget is sized from (membudget.rs), and whether
    // what the node still accepts at the guard's hard level fits above it.
    #[cfg(feature = "kafka")]
    let kafka_frames = kafka_cfg
        .as_ref()
        .map_or(0, |_| queen_kafka::config::inflight_bytes() as u64);
    #[cfg(not(feature = "kafka"))]
    let kafka_frames = 0u64;
    membudget::log_plan(port_max_connections(), kafka_frames);
    // The ephemeral (RAM) queues' lease/ttl/idle backstop.
    ephemeral::spawn_backstop(state.ephemeral.clone());
    // Ephemeral partitions across the raft nodes: placement over the members'
    // view, hand-over when ownership moves, control rows converged each second.
    handlers::spawn_ephemeral_placement(state.clone());
    // The KV and timer limits and switches, whichever node a change went
    // through, and the counts the limits are checked against.
    handlers::spawn_kv_control(&state);

    // On SIGTERM a node that leads first hands its leadership to a caught-up
    // peer, and only then does the listener drain: stopping the leader (a
    // rolling restart) costs the cluster one transfer, not an election timeout
    // without a leader (1-2 s). It drains as a follower.
    let handoff_rsm = state.rsm.clone();
    // The S3 sink (s3_inproc.rs) starts later, once the listener is bound; it
    // is put here so the signal can start its drain at once.
    #[cfg(feature = "s3")]
    let s3_at_signal: std::sync::Arc<
        std::sync::OnceLock<std::sync::Arc<s3_inproc::InProcess>>,
    > = std::sync::Arc::new(std::sync::OnceLock::new());
    // The Postgres connectors start later, once the listener is bound; they
    // are put here so the signal can start their drain at once.
    #[cfg(feature = "pg")]
    let pg_at_signal: std::sync::Arc<
        std::sync::OnceLock<std::sync::Arc<pg_inproc::InProcess>>,
    > = std::sync::Arc::new(std::sync::OnceLock::new());
    let shutdown = {
        let rsm = handoff_rsm.clone();
        let st = state.clone();
        #[cfg(feature = "s3")]
        let s3_at_signal = std::sync::Arc::clone(&s3_at_signal);
        #[cfg(feature = "pg")]
        let pg_at_signal = std::sync::Arc::clone(&pg_at_signal);
        async move {
            obs::shutdown_signal().await;
            // Stop cold-cache warm tasks from reading LMDB once SIGTERM lands.
            rsm::facade::warm::begin_shutdown();
            // The sink drains beside everything below — no new reads, the
            // window in flight committed, its leases given back — rather than
            // after the ephemeral drain and the hand-off, which can take tens
            // of seconds between them.
            #[cfg(feature = "s3")]
            if let Some(s3) = s3_at_signal.get() {
                s3.begin_shutdown();
            }
            // The connectors drain beside everything below — a source flushes
            // the bundle in flight and gives its lease back, a sink finishes
            // its batch — rather than after the ephemeral drain and the
            // hand-off, which can take seconds between them.
            #[cfg(feature = "pg")]
            if let Some(pg) = pg_at_signal.get() {
                pg.begin_shutdown();
            }
            // The ephemeral rings go to their next owners first, while the
            // peers still answer and this node still serves.
            handlers::ephemeral_drain(&st).await;
            rsm.hand_off_leadership(HAND_OFF_WAIT).await;
        }
    };

    // The Kafka facade's own KV calls reach the state machine directly
    // (kafka_inproc.rs), so it keeps its own handles on it and on auth.
    #[cfg(feature = "kafka")]
    let (kafka_rsm, kafka_auth) = (state.rsm.clone(), authenticator.clone());
    // With the proxy on the public port, the facade still reaches the broker
    // router itself, never the proxy's edge: it authenticates its own clients.
    #[cfg(feature = "kafka")]
    let kafka_router = proxy_embed::enabled().then(|| {
        handlers::raft::build_raft_router(state.clone(), authenticator.clone(), cfg.tenancy_header)
    });
    // The S3 sink reads and writes through the state machine itself
    // (s3_inproc.rs); the broker router is its route for a KV batch on a
    // follower that does not take writes. Never the proxy's edge, like the
    // facade's.
    #[cfg(feature = "s3")]
    let s3_rsm = state.rsm.clone();
    #[cfg(feature = "s3")]
    let s3_router = proxy_embed::enabled().then(|| {
        handlers::raft::build_raft_router(state.clone(), authenticator.clone(), cfg.tenancy_header)
    });
    // The connectors reach the state machine directly (pg_inproc.rs): no
    // router, no auth, no tenancy header in between — each acts as its own
    // tenant.
    #[cfg(feature = "pg")]
    let pg_rsm = state.rsm.clone();

    // The single binary (PLAN_SINGLE_BINARY.md W3/W4): the proxy fronts the
    // public port; the broker router behind it has tenancy on, the broker's
    // own JWT off, and no socket — the proxy authenticated the caller. With
    // QUEEN_PROXY_PORT set to another port (proxy_embed::separate_port), the
    // proxy serves THAT port and PORT serves the broker router itself, with the
    // broker's own auth and tenancy: an internal port for clients inside the
    // network, scrapers and probes.
    let mut embedded_proxy = None;
    let mut proxy_front = None;
    let app = if proxy_embed::enabled() {
        let mut inner_auth = cfg.auth.clone();
        inner_auth.enabled = false;
        let inner = handlers::raft::build_raft_router(
            state.clone(),
            auth::Authenticator::new(inner_auth),
            true,
        );
        let (proxy, public) = match proxy_embed::public_router(state.rsm.clone(), inner.clone()) {
            Ok(v) => v,
            Err(e) => obs::fatal(format!("single binary: {e}")),
        };
        embedded_proxy = Some(proxy);
        match proxy_embed::separate_port(&cfg.port) {
            Some(port) => {
                proxy_front = Some((port, public));
                handlers::raft::build_raft_router(state, authenticator, cfg.tenancy_header)
            }
            None => {
                tracing::info!(target: "boot", "single binary: proxy in-process on the public port");
                // The other brokers relay ephemeral requests to PORT: theirs
                // go to the broker router, everyone else's to the proxy.
                proxy_embed::with_peer_relays(public, inner)
            }
        }
    } else {
        handlers::raft::build_raft_router(state, authenticator, cfg.tenancy_header)
    };

    let addr = config::host_port(&cfg.bind_addr, &cfg.port);
    let listener = match bind_when_free(&addr, "PORT", boot_wait).await {
        Ok(l) => l,
        Err(e) => obs::fatal(format!("cannot bind {addr}: {e}")),
    };
    // Bound before anything serves, so a taken proxy port fails the boot the
    // way a taken PORT does.
    let proxy_front = match proxy_front {
        Some((port, public)) => {
            let proxy_addr = config::host_port(&cfg.bind_addr, &port);
            match bind_when_free(&proxy_addr, "QUEEN_PROXY_PORT", boot_wait).await {
                Ok(l) => {
                    tracing::info!(
                        target: "boot",
                        proxy = %proxy_addr,
                        broker = %addr,
                        "single binary: proxy in-process on its own port; the broker router serves PORT (internal)"
                    );
                    Some((l, public))
                }
                Err(e) => obs::fatal(format!("cannot bind {proxy_addr} (QUEEN_PROXY_PORT): {e}")),
            }
        }
        None => None,
    };
    tracing::info!(
        target: "boot",
        version = VERSION,
        addr = %addr,
        data_dir = %cfg.raft_dir,
        planner_queue_depth = cfg.raft_planner_queue_depth,
        "listening"
    );

    // The Kafka facade starts once the router exists and the HTTP listener is
    // bound; its transport is the broker router (kafka_inproc.rs): a clone of
    // `app`, or its own instance when the proxy fronts the public port.
    #[cfg(feature = "kafka")]
    let kafka = kafka_cfg.map(|k| {
        kafka_inproc::start(
            &cfg.kafka_facade,
            k,
            kafka_router.unwrap_or_else(|| app.clone()),
            &cfg.port,
            &cfg.raft_dir,
            kafka_rsm,
            kafka_auth,
        )
    });

    // The S3 sink starts once the router exists and the listener is bound, on
    // every node; its queues' leases decide which node writes which queue. The
    // signal starts its drain through `s3_at_signal` (above).
    #[cfg(feature = "s3")]
    let s3 = s3_cfg.map(|c| {
        let s3 = s3_inproc::start(
            &cfg.s3_sink,
            c,
            s3_router.unwrap_or_else(|| app.clone()),
            s3_rsm,
            None,
        );
        let _ = s3_at_signal.set(std::sync::Arc::clone(&s3));
        s3
    });

    // The Postgres connectors start once the listener is bound, on every node;
    // a source's lease decides which node streams it, a sink's consumer group
    // spreads its work. The signal starts their drain through `pg_at_signal`.
    #[cfg(feature = "pg")]
    let pg = if cfg.pg_connectors.enabled {
        let pg = pg_inproc::start(pg_knobs, pg_rsm);
        let _ = pg_at_signal.set(std::sync::Arc::clone(&pg));
        Some(pg)
    } else {
        tracing::info!(
            target: "queen-pg",
            "QUEEN_PG_CONNECTORS=false: this node runs no connector (the API still stores \
             documents for the nodes that do)"
        );
        None
    };

    if let Some((proxy_listener, public)) = proxy_front {
        // Two listeners, one shutdown: the hand-off runs once, then both drain.
        let shutdown = futures_util::FutureExt::shared(shutdown);
        let broker = serve_port(listener, app, cfg.auth.enabled, shutdown.clone());
        // W7 on the proxy's port only: TLS, connection limits, the edge.
        let proxy = async {
            if let Err(e) = proxy_embed::serve(proxy_listener, public, shutdown.clone()).await {
                obs::fatal(format!("single binary: {e}"));
            }
        };
        tokio::join!(broker, proxy);
    } else if embedded_proxy.is_some() {
        // W7: TLS, connection limits and the peer address for the edge.
        if let Err(e) = proxy_embed::serve(listener, app, shutdown).await {
            obs::fatal(format!("single binary: {e}"));
        }
    } else {
        serve_port(listener, app, cfg.auth.enabled, shutdown).await;
    }
    // The facade goes down with the broker, and this AWAITS it (bounded by
    // QUEEN_KAFKA_SHUTDOWN_GRACE_MS): a cluster-mode facade hands its registry
    // row back through the router, which still serves after the listener closed.
    #[cfg(feature = "kafka")]
    if let Some(k) = kafka {
        k.shutdown().await;
    }
    // The sink has been draining since the signal; this waits for what is
    // left of QUEEN_S3_SHUTDOWN_GRACE_MS, counted from the signal. Its KV
    // commits reach the state machine directly, so the closed listener does
    // not stop them.
    #[cfg(feature = "s3")]
    if let Some(s3) = s3 {
        s3.shutdown().await;
    }
    // The connectors have been draining since the signal; this waits for what
    // is left of QUEEN_PG_SHUTDOWN_GRACE_MS, counted from the signal. Their
    // calls reach the state machine directly, so the closed listener does not
    // stop them.
    #[cfg(feature = "pg")]
    if let Some(pg) = pg {
        pg.shutdown().await;
    }
    // The embedded proxy's open usage minute and pending queue rows.
    if let Some(proxy) = embedded_proxy {
        queen_proxy::app::shutdown_drain(&proxy).await;
    }
    // Leading again after the drain (no peer was caught up at the signal, or
    // a long drain outlived the peers' hold on handing it back): hand off once
    // more before exiting.
    handoff_rsm.hand_off_leadership(HAND_OFF_WAIT).await;
    // Explicitly stop Raft and join the apply thread so the final LMDB
    // checkpoint lands durably BEFORE `rt.shutdown_timeout(5s)` tears down
    // leftover background tasks (and even if another `Arc` clone is alive).
    handoff_rsm.shutdown_storage().await;
    tracing::info!(target: "shutdown", "shutdown complete");
}

/// `QUEEN_MAX_CONNECTIONS`: open connections PORT serves at once; past it a
/// new connection is closed as soon as it is accepted. Default: 20,000 on a
/// node of 6 GiB or more, fewer on a smaller one
/// ([`membudget::default_max_connections`]: what a quarter of the memory
/// above the guard's hard level holds). Each open connection costs about
/// 16 kB, about 46 kB while a pop waits on it.
fn port_max_connections() -> usize {
    crate::config::env_usize("QUEEN_MAX_CONNECTIONS")
        .filter(|n| *n > 0)
        .unwrap_or_else(membudget::default_max_connections)
        .min(u32::MAX as usize)
}

/// `QUEEN_HTTP_HEADER_READ_TIMEOUT_MS` (default 120,000): how long a
/// connection on PORT may take to send a request's head. It also closes a
/// keep-alive connection that sends nothing for that long.
fn port_header_read_timeout() -> std::time::Duration {
    std::time::Duration::from_millis(crate::config::env_positive(
        "QUEEN_HTTP_HEADER_READ_TIMEOUT_MS",
        120_000,
    ))
}

/// Serve the broker router on PORT, where every in-cluster client connects.
/// `axum::serve` gave hyper no timer, so a connection could hold its socket
/// and task for ever without finishing a request head, and nothing capped
/// the connections: here a header-read timeout
/// ([`port_header_read_timeout`]) and a connection cap
/// ([`port_max_connections`]) bound both. As before: TCP_NODELAY, HTTP/1.1
/// with upgrades, and on `shutdown` no new connection is accepted, idle ones
/// close, and the requests in flight finish before this returns.
///
/// `named`: each request carries the connection it came on, for the log of the
/// calls whose token does not pass (`auth/failures.rs`).
async fn serve_port(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    named: bool,
    shutdown: impl std::future::Future<Output = ()> + Send,
) {
    use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
    let max_conns = port_max_connections();
    let header_timeout = port_header_read_timeout();
    tracing::info!(
        target: "boot",
        max_connections = max_conns,
        header_read_timeout_ms = header_timeout.as_millis() as u64,
        "PORT serve loop"
    );
    let conns = std::sync::Arc::new(tokio::sync::Semaphore::new(max_conns));
    let counted = &metrics::BROKER_CONNS;
    counted.serving(max_conns);
    let (shut_tx, shut_rx) = tokio::sync::watch::channel(false);
    let mut shutdown = std::pin::pin!(shutdown);
    // Refusals are logged at most once a second, with their count.
    let mut refused = 0u64;
    let mut refused_logged: Option<std::time::Instant> = None;
    loop {
        let accepted = tokio::select! {
            _ = &mut shutdown => break,
            a = listener.accept() => a,
        };
        let (stream, peer) = match accepted {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!(target: "boot", error = %e, "accept failed");
                // EMFILE and friends: do not spin on the listener.
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            }
        };
        let Ok(permit) = conns.clone().try_acquire_owned() else {
            drop(stream);
            counted.refused();
            refused += 1;
            if refused_logged.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(1)) {
                tracing::warn!(
                    target: "boot",
                    peer = %peer,
                    max_connections = max_conns,
                    refused,
                    "PORT connection cap reached: closing new connections"
                );
                refused = 0;
                refused_logged = Some(std::time::Instant::now());
            }
            continue;
        };
        let open = counted.opened();
        let _ = stream.set_nodelay(true);
        let app = app.clone();
        let mut shut_rx = shut_rx.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _open = open;
            let conn = named.then(|| auth::failures::Conn::new(peer.ip()));
            let svc =
                tower::ServiceExt::map_request(app, move |mut req: axum::http::Request<_>| {
                    if let Some(conn) = &conn {
                        req.extensions_mut().insert(conn.clone());
                    }
                    req
                });
            let svc = hyper_util::service::TowerToHyperService::new(svc);
            let mut builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
            builder
                .http1()
                .timer(TokioTimer::new())
                .header_read_timeout(header_timeout);
            // 2.12: a client that takes none of its answer for
            // `QUEEN_HTTP_WRITE_STALL_MS` is disconnected (stallio.rs).
            let stream = stallio::StallIo::new(stream, stallio::write_stall());
            let conn = builder.serve_connection_with_upgrades(TokioIo::new(stream), svc);
            tokio::pin!(conn);
            let mut asked = false;
            loop {
                tokio::select! {
                    res = conn.as_mut() => {
                        if let Err(e) = res {
                            tracing::trace!(target: "boot", peer = %peer, error = %e, "connection ended");
                        }
                        break;
                    }
                    _ = shut_rx.changed(), if !asked => {
                        asked = true;
                        conn.as_mut().graceful_shutdown();
                    }
                }
            }
        });
    }
    let _ = shut_tx.send(true);
    drop(listener);
    // Every live connection holds a permit: all of them back = every request
    // in flight answered (axum::serve waited the same way, with no limit).
    let all = u32::try_from(max_conns).unwrap_or(u32::MAX);
    let _ = conns.acquire_many(all).await;
}

/// How long a node on its way out waits for another node to take its
/// leadership over (`Rsm::hand_off_leadership`); a transfer takes one round
/// trip and a vote.
const HAND_OFF_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// With auth on, a request carries the address it came from, for the log of
    /// the calls whose token does not pass; with auth off it carries nothing.
    #[tokio::test]
    async fn the_port_names_the_caller_only_while_auth_is_on() {
        use axum::extract::Request;
        for named in [true, false] {
            let app = axum::Router::new().fallback(|req: Request| async move {
                let conn = req
                    .extensions()
                    .get::<std::sync::Arc<auth::failures::Conn>>();
                conn.map_or("none".to_string(), |c| c.ip().to_string())
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let url = format!("http://{}/x", listener.local_addr().expect("addr"));
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            let port = tokio::spawn(serve_port(listener, app, named, async {
                let _ = stopped.await;
            }));
            let r = peerclient::PeerClient::new()
                .call(
                    axum::http::Method::GET,
                    &url,
                    &[],
                    Default::default(),
                    Duration::from_secs(5),
                )
                .await
                .expect("an answer");
            let said = String::from_utf8_lossy(&r.body).into_owned();
            assert_eq!(said, if named { "127.0.0.1" } else { "none" });
            let _ = stop.send(());
            port.await.expect("the port closes");
        }
    }

    /// The client port is waited for as the raft port is. Until 2026-12-23 a
    /// port that the last process still had for a moment ended the start.
    #[tokio::test]
    async fn the_client_port_is_waited_for_while_another_process_has_it() {
        let at = format!("127.0.0.1:{}", rsm::tests::ports::free_ports(1)[0]);
        let last = std::net::TcpListener::bind(&at).expect("the last process's port");
        let said = bind_when_free(&at, "PORT", Duration::from_millis(300))
            .await
            .expect_err("the port stays in use")
            .to_string();
        for part in ["still after 300ms (QUEEN_BOOT_WAIT_S)", "(PORT)"] {
            assert!(said.contains(part), "`{part}` is missing: {said}");
        }
        // `join!` starts with the first: it finds the port in use, and the
        // second one lets it go.
        let long = Duration::from_secs(60);
        let (next, ()) = tokio::join!(bind_when_free(&at, "PORT", long), async { drop(last) });
        next.expect("free once the last process is gone");
    }
}
