use std::time::Duration;

/// Track B (native tenant scoping, PLAN_QUEEN_PROXY_CLOUD.md §5). The broker gains
/// ONE opaque concept: a `tenant_id` scoping key on queue identity, taken from a
/// trusted header the colocated proxy sets. These constants are the fixed contract.
///
/// The default tenant — used for EVERY request when the feature is off, and when
/// the header is absent while it is on — so OSS/self-host behaviour is byte-identical
/// (the DDL column defaults to this same value, so no backfill is ever needed).
pub const DEFAULT_TENANT: &str = "00000000-0000-0000-0000-000000000001";
/// The broker-internal tenant: documents the broker keeps for itself, such as
/// the Postgres connectors' (KV namespace `queen-pg`, `conn:<tenant>:<name>`,
/// sealed passwords included; src/pg_inproc.rs). No client addresses it: the
/// proxy maps a client to its own tenant, and with tenancy off every request
/// is the default tenant — so those documents are reachable only through the
/// broker's own routes, which refuse a request scoped to this tenant.
#[cfg_attr(not(feature = "pg"), allow(dead_code))]
pub const SYSTEM_TENANT: &str = "00000000-0000-0000-0000-00000000fffd";
/// The trusted header the proxy injects. The broker never validates the tenant
/// against anything (it is opaque; the trust is network — the cell boundary).
pub const TENANT_HEADER: &str = "x-queen-tenant";
/// Set by the proxy on a request whose caller is not the cell's operator: the
/// health score (`GET /api/v1/status/health`) then leaves out every node's
/// name, release and figures (`health_score.rs`, `View::Tenant`). Like the
/// tenant header it is the proxy's word, unauthenticated by design, so the
/// broker must not be reachable directly by tenants.
///
/// On a read of every sub-cluster (`nsroute::is_list_read`) the proxy says it
/// both ways: `1` for a tenant's caller, `0` for the operator, who alone reads
/// the numbers of the sub-clusters an answer lacks.
pub const TENANT_VIEW_HEADER: &str = "x-queen-tenant-view";
/// Set by the proxy on every request it relays (`REQUEST_ID_HEADER` there).
pub const PROXY_REQUEST_ID_HEADER: &str = "x-queen-request-id";

/// The embedded proxy's own tenant (`queen_proxy::store::schema::PROXY_TENANT`):
/// its tenants, users, API keys, plans and usage live in this broker's KV under
/// it, written and read IN-PROCESS by the proxy's store (`proxy_embed::RsmKv`).
pub const PROXY_SYSTEM_TENANT: &str = "00000000-0000-0000-0000-00000000fffe";

/// Whether `tenant` is one of the tenants only this binary's own code acts on:
/// the proxy's ([`PROXY_SYSTEM_TENANT`]) and the broker's ([`SYSTEM_TENANT`]).
/// No HTTP request is served as one (`handlers::raft::refuse_reserved_tenant`),
/// and no tenant purge or quota grant may name one as its target: their owners
/// reach them in-process, never through a route. Any letter case and the
/// whitespace around it count, because a guard that compares bytes is a guard a
/// spelling walks past.
pub fn is_reserved_tenant(tenant: &str) -> bool {
    let t = tenant.trim();
    t.eq_ignore_ascii_case(PROXY_SYSTEM_TENANT)
        || t.eq_ignore_ascii_case(SYSTEM_TENANT)
        || t.eq_ignore_ascii_case(crate::namespaces::CROSS_INDEX_TENANT)
        || t.eq_ignore_ascii_case(PROBE_TENANT)
}

/// The tenant of the operator's write probe (`PUT /api/v1/system/raft/probe`,
/// [`crate::rsm::facade::Rsm::raft_probe`]): one KV row per raft group. It has
/// no namespace, so the write commits in the group it is sent to, wherever the
/// catalog places anything else; no client addresses it.
pub const PROBE_TENANT: &str = "00000000-0000-0000-0000-00000000fffb";

/// The `JWT_ALGORITHM` values the broker accepts, in the order the boot error
/// lists them. This is the ONE spelling of the set: `AuthConfig::validate` is
/// matched against it and its "not supported" message is BUILT from it, so the
/// message can no longer name a set the validation does not enforce.
///
/// `auth.rs::check_alg_allowed` is the other half of the contract — the value
/// accepted at boot must be a value the verifier accepts at request time. The
/// two used to disagree about HS384/HS512 (refused here, implemented there,
/// which left pinning HS512 impossible and pushed operators to the strictly
/// wider `auto`); `auth::tests::boot_and_the_verifier_accept_the_same_algorithms`
/// now fails if they ever drift apart again.
pub const SUPPORTED_JWT_ALGORITHMS: &[&str] = &[
    "HS256", "HS384", "HS512", "RS256", "RS384", "RS512", "EdDSA", "auto",
];

/// JWT auth configuration, mirroring the C++ `AuthConfig` (server/include/queen/config.hpp).
/// When `enabled` is false (the default) the auth middleware passes every request
/// through untouched — this is how the whole existing test-suite runs.
#[derive(Clone)]
pub struct AuthConfig {
    pub enabled: bool,
    /// `JWT_REPORT_ONLY`, with `enabled`: a call whose token does not pass is
    /// counted and logged (`auth/failures.rs`) and served as with auth off. To
    /// find the services that send no token before any is refused.
    pub report_only: bool,
    pub algorithm: String,
    pub secret: String,
    /// PEM public key for RS256/EdDSA (static-key deployments). Consulted before
    /// the JWKS cache (RUSTFIX item 7).
    pub public_key: String,
    /// JWKS endpoint for RS256/EdDSA key discovery + rotation (RUSTFIX item 7).
    pub jwks_url: String,
    pub jwks_refresh_interval_seconds: i64,
    pub jwks_request_timeout_ms: i64,
    pub issuer: String,
    pub audience: String,
    pub clock_skew_seconds: i64,
    pub skip_paths: Vec<String>,
    pub roles_claim: String,
    pub roles_array_claim: String,
    pub role_admin: String,
    pub role_read_write: String,
    pub role_read_only: String,
    pub role_write_only: String,
}

impl AuthConfig {
    fn from_env() -> AuthConfig {
        let skip_raw = env_str("JWT_SKIP_PATHS", "/health,/metrics/prometheus,/metrics,/");
        let skip_paths: Vec<String> = skip_raw
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        AuthConfig {
            enabled: env_bool("JWT_ENABLED", false),
            report_only: env_bool("JWT_REPORT_ONLY", false),
            algorithm: env_str("JWT_ALGORITHM", "HS256"),
            secret: env_str("JWT_SECRET", ""),
            public_key: env_str("JWT_PUBLIC_KEY", ""),
            jwks_url: env_str("JWT_JWKS_URL", ""),
            jwks_refresh_interval_seconds: env_int("JWT_JWKS_REFRESH_INTERVAL", 3600),
            jwks_request_timeout_ms: env_int("JWT_JWKS_TIMEOUT_MS", 5000),
            issuer: env_str("JWT_ISSUER", ""),
            audience: env_str("JWT_AUDIENCE", ""),
            clock_skew_seconds: env_int("JWT_CLOCK_SKEW", 30),
            skip_paths,
            roles_claim: env_str("JWT_ROLES_CLAIM", "role"),
            roles_array_claim: env_str("JWT_ROLES_ARRAY_CLAIM", "roles"),
            role_admin: env_str("JWT_ROLE_ADMIN", "admin"),
            role_read_write: env_str("JWT_ROLE_READ_WRITE", "read-write"),
            role_read_only: env_str("JWT_ROLE_READ_ONLY", "read-only"),
            role_write_only: env_str("JWT_ROLE_WRITE_ONLY", "write-only"),
        }
    }

    /// Is a call without a valid token refused?
    pub fn refuses(&self) -> bool {
        self.enabled && !self.report_only
    }

    /// Exact-match, plus trailing-slash prefix match for entries longer than "/"
    /// (identical to the C++ `should_skip_path`).
    pub fn should_skip(&self, path: &str) -> bool {
        for skip in &self.skip_paths {
            if path == skip {
                return true;
            }
            if skip.len() > 1 && skip.ends_with('/') && path.starts_with(skip.as_str()) {
                return true;
            }
        }
        false
    }

    /// Startup config validation (RUSTFIX item 7), mirroring the C++
    /// `AuthConfig::validate` (config.hpp:539-561): when auth is enabled, the
    /// configured algorithm must have usable key material. Returns Err with a
    /// message naming the missing credentials so boot can fail loudly.
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        match self.algorithm.as_str() {
            // The whole HMAC family, not just HS256: `auth.rs` verifies HS384 and
            // HS512 off the same `JWT_SECRET` bytes, so refusing them here only
            // denied operators the ability to PIN one — `auto`, the workaround,
            // accepts all seven algorithms and is the weaker posture.
            "HS256" | "HS384" | "HS512" | "auto" => {
                if self.secret.is_empty() && self.jwks_url.is_empty() && self.public_key.is_empty()
                {
                    return Err(format!(
                        "JWT_ENABLED=true with JWT_ALGORITHM={} but no key material: set JWT_SECRET (HS256/HS384/HS512), or JWT_PUBLIC_KEY / JWT_JWKS_URL (RS256/EdDSA)",
                        self.algorithm
                    ));
                }
            }
            "RS256" | "RS384" | "RS512" | "EdDSA" => {
                if self.jwks_url.is_empty() && self.public_key.is_empty() {
                    return Err(format!(
                        "JWT_ENABLED=true with JWT_ALGORITHM={} but neither JWT_PUBLIC_KEY nor JWT_JWKS_URL is set",
                        self.algorithm
                    ));
                }
            }
            other => {
                let mut list = SUPPORTED_JWT_ALGORITHMS.join(", ");
                if let Some(i) = list.rfind(", ") {
                    list.replace_range(i..i + 2, ", or ");
                }
                return Err(format!(
                    "JWT_ALGORITHM={other} is not supported (use {list})"
                ));
            }
        }
        Ok(())
    }
}

/// This node's name: `QUEEN_SERVER_ID`, else `HOSTNAME`, else a random one. The
/// dashboard's cell pages and `/auth/me` name the broker with it.
fn resolve_server_id() -> String {
    std::env::var("QUEEN_SERVER_ID")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok().filter(|v| !v.is_empty()))
        .unwrap_or_else(|| format!("queen-{:08x}", rand::random::<u32>()))
}

pub struct Config {
    pub port: String,
    /// Host the HTTP listener binds — `QUEEN_BIND_ADDR`, default `0.0.0.0`:
    /// every interface, which is what the address was hardcoded to before the
    /// knob existed, so an upgrade changes nothing until someone sets it.
    ///
    /// HOST only. The port is `PORT` and nowhere else, because a variable that
    /// could carry its own port would be a second place to write one, and the
    /// two disagreeing is not a conflict anything downstream could resolve —
    /// so `load` rejects a value with a port instead of picking a winner.
    pub bind_addr: String,
    pub stmt_timeout: Duration,
    // pop long-poll (RUSTFIX item 19). Default idle wait 30s (DEFAULT_TIMEOUT); the
    // re-query interval backs off exponentially instead of a fixed poll.
    pub pop_default_timeout_ms: u64,
    /// Canonical `new` | `all`, already normalized by `normalize_subscription_mode`.
    pub default_subscription_mode: String,
    // JWT authentication (disabled by default).
    pub auth: AuthConfig,
    /// This node's name (`QUEEN_SERVER_ID` → `HOSTNAME` → random).
    pub server_id: String,
    // EMBEDDED MODE for the Kafka wire facade (server/src/kafka_facade.rs).
    // Off by default: nothing is spawned, nothing is logged, no behaviour changes.
    pub kafka_facade: KafkaFacadeConfig,
    // EMBEDDED MODE for the S3 / data-lake sink (server/src/s3_inproc.rs).
    // Off by default: nothing starts, nothing is read but the switch.
    pub s3_sink: S3SinkConfig,
    // The Postgres connectors (server/src/pg_inproc.rs). On by default where
    // the binary has them: with no connector document the manager only reads
    // an empty KV prefix every QUEEN_PG_RELOAD_MS.
    pub pg_connectors: PgConnectorsConfig,
    // Track B (PLAN_QUEEN_PROXY_CLOUD.md §5): native tenant scoping on queue
    // identity. Default OFF ⇒ every request uses config::DEFAULT_TENANT and the
    // broker behaves byte-identically to today. ON ⇒ the tenant is read from the
    // `x-queen-tenant` header (absent ⇒ default tenant; malformed ⇒ 400). The
    // broker never validates the value — it is opaque; the trust is the cell
    // network (the proxy is the only thing that can set the header).
    pub tenancy_header: bool,
    /// §11.1 — the data directory (`QUEEN_RAFT_DIR`). Carries the queue logs,
    /// the store and the IDENTITY. Boot refuses without it.
    pub raft_dir: String,
    /// §14.1 — `/health` answers `200 healthy` while the apply lag is under this
    /// (`QUEEN_RAFT_READY_LAG_MS`), else `503 settling`.
    pub raft_ready_lag_ms: u64,
    /// `/health` answers `200 healthy` only while the leader this node follows
    /// (itself, when it leads) heard from a majority of the voters within this
    /// (`QUEEN_RAFT_READY_QUORUM_MS`), else `503 settling`. 0: not checked.
    pub raft_ready_quorum_ms: u64,
    /// The disk gate: writes that grow storage are refused (`507`) once the
    /// data directory's filesystem is at least this percent used
    /// (`QUEEN_RAFT_DISK_HIGH_PCT`, default 85).
    pub raft_disk_high_pct: f64,
    /// Once the disk gate has closed, writes are accepted again below this
    /// percent (`QUEEN_RAFT_DISK_LOW_PCT`, default 80).
    pub raft_disk_low_pct: f64,
    /// The depth of the planner's bounded command channel
    /// (`QUEEN_RAFT_PLANNER_QUEUE_DEPTH`), printed at boot.
    pub raft_planner_queue_depth: usize,
    /// With tenancy ON, the ABSENCE of a `queen.kv_quota` row is a DENIAL (403
    /// `feature_gated`), not a permission (§9.4 correction 1): the tenant header is
    /// opaque and unvalidated, so a client that rotates it on every request would
    /// otherwise mint a fresh unlimited tenant each time. DERIVED from the tenancy
    /// flag so a self-hosted operator never has to understand why they should
    /// configure anything.
    pub kv_require_grant: bool,
    /// Per-tenant token bucket, evaluated before the state machine is asked, answering 429 +
    /// `Retry-After`. In the BROKER and not only in the proxy, because self-hosted and
    /// dedicated-without-proxy are real deployments and a defence that exists only in
    /// the proxy is not a defence of the product. 200 reads/s is ~20% of one core at
    /// 0,3-1 ms per PK read, and the rule being defended is that KV reads must not be
    /// able to consume more than ~10% of the backend CPU serving the log.
    pub kv_read_rate: u32,
    pub kv_read_burst: u32,
    /// 100 writes/s: every write is a durable commit (~4 ms fsync).
    pub kv_write_rate: u32,
    pub kv_write_burst: u32,
    /// KV writes inside a transaction (`once()` gates, `kv` riders), their own
    /// bucket: 10,000/s, because a gate per step runs at the app's step rate.
    pub kv_txn_write_rate: u32,
    pub kv_txn_write_burst: u32,
    /// Size cap on the per-tenant in-RAM maps (token bucket, quota cache). The cap
    /// DENIES, it does not evict (§9.4 correction 2) — eviction under an unvalidated,
    /// attacker-chosen tenant id is just a slower unbounded map. The house precedent
    /// is `handlers/mod.rs`: negatives are never cached, for exactly this reason.
    pub kv_max_tenants: usize,
    /// Release band, as a percentage of the cap. Block above the cap, release only
    /// under this — the same number and the same hysteresis as the proxy's
    /// `STORAGE_RELEASE_PERCENT` (`proxy/src/registry.rs:44`). Without a band a tenant
    /// oscillates in and out of the block on every refresh. It is for a tenant that a
    /// count found full, not for one that only looked full (`quota::Block`).
    pub kv_quota_release_percent: i64,
    /// `QUEEN_KV_QUOTA_COUNT_S`: how old, in seconds, a broker's count of a
    /// tenant's KV rows, bytes and timers may be while the tenant writes through
    /// that broker. Only a tenant with a limit on one of them is counted. Lower:
    /// what the other brokers wrote and what expired shows earlier, and every
    /// broker walks those rows more often.
    pub kv_quota_count_s: u64,
    /// The watermark, in percent of a limit (§9.3). A tenant above it is counted
    /// every `kv_quota_count_s` also while it writes nothing, and it is one of
    /// `quotaHot` in `GET /api/v1/system/kv-timers`. 80, because §14.3 point 5
    /// says that with a soft quota 80% is already late.
    pub kv_quota_hot_percent: i64,
    // --- Ephemeral queues (EPHEMERAL_QUEUES.md §3.8). RAM-class queues whose
    // contents survive nothing.
    //
    // THERE IS NO `QUEEN_EPHEMERAL_ENABLED`, and its absence is the same decision
    // the KV and timer flags were removed for (see the header of `switches.rs`):
    // the routes are registered unconditionally, so no client can ever have to ask
    // whether a cell "has ephemeral queues". Pausing the surface at runtime is a
    // kill switch, and cloud gating is a grant — neither is a boot flag.
    //
    // Every knob below is a CEILING on a resource in this process's heap, which is
    // why they read differently from the durable ones: there is no database to
    // absorb an overrun, so the bound is the only thing between a mispublishing
    // producer and the cell's memory.
    /// `QUEEN_EPHEMERAL_MAX_BYTES` (256 MiB). The cell's total ephemeral footprint;
    /// crossing it answers 503 `ephemeral_unavailable` (§1.6 rung 3). ~3% of a
    /// 2c/8 GB free cell at full burn (§10 Q2); dedicated cells raise it.
    pub ephemeral_max_bytes: i64,
    /// `QUEEN_EPHEMERAL_QUEUE_MAX_BYTES` (16 MiB) — the per-queue DEFAULT, and the
    /// ceiling a `configure` may not exceed. Both roles, one number, deliberately:
    /// a separate "max the tenant may ask for" is a knob nobody would ever set
    /// differently and a second value to keep consistent.
    pub ephemeral_queue_max_bytes: i64,
    /// `QUEEN_EPHEMERAL_QUEUE_MAX_LENGTH` (10 000) — same dual role. A byte cap
    /// alone does not bound the per-message bookkeeping (cursors, leases, attempt
    /// counts), which is what a flood of tiny messages actually consumes.
    pub ephemeral_queue_max_length: i64,
    /// `QUEEN_EPHEMERAL_LEASE_S` (30). At-least-once holds only while the owning
    /// incarnation lives (§1.3), so this is a redelivery latency, never a
    /// durability window.
    pub ephemeral_lease_s: i64,
    /// `QUEEN_EPHEMERAL_RETRY_LIMIT` (5). Exhausted attempts DROP the message and
    /// count `eph_dropped_retry` — there is no DLQ in this class (§9), and a
    /// silent infinite retry would be a poison-message loop with no exit.
    pub ephemeral_retry_limit: u32,
    /// `QUEEN_EPHEMERAL_IMPLICIT_IDLE_S` (300). How long an IMPLICIT queue may sit
    /// empty and unpolled before it is collected. Declared queues are never
    /// collected: their configuration is durable and their emptiness is normal.
    pub ephemeral_implicit_idle_s: i64,
    /// `QUEEN_EPHEMERAL_REQUIRE_GRANT`. With tenancy ON, the ABSENCE of a grant row
    /// is a DENIAL (403 `feature_gated`) and not a permission — the identical
    /// posture, and the identical derivation, as `kv_require_grant` above (§1.6
    /// rung 2 / M7). The tenant header is opaque and unvalidated, so a client that
    /// rotates it on every request would otherwise mint a fresh unlimited tenant —
    /// and on THIS class an unlimited tenant is unlimited RAM.
    pub ephemeral_require_grant: bool,
    /// `QUEEN_EPHEMERAL_RATE` / `_BURST`: per-tenant token bucket over PUSHED
    /// MESSAGES per second (§1.6 rung 2), evaluated before a single byte is
    /// charged, answering 429 + `Retry-After`. A grant row's `max_msgs_per_sec`
    /// overrides both. The default is deliberately an order of magnitude above the
    /// durable commit-bound ceiling of a free cell: this class costs a `VecDeque`
    /// push, so the rate is a runaway-producer guard and not a throughput policy.
    pub ephemeral_rate: u32,
    pub ephemeral_burst: u32,
}

/// The Kafka wire facade, run IN-PROCESS on its own runtime (kafka_inproc.rs)
/// when `QUEEN_KAFKA_EMBEDDED=true`. Every other `QUEEN_KAFKA_*` variable the
/// facade documents is read by the facade itself.
#[derive(Clone)]
pub struct KafkaFacadeConfig {
    pub enabled: bool,
    /// How long the stopping facade has to hand its registry row back.
    pub shutdown_grace_ms: u64,
}

impl KafkaFacadeConfig {
    pub(crate) fn from_env() -> KafkaFacadeConfig {
        KafkaFacadeConfig {
            enabled: env_bool("QUEEN_KAFKA_EMBEDDED", false),
            // Floored at 100ms because a grace of zero is an abort with extra steps.
            shutdown_grace_ms: env_int("QUEEN_KAFKA_SHUTDOWN_GRACE_MS", 5000).max(100) as u64,
        }
    }
}

/// The S3 / data-lake sink, run IN-PROCESS on its own runtime (s3_inproc.rs)
/// when `QUEEN_S3_EMBEDDED=true`. Every other `QUEEN_S3_*` variable is read by
/// the sink itself (connectors/queen-s3, `Config::from_env_with`).
#[derive(Clone)]
pub struct S3SinkConfig {
    pub enabled: bool,
    /// How long the stopping sink has to finish the window it is committing
    /// and give its leases back. 30 s, not the facades' 5: a stopping sink has
    /// an open window and possibly an upload in flight.
    pub shutdown_grace_ms: u64,
}

impl S3SinkConfig {
    pub(crate) fn from_env() -> S3SinkConfig {
        S3SinkConfig {
            enabled: env_bool("QUEEN_S3_EMBEDDED", false),
            // Floored at 100ms because a grace of zero is an abort with extra steps.
            shutdown_grace_ms: env_int("QUEEN_S3_SHUTDOWN_GRACE_MS", 30000).max(100) as u64,
        }
    }
}

/// The Postgres connectors' manager on this node (pg_inproc.rs),
/// `QUEEN_PG_CONNECTORS` (default true). Every other `QUEEN_PG_*` knob is read
/// by the connectors' library itself (`queen_pg::config::NodeKnobs`), strictly,
/// at boot.
#[derive(Clone)]
pub struct PgConnectorsConfig {
    #[cfg_attr(not(feature = "pg"), allow(dead_code))]
    pub enabled: bool,
    /// The variable was set to true rather than defaulted: only then does a
    /// binary built without the `pg` feature say it runs no connector.
    #[cfg_attr(feature = "pg", allow(dead_code))]
    pub requested: bool,
}

impl PgConnectorsConfig {
    fn from_env() -> PgConnectorsConfig {
        let enabled = env_bool("QUEEN_PG_CONNECTORS", true);
        let set = std::env::var("QUEEN_PG_CONNECTORS").is_ok_and(|v| !v.trim().is_empty());
        PgConnectorsConfig {
            enabled,
            requested: enabled && set,
        }
    }
}

// C++ `get_env_string` parity (config.hpp:29-33): a present-but-empty env var
// returns "" verbatim; only a genuinely-unset var falls back to the default.
// (RUSTFIX item 6 — the old `.filter(|v| !v.is_empty())` treated ""` as unset,
// which silently restored default lists e.g. for JWT_SKIP_PATHS="".)
/// Canonicalize a subscription mode to one of the two spellings the SQL actually
/// understands.
///
/// `004_log_pop.sql` matches with `COALESCE(p_sub_mode,'all') = 'new'` — an EXACT
/// string compare — so every other spelling falls through to full-backlog replay.
/// That silently broke a documented alias: the Go SDK exports
/// `SubscriptionModeNewOnly = "new-only"` ("alias for SubscriptionModeNew"), the
/// CLI advertises `all|new|new-only` in `--from-mode`, and the JS README shows
/// `.subscriptionMode('new-only')` as real usage — yet `new-only` reached the SQL
/// verbatim, missed the `= 'new'` arm, and replayed everything: the exact opposite
/// of what it advertises, on every client, with no test catching it.
///
/// Anything not recognized as "start at the tail" still resolves to `all`, which is
/// both the historical fallthrough and the safe direction (a consumer that replays
/// too much is recoverable; one that skips messages is not). That deliberately keeps
/// working the informal spellings already in the test suites, e.g. `from_beginning`.
pub(crate) fn normalize_subscription_mode(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "new" | "new-only" | "new_only" | "newonly" => "new".to_string(),
        _ => "all".to_string(),
    }
}

/// Join a bind host and a port into an authority, bracketing an IPv6 literal.
/// Unbracketed, `::1` + `6632` is `::1:6632`, which is NOT a `SocketAddr` —
/// that grammar requires the brackets — so it falls through to the name
/// resolver, where it survives only because the platform's getaddrinfo happens
/// to take a bare numeric v6 host. Bracketing keeps the bind on the parse path
/// rather than resting on that, and puts the canonical form in the boot line,
/// which is the string an operator pastes into curl. A hostname passes through
/// untouched and is resolved at bind time.
pub fn host_port(host: &str, port: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// The HTTP listener's bind host, validated. Also the mesh listener's default,
/// which is why it is a function and not an inline `env_str`.
fn http_bind_addr() -> String {
    checked_bind_addr(
        "QUEEN_BIND_ADDR",
        "PORT",
        env_str("QUEEN_BIND_ADDR", "0.0.0.0"),
    )
}

/// FATAL on a bind host that carries a port, or that is explicitly empty.
/// Both would otherwise be joined with the port into an address nothing
/// listens on, and the process would die at bind quoting a string no operator
/// ever wrote (`0.0.0.0:7000:6632`). An IP literal — v4 or v6 — or a hostname
/// is accepted here; whether the hostname RESOLVES is still the bind's problem,
/// because resolution can fail for reasons that have nothing to do with config.
/// `port_key` is the variable that owns the port for THIS listener, so the
/// message points at the right one rather than at `PORT` for the mesh.
fn checked_bind_addr(k: &str, port_key: &str, v: String) -> String {
    if v.is_empty() {
        crate::obs::fatal(format!(
            "{k} is set to the empty string — give it a host or IP, or unset it for 0.0.0.0"
        ));
    }
    if v.parse::<std::net::IpAddr>().is_err() && v.contains(':') {
        crate::obs::fatal(format!(
            "{k}={v} carries a port — set the host or IP only, the port comes from {port_key}"
        ));
    }
    v
}

fn env_str(k: &str, def: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| def.to_string())
}

// ---------------------------------------------------------------------------
// One rule for every boolean and every number setting of the broker: unset or
// empty is the documented default, and a value that is not what the setting
// holds stops the boot with the setting's name ([`check_settings`]).
//
// Numbers follow it since 2026-12-22. Until then each place parsed its own and
// kept its default for what it could not read: `QUEEN_RAFT_GROUPS=tow` ran one
// raft group and `QUEEN_RAFT_DURABLE_EVERY_MS=1s` made a checkpoint every
// 250 ms, with not a word in the log. A number outside a setting's range is
// still a number: it is clamped or replaced where it is read, as before.
//
// Booleans have ONE parser too.
//
// History: the C++ `get_env_bool` (config.hpp:11-15) accepted only the exact
// literal "true", and RUSTFIX item 6 kept that parity to stop a permissive parser
// from turning `JWT_ENABLED=1` into an accidental auth-ENABLE. But strictness with
// a silent fallback fails in the OTHER direction just as badly: `JWT_ENABLED=1`
// resolved to the `false` default, i.e. a broker running with authentication OFF
// and not a word in the log.
//
// The fix keeps the intent (no value is ever guessed into a security-relevant
// direction) while removing the silence:
//   * the common spellings are accepted, case-insensitively — true/false, 1/0,
//     yes/no, on/off (surrounding whitespace trimmed);
//   * anything else non-empty is a FATAL config error naming the variable and the
//     bad value — the default is never used to paper over a typo;
//   * unset (or present-but-empty, e.g. `JWT_ENABLED=` in a compose file) uses the
//     documented default.
// Every boolean env read in the broker routes through here, so `=on` and `=0` mean
// the same thing everywhere.
// ---------------------------------------------------------------------------

/// A setting's value by the rule above: `None` when it is unset or set to the
/// empty string (a very common way to "leave it alone" in compose/Helm), else
/// what `parse` makes of it, else an error with the setting's name. A pure
/// function, so the rule is tested without touching the process's environment.
fn resolve<T>(
    key: &str,
    raw: Option<&str>,
    expected: &str,
    parse: impl Fn(&str) -> Option<T>,
) -> Result<Option<T>, String> {
    match raw {
        Some(v) if !v.trim().is_empty() => parse(v.trim())
            .map(Some)
            .ok_or_else(|| format!("{key}=\"{v}\" is not {expected}")),
        _ => Ok(None),
    }
}

/// What a boolean is, for the error message: an operator who gets it wrong is
/// told exactly what is legal.
const A_BOOLEAN: &str = "a boolean (expected true/false, 1/0, yes/no, on/off)";

/// Pure parser: `Some(bool)` for a recognised spelling, `None` otherwise.
/// Case-insensitive, whitespace-trimmed. An empty/whitespace-only string is NOT
/// recognised here — callers treat that as "unset" (see `resolve_bool`).
pub(crate) fn parse_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

/// [`resolve`] for a boolean.
fn resolve_bool(key: &str, raw: Option<&str>, def: bool) -> Result<bool, String> {
    Ok(resolve(key, raw, A_BOOLEAN, parse_bool)?.unwrap_or(def))
}

/// Env-reading form that reports a bad value instead of aborting.
fn env_bool_checked(k: &str, def: bool) -> Result<bool, String> {
    resolve_bool(k, std::env::var(k).ok().as_deref(), def)
}

/// The call-site form: an unparseable value kills the process with a clear message
/// rather than silently resolving to `def`. [`check_settings`] has refused such a
/// value at boot, so a reader that runs later never meets one.
pub(crate) fn env_bool(k: &str, def: bool) -> bool {
    match env_bool_checked(k, def) {
        Ok(v) => v,
        Err(e) => crate::obs::fatal(e),
    }
}

/// What a number setting holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Number {
    /// A whole number from 0: [`env_u64`], [`env_usize`], [`env_positive`].
    Whole,
    /// The same, or `off`: [`env_u64_or_off`].
    WholeOrOff,
    /// A whole number, negative or not: [`env_int`].
    Signed,
    /// Any number: [`env_f64`], [`env_pct`].
    Decimal,
}

impl Number {
    /// What it is, for the error message.
    const fn expected(self) -> &'static str {
        match self {
            Number::Whole => "a whole number from 0 (digits only, no unit)",
            Number::WholeOrOff => "a whole number from 0 (digits only, no unit) or `off`",
            Number::Signed => "a whole number (digits only, no unit)",
            Number::Decimal => "a number (no unit)",
        }
    }

    fn check(self, key: &str, raw: Option<&str>) -> Result<(), String> {
        let expected = self.expected();
        match self {
            Number::Whole => resolve(key, raw, expected, whole).map(drop),
            Number::WholeOrOff => resolve(key, raw, expected, whole_or_off).map(drop),
            Number::Signed => resolve(key, raw, expected, signed).map(drop),
            Number::Decimal => resolve(key, raw, expected, decimal).map(drop),
        }
    }
}

fn whole(v: &str) -> Option<u64> {
    v.parse().ok()
}

/// `Some(None)` is `off`.
fn whole_or_off(v: &str) -> Option<Option<u64>> {
    if v.eq_ignore_ascii_case("off") {
        Some(None)
    } else {
        whole(v).map(Some)
    }
}

fn signed(v: &str) -> Option<i64> {
    v.parse().ok()
}

/// `nan` and `inf` parse, and are no setting's value.
fn decimal(v: &str) -> Option<f64> {
    v.parse().ok().filter(|n: &f64| n.is_finite())
}

/// [`resolve`] on the environment; a value that is not one ends the process, as
/// for [`env_bool`].
fn env_number<T>(k: &str, number: Number, parse: impl Fn(&str) -> Option<T>) -> Option<T> {
    match resolve(
        k,
        std::env::var(k).ok().as_deref(),
        number.expected(),
        parse,
    ) {
        Ok(v) => v,
        Err(e) => crate::obs::fatal(e),
    }
}

/// A whole number from 0; `None` when unset or empty.
pub(crate) fn env_u64(k: &str) -> Option<u64> {
    env_number(k, Number::Whole, whole)
}

/// [`env_u64`] as a size.
pub(crate) fn env_usize(k: &str) -> Option<usize> {
    env_u64(k).map(|n| usize::try_from(n).unwrap_or(usize::MAX))
}

/// [`env_u64`] for a setting that `0` is no value of: `def` then too, and for a
/// number `T` cannot hold.
pub(crate) fn env_positive<T: TryFrom<u64>>(k: &str, def: T) -> T {
    positive(env_u64(k), def)
}

fn positive<T: TryFrom<u64>>(n: Option<u64>, def: T) -> T {
    n.filter(|n| *n > 0)
        .and_then(|n| T::try_from(n).ok())
        .unwrap_or(def)
}

/// A whole number from 0 (`Some(Some(n))`) or `off` (`Some(None)`).
pub(crate) fn env_u64_or_off(k: &str) -> Option<Option<u64>> {
    env_number(k, Number::WholeOrOff, whole_or_off)
}

/// A whole number, negative or not; unset or empty, `def`.
pub(crate) fn env_int(k: &str, def: i64) -> i64 {
    env_number(k, Number::Signed, signed).unwrap_or(def)
}

/// A number; `None` when unset or empty.
pub(crate) fn env_f64(k: &str) -> Option<f64> {
    env_number(k, Number::Decimal, decimal)
}

/// A percentage; unset, empty or outside [`is_pct`], `def`.
pub(crate) fn env_pct(k: &str, def: f64) -> f64 {
    env_f64(k).filter(|v| is_pct(*v)).unwrap_or(def)
}

/// The range a percentage setting accepts (NaN is outside it).
pub(crate) fn is_pct(v: f64) -> bool {
    (1.0..=100.0).contains(&v)
}

/// `QUEEN_MAX_BODY_BYTES` (default 64 MiB): the largest body a client may send,
/// and so the largest command one node forwards to another.
pub(crate) fn max_body_bytes() -> usize {
    env_usize("QUEEN_MAX_BODY_BYTES").unwrap_or(64 * 1024 * 1024)
}

/// Render a secret for the startup config block: never the value, only whether it
/// is set and how long it is (enough to tell "I forgot to mount the secret" from
/// "I mounted the wrong one" without putting key material in a log shipper).
fn mask(secret: &str) -> String {
    if secret.is_empty() {
        "<unset>".to_string()
    } else {
        format!("<set:{} chars>", secret.chars().count())
    }
}

pub fn log_effective(cfg: &Config) {
    tracing::info!(
        target: "boot",
        version = crate::VERSION,
        port = %cfg.port,
        bind = %cfg.bind_addr,
        server_id = %cfg.server_id,
        stmt_timeout_ms = cfg.stmt_timeout.as_millis() as u64,
        max_body_bytes = %env_str("QUEEN_MAX_BODY_BYTES", "<default>"),
        "config: server"
    );
    tracing::info!(
        target: "boot",
        data_dir = %cfg.raft_dir,
        ready_lag_ms = cfg.raft_ready_lag_ms,
        ready_quorum_ms = cfg.raft_ready_quorum_ms,
        disk_high_pct = cfg.raft_disk_high_pct,
        disk_low_pct = cfg.raft_disk_low_pct,
        planner_queue_depth = cfg.raft_planner_queue_depth,
        "config: storage"
    );
    tracing::info!(
        target: "boot",
        enabled = cfg.auth.enabled,
        report_only = cfg.auth.report_only,
        algorithm = %cfg.auth.algorithm,
        secret = %mask(&cfg.auth.secret),
        public_key = %mask(&cfg.auth.public_key),
        jwks_url = %cfg.auth.jwks_url,
        issuer = %cfg.auth.issuer,
        audience = %cfg.auth.audience,
        clock_skew_s = cfg.auth.clock_skew_seconds,
        skip_paths = ?cfg.auth.skip_paths,
        "config: auth"
    );
    match (cfg.auth.enabled, cfg.auth.report_only) {
        (true, true) => tracing::warn!(
            target: "boot",
            "JWT_REPORT_ONLY=true: a call whose token does not pass is counted \
             (queen_auth_failures_total) and logged, and SERVED. Set it to false to refuse them"
        ),
        (false, true) => tracing::warn!(
            target: "boot",
            "JWT_REPORT_ONLY=true does nothing without JWT_ENABLED=true: no token is checked"
        ),
        _ => {}
    }
    if cfg.kafka_facade.enabled {
        tracing::info!(
            target: "boot",
            shutdown_grace_ms = cfg.kafka_facade.shutdown_grace_ms,
            "config: kafka_facade"
        );
    }
    if cfg.s3_sink.enabled {
        tracing::info!(
            target: "boot",
            shutdown_grace_ms = cfg.s3_sink.shutdown_grace_ms,
            "config: s3_sink"
        );
    }
    tracing::info!(
        target: "boot",
        encryption_key = %mask(&env_str("QUEEN_ENCRYPTION_KEY", "")),
        tenancy_header = cfg.tenancy_header,
        "config: security"
    );
    tracing::info!(
        target: "boot",
        kv_require_grant = cfg.kv_require_grant,
        kv_rate = %format!(
            "{}r/{}rb/{}w/{}wb/{}tw/{}twb",
            cfg.kv_read_rate, cfg.kv_read_burst, cfg.kv_write_rate, cfg.kv_write_burst,
            cfg.kv_txn_write_rate, cfg.kv_txn_write_burst),
        kv_max_tenants = cfg.kv_max_tenants,
        kv_max_value_bytes = crate::rsm::planner::kv::max_value_bytes(),
        kv_quota = %format!(
            "release {}% / hot above {}% / count every {}s",
            cfg.kv_quota_release_percent, cfg.kv_quota_hot_percent, cfg.kv_quota_count_s),
        "config: kv_timers"
    );
    // EPHEMERAL_QUEUES.md §3.8: the three CEILINGS — the only feature in the
    // broker whose overrun is paid in RAM rather than in disk or latency.
    tracing::info!(
        target: "boot",
        eph_max_bytes = cfg.ephemeral_max_bytes,
        eph_queue = %format!(
            "{}B/{}msgs",
            cfg.ephemeral_queue_max_bytes, cfg.ephemeral_queue_max_length),
        eph_lease_s = cfg.ephemeral_lease_s,
        eph_retry_limit = cfg.ephemeral_retry_limit,
        eph_implicit_idle_s = cfg.ephemeral_implicit_idle_s,
        eph_require_grant = cfg.ephemeral_require_grant,
        eph_rate = %format!("{}/{}burst msgs/s", cfg.ephemeral_rate, cfg.ephemeral_burst),
        "config: ephemeral"
    );
    tracing::info!(
        target: "boot",
        level = %env_str("RUST_LOG", &env_str("LOG_LEVEL", "info")),
        json = env_bool("QUEEN_LOG_JSON", false),
        "config: logging"
    );
    warn_removed();
}

/// Name the settings that are set and that this version no longer reads.
pub(crate) fn warn_removed() {
    let removed = removed_of(|k| std::env::var_os(k).is_some());
    if !removed.is_empty() {
        tracing::warn!(
            target: "boot",
            settings = %removed.join(", "),
            "config: set, but no longer read by this version; they change nothing and can be removed"
        );
    }
}

/// Every boolean setting of the broker, here or where it is used: whatever
/// reads it, and whenever, a value that is not a boolean stops the boot
/// ([`check_settings`]). A new one goes through [`env_bool`] and into this list
/// (`every_boolean_setting_is_checked_at_boot` below fails without).
const BOOL_KEYS: &[&str] = &[
    "JWT_ENABLED",
    "JWT_REPORT_ONLY",
    "QUEEN_CONSUME_CHECKPOINT_EAGER",
    "QUEEN_CONSUME_FAST",
    "QUEEN_DEBUG_MALLINFO",
    "QUEEN_EPHEMERAL_REQUIRE_GRANT",
    "QUEEN_EXIT_ON_STORAGE_ERROR",
    "QUEEN_FEED_ON_LEADER",
    "QUEEN_KAFKA_EMBEDDED",
    "QUEEN_KV_REQUIRE_GRANT",
    "QUEEN_KV_TRUSTED_PROXY",
    "QUEEN_LINK_STANDBY",
    "QUEEN_LOG_JSON",
    "QUEEN_PARTITION_CLEANUP_ENABLED",
    "QUEEN_PG_CONNECTORS",
    "QUEEN_PROXY_EMBEDDED",
    "QUEEN_PUSH_FORWARD_STORED",
    "QUEEN_QLOG_DIRX",
    "QUEEN_QLOG_HASH_SIDECARS",
    "QUEEN_RAFT_ANSWER_AT_COMMIT",
    "QUEEN_RAFT_CLIENT_OFFLOAD",
    "QUEEN_RAFT_CYCLE_TRACE",
    "QUEEN_RAFT_DEDUP_FRONT",
    "QUEEN_RAFT_FOLLOWER_ANSWER_AT_DONE",
    "QUEEN_RAFT_GROUP_PORTS",
    "QUEEN_RAFT_JOIN",
    "QUEEN_RAFT_KEEP_OVERLAY_VERIFY",
    "QUEEN_RAFT_METRICS",
    "QUEEN_RAFT_ROWS_WINDOW",
    "QUEEN_RESTORED",
    "QUEEN_S3_EMBEDDED",
    "QUEEN_SINGLE_NODE_CROSS_STEPS",
    "QUEEN_STORE_CACHE",
    "QUEEN_STORE_MIGRATE",
    "QUEEN_STORE_VERIFY",
    "QUEEN_STORE_VERIFY_READS",
    "QUEEN_TENANCY_HEADER",
];

/// Settings a node up to 2.12 read and this one does not: what each could turn
/// off is always on, or the storage it chose is gone. One that is still set
/// changes nothing, and the boot says so ([`warn_removed`]), so that nobody
/// goes on trusting it.
const REMOVED_KEYS: &[&str] = &[
    "QUEEN_QLOG_PRECREATE",
    "QUEEN_QLOG_RECLAIM",
    "QUEEN_RAFT_APPLY_AHEAD",
    "QUEEN_RAFT_APPLY_WRITERS",
    "QUEEN_RAFT_BATCH_COUNTERS",
    "QUEEN_RAFT_BUCKETS",
    "QUEEN_RAFT_CHECKPOINT_ASYNC",
    "QUEEN_RAFT_DRAIN_GREEDY",
    "QUEEN_RAFT_DRAIN_LANE",
    "QUEEN_RAFT_DRIVER_NOTIFY",
    "QUEEN_RAFT_DURABLE_ASYNC",
    "QUEEN_RAFT_DURABLE_EVERY_BYTES",
    "QUEEN_RAFT_FWD_BATCH",
    "QUEEN_RAFT_KEEP_OVERLAY",
    "QUEEN_RAFT_LOG_SEGMENT_BYTES",
    "QUEEN_RAFT_MULTIPUSH",
    "QUEEN_RAFT_PIPELINED_PLANNING",
    "QUEEN_RAFT_PROPOSE_ENTRY",
    "QUEEN_RAFT_PUSH_PRIORITY",
    "QUEEN_RAFT_QLOG",
    "QUEEN_RAFT_RETENTION_SCAN",
    "QUEEN_RAFT_SEG_BUFFERED",
    "QUEEN_RAFT_STREAM_APPEND",
    "QUEEN_RAFT_WIRE_ZSTD",
    "QUEEN_RAFT_WRITER_PIPELINE",
];

/// The settings of [`REMOVED_KEYS`] that `set` says are set.
fn removed_of(set: impl Fn(&str) -> bool) -> Vec<&'static str> {
    REMOVED_KEYS.iter().copied().filter(|k| set(k)).collect()
}

/// Every number setting of the broker and what it holds, checked at boot as the
/// booleans are. A new one goes through a reader above and into this list (the
/// test `every_number_setting_is_checked_at_boot` fails without).
const NUMBER_KEYS: &[(&str, Number)] = &[
    ("DEFAULT_TIMEOUT", Number::Signed),
    ("JWT_CLOCK_SKEW", Number::Signed),
    ("JWT_JWKS_REFRESH_INTERVAL", Number::Signed),
    ("JWT_JWKS_TIMEOUT_MS", Number::Signed),
    ("METRICS_FLUSH_MS", Number::Whole),
    ("PARTITION_CLEANUP_DAYS", Number::Whole),
    ("PARTITION_CLEANUP_SECONDS", Number::Whole),
    ("POP_DEFAULT_TIMEOUT_MS", Number::Signed),
    ("QUEEN_ADVICE_COPY_MBPS", Number::Decimal),
    ("QUEEN_ADVICE_CROSS_LINE", Number::Decimal),
    ("QUEEN_ADVICE_HOT_MINUTES", Number::Decimal),
    ("QUEEN_ADVICE_HOT_PCT", Number::Decimal),
    ("QUEEN_ANSWER_BUDGET_FREE_PCT", Number::Whole),
    ("QUEEN_ANSWER_BUDGET_MB", Number::Whole),
    ("QUEEN_ASK_BODY_BUDGET_MB", Number::Whole),
    ("QUEEN_BODY_FREE_KB", Number::Whole),
    ("QUEEN_BOOT_MIN_FREE_MB", Number::Whole),
    ("QUEEN_BOOT_WAIT_S", Number::Whole),
    ("QUEEN_CATALOG_FOUND_WAIT_S", Number::Whole),
    ("QUEEN_CHUNKED_BODY_MAX_KB", Number::Whole),
    ("QUEEN_CONNECTORS_MAX", Number::Whole),
    ("QUEEN_CONSUME_CHECKPOINT_MS", Number::Whole),
    ("QUEEN_CONSUME_IDLE_UNLOAD_S", Number::Whole),
    ("QUEEN_CONSUME_LEADER_LEASE_MS", Number::Whole),
    ("QUEEN_CONSUME_LOADS_MAX", Number::Whole),
    ("QUEEN_CONSUME_LOAD_RESERVE_MB", Number::Whole),
    ("QUEEN_CONSUME_ROWS_PER_COMMAND", Number::Whole),
    ("QUEEN_CONSUME_TXN_TTL_MS", Number::Whole),
    ("QUEEN_CROSS_STEP_PART_MAX_BYTES", Number::Whole),
    ("QUEEN_CROSS_STEP_WAIT_S", Number::Whole),
    ("QUEEN_DASH_EXACT_PARTITIONS", Number::Whole),
    ("QUEEN_DASH_MAX_QUEUE_ROWS", Number::Whole),
    ("QUEEN_DASH_NODE_RETENTION_H", Number::Whole),
    ("QUEEN_DASH_QUEUE_RETENTION_H", Number::Whole),
    ("QUEEN_DASH_SAMPLE_PER_S", Number::Whole),
    ("QUEEN_DASH_SIZES_MAX", Number::Whole),
    ("QUEEN_DATA_READS_MAX", Number::Whole),
    ("QUEEN_DLQ_MAX_AGE_S", Number::Whole),
    ("QUEEN_DLQ_MAX_BYTES_PER_QUEUE", Number::Whole),
    ("QUEEN_DLQ_MAX_BYTES_TOTAL", Number::Whole),
    ("QUEEN_DLQ_MAX_ROWS_PER_QUEUE", Number::Whole),
    ("QUEEN_DRAIN_BODY_BUDGET_MB", Number::Whole),
    ("QUEEN_EPHEMERAL_BURST", Number::Signed),
    ("QUEEN_EPHEMERAL_IMPLICIT_IDLE_S", Number::Signed),
    ("QUEEN_EPHEMERAL_IMPLICIT_TTL_S", Number::Signed),
    ("QUEEN_EPHEMERAL_LEASE_S", Number::Signed),
    ("QUEEN_EPHEMERAL_MAX_BYTES", Number::Signed),
    ("QUEEN_EPHEMERAL_MAX_QUEUES", Number::Signed),
    ("QUEEN_EPHEMERAL_MEMBER_TTL_MS", Number::Whole),
    ("QUEEN_EPHEMERAL_POP_MAX_BYTES", Number::Signed),
    ("QUEEN_EPHEMERAL_QUEUE_MAX_BYTES", Number::Signed),
    ("QUEEN_EPHEMERAL_QUEUE_MAX_LENGTH", Number::Signed),
    ("QUEEN_EPHEMERAL_RATE", Number::Signed),
    ("QUEEN_EPHEMERAL_RETRY_LIMIT", Number::Signed),
    ("QUEEN_FETCH_CEILING_BYTES", Number::Whole),
    ("QUEEN_FETCH_MAX_BYTES", Number::Whole),
    ("QUEEN_FETCH_READ_MS", Number::Whole),
    ("QUEEN_FETCH_TOPIC_WAKE_MS", Number::Whole),
    ("QUEEN_HEAVY_READS_MAX", Number::Whole),
    ("QUEEN_HTTP_BODY_STALL_MS", Number::Whole),
    ("QUEEN_HTTP_HEADER_READ_TIMEOUT_MS", Number::Whole),
    ("QUEEN_HTTP_WRITE_STALL_MS", Number::Whole),
    ("QUEEN_KAFKA_SHUTDOWN_GRACE_MS", Number::Signed),
    ("QUEEN_KAFKA_THREADS", Number::Whole),
    ("QUEEN_KV_MAX_KEYS_PER_CALL", Number::Whole),
    ("QUEEN_KV_MAX_OPS_PER_CALL", Number::Whole),
    ("QUEEN_KV_MAX_TENANTS", Number::Signed),
    ("QUEEN_KV_MAX_VALUE_BYTES", Number::Whole),
    ("QUEEN_KV_QUOTA_COUNT_S", Number::Signed),
    ("QUEEN_KV_QUOTA_HOT_PERCENT", Number::Signed),
    ("QUEEN_KV_QUOTA_RELEASE_PERCENT", Number::Signed),
    ("QUEEN_KV_READ_BURST", Number::Signed),
    ("QUEEN_KV_READ_RATE", Number::Signed),
    ("QUEEN_KV_TXN_WRITE_BURST", Number::Signed),
    ("QUEEN_KV_TXN_WRITE_RATE", Number::Signed),
    ("QUEEN_KV_WRITE_BURST", Number::Signed),
    ("QUEEN_KV_WRITE_RATE", Number::Signed),
    ("QUEEN_LANES", Number::Whole),
    ("QUEEN_LINK_HOLD_DISK_PCT", Number::Decimal),
    ("QUEEN_LINK_HOLD_S", Number::Whole),
    ("QUEEN_LINK_PIPELINE", Number::Whole),
    ("QUEEN_LIST_READ_TIMEOUT_MS", Number::Whole),
    ("QUEEN_MAX_BODY_BYTES", Number::Whole),
    ("QUEEN_MAX_CONNECTIONS", Number::Whole),
    ("QUEEN_MAX_DEDUP_WINDOW_S", Number::Whole),
    ("QUEEN_MAX_HEADERS", Number::Whole),
    ("QUEEN_MAX_HEADER_BYTES", Number::Whole),
    ("QUEEN_MAX_PARKED_POPS", Number::Whole),
    ("QUEEN_MAX_READERS_PER_QUEUE", Number::Whole),
    ("QUEEN_MAX_SOURCES_PER_QUEUE", Number::Whole),
    ("QUEEN_MEMGUARD_HARD_PCT", Number::Whole),
    ("QUEEN_MEMGUARD_HOLD_MS", Number::Whole),
    ("QUEEN_MEMGUARD_SOFT_PCT", Number::Whole),
    ("QUEEN_MEMORY_LIMIT_BYTES", Number::Whole),
    ("QUEEN_MESSAGES_MAX_OFFSET", Number::Whole),
    ("QUEEN_METRICS_GROUP_LAG_MAX_CURSORS", Number::Whole),
    ("QUEEN_MOVE_FREEZE_MAX_MS", Number::Whole),
    ("QUEEN_MOVE_KEEP_S", Number::Whole),
    ("QUEEN_MOVE_PAGE_BYTES", Number::Whole),
    ("QUEEN_MOVE_STEPS_WAIT_MS", Number::Whole),
    ("QUEEN_NAMESPACE_GROUPS", Number::Whole),
    ("QUEEN_PLANNER_THREADS", Number::Whole),
    ("QUEEN_POP_MAX_BATCH", Number::Whole),
    ("QUEEN_POP_MAX_BYTES", Number::Whole),
    ("QUEEN_POP_PIECE_BYTES", Number::Whole),
    ("QUEEN_POP_PIECE_STALL_MS", Number::Whole),
    ("QUEEN_PUSH_MAX_ITEMS", Number::Whole),
    ("QUEEN_QLOG_COMPACT_MIN_DEAD_PCT", Number::Whole),
    ("QUEEN_QLOG_DROP_BEHIND_MB", Number::Whole),
    ("QUEEN_QLOG_FSYNC_THREADS", Number::Whole),
    ("QUEEN_QLOG_HASH_SIDECARS_HOLD_MB", Number::Whole),
    ("QUEEN_QLOG_LANES", Number::Whole),
    ("QUEEN_QLOG_READ_AHEAD_MB", Number::Whole),
    ("QUEEN_QLOG_RECLAIM_BOOST", Number::Whole),
    ("QUEEN_QLOG_REWRITE_GRACE_MS", Number::Whole),
    ("QUEEN_QLOG_SEAL_AGE_S", Number::Whole),
    ("QUEEN_QLOG_SHARDS", Number::Whole),
    ("QUEEN_QLOG_WRITE_THREADS", Number::Whole),
    ("QUEEN_QUEUE_DELETE_EXTRA_PAGES", Number::Whole),
    ("QUEEN_QUEUE_DELETE_HOLD_MS", Number::Whole),
    ("QUEEN_RAFT_ADMIT_FWD_HOLD_MS", Number::Whole),
    ("QUEEN_RAFT_ADMIT_HOLD_MS", Number::Whole),
    ("QUEEN_RAFT_ADMIT_MAX_MB", Number::Whole),
    ("QUEEN_RAFT_APPLY_SHARDS", Number::Whole),
    ("QUEEN_RAFT_APPLY_SHARD_MIN", Number::Whole),
    ("QUEEN_RAFT_APPLY_WARM_THREADS", Number::Whole),
    ("QUEEN_RAFT_AUTOPILOT_BATCH_MAX", Number::Whole),
    ("QUEEN_RAFT_AUTOPILOT_BATCH_MIN", Number::Whole),
    ("QUEEN_RAFT_AUTOPILOT_DRAIN_MS", Number::Whole),
    ("QUEEN_RAFT_BATCH_MAX_BYTES", Number::Whole),
    ("QUEEN_RAFT_BATCH_MAX_CMDS", Number::Whole),
    ("QUEEN_RAFT_CHECKPOINT_FLUSH_STEP_MB", Number::Whole),
    ("QUEEN_RAFT_CLUSTER_VERSION_MS", Number::Whole),
    ("QUEEN_RAFT_COMMAND_QUEUE_DEPTH", Number::Whole),
    ("QUEEN_RAFT_COMMIT_LAG_MAX", Number::Whole),
    ("QUEEN_RAFT_DEDUP_FRONT_MB", Number::Whole),
    ("QUEEN_RAFT_DEDUP_FRONT_QUIET_S", Number::Whole),
    ("QUEEN_RAFT_DISK_CHECK_MS", Number::Signed),
    ("QUEEN_RAFT_DISK_CRITICAL_PCT", Number::Decimal),
    ("QUEEN_RAFT_DISK_HIGH_PCT", Number::Decimal),
    ("QUEEN_RAFT_DISK_LOW_PCT", Number::Decimal),
    ("QUEEN_RAFT_DURABLE_EVERY_MS", Number::Whole),
    ("QUEEN_RAFT_DURABLE_PHASE_MS", Number::WholeOrOff),
    ("QUEEN_RAFT_ELECTION_MS", Number::Whole),
    ("QUEEN_RAFT_ENTRY_MAX_BYTES", Number::Whole),
    ("QUEEN_RAFT_FWD_BATCH_KB", Number::Whole),
    ("QUEEN_RAFT_FWD_DRAIN_INFLIGHT_MB", Number::Whole),
    ("QUEEN_RAFT_FWD_INFLIGHT", Number::Whole),
    ("QUEEN_RAFT_FWD_INFLIGHT_MB", Number::Whole),
    ("QUEEN_RAFT_FWD_LINGER_US", Number::Whole),
    ("QUEEN_RAFT_FWD_STREAMS", Number::Whole),
    ("QUEEN_RAFT_GROUPS", Number::Whole),
    ("QUEEN_RAFT_HEARTBEAT_MS", Number::Whole),
    ("QUEEN_RAFT_KV_SWEEP_LIMIT", Number::Whole),
    ("QUEEN_RAFT_KV_SWEEP_MS", Number::Whole),
    ("QUEEN_RAFT_LOG_CACHE_MB", Number::Whole),
    ("QUEEN_RAFT_LOG_KEEP", Number::Whole),
    ("QUEEN_RAFT_MAP_BYTES", Number::Whole),
    ("QUEEN_RAFT_MAX_CLOCK_SKEW_MS", Number::Whole),
    ("QUEEN_RAFT_MEMBER_HEALTH_MS", Number::Whole),
    ("QUEEN_RAFT_MEMBER_HOLD_DISK_PCT", Number::Decimal),
    ("QUEEN_RAFT_MEMBER_HOLD_S", Number::Whole),
    ("QUEEN_RAFT_PIPELINE", Number::Whole),
    ("QUEEN_RAFT_PLANNER_QUEUE_DEPTH", Number::Signed),
    ("QUEEN_RAFT_PLAN_MAX_MS", Number::Whole),
    ("QUEEN_RAFT_PLAN_NICE", Number::Signed),
    ("QUEEN_RAFT_POP_PARK_RECHECK_MS", Number::Whole),
    ("QUEEN_RAFT_POP_REPLY_MARGIN_MS", Number::Signed),
    ("QUEEN_RAFT_POP_SUBMIT_MIN_MS", Number::Whole),
    ("QUEEN_RAFT_PROMOTE_MAX_LAG", Number::Whole),
    ("QUEEN_RAFT_PROPOSE_MS", Number::Whole),
    ("QUEEN_RAFT_PURGE_HOLD_S", Number::Whole),
    ("QUEEN_RAFT_QLOG_FD_CACHE", Number::Whole),
    ("QUEEN_RAFT_QLOG_HASH_CACHE_MB", Number::Whole),
    ("QUEEN_RAFT_QLOG_PREALLOC_KB", Number::Whole),
    ("QUEEN_RAFT_QLOG_PREALLOC_MIN_SYNCS", Number::Whole),
    ("QUEEN_RAFT_QLOG_ZSTD_LEVEL", Number::Signed),
    ("QUEEN_RAFT_QLOG_ZSTD_THREADS", Number::Whole),
    ("QUEEN_RAFT_READY_LAG_ENTRIES", Number::Whole),
    ("QUEEN_RAFT_READY_LAG_MS", Number::Signed),
    ("QUEEN_RAFT_READY_QUORUM_MS", Number::Signed),
    ("QUEEN_RAFT_REQUEST_EXPIRE_FAST_MS", Number::Whole),
    ("QUEEN_RAFT_REQUEST_ID_WINDOW_S", Number::Whole),
    ("QUEEN_RAFT_RETENTION_SCAN_PER_S", Number::Whole),
    ("QUEEN_RAFT_RETENTION_VISIT", Number::Whole),
    ("QUEEN_RAFT_RETENTION_VISIT_TOTAL", Number::Whole),
    ("QUEEN_RAFT_RPC_POOL", Number::Whole),
    ("QUEEN_RAFT_RT_THREADS", Number::Whole),
    ("QUEEN_RAFT_SEGMENT_BYTES", Number::Whole),
    ("QUEEN_RAFT_SLOW_COMMAND_MS", Number::Whole),
    ("QUEEN_RAFT_SNAPSHOT_BYTES_PER_S", Number::Whole),
    ("QUEEN_RAFT_STORE_COMMIT_ENTRIES", Number::Whole),
    ("QUEEN_RAFT_STORE_COMMIT_MS", Number::Whole),
    ("QUEEN_RAFT_STREAM_INFLIGHT_MB", Number::Whole),
    ("QUEEN_RAFT_SYNC_AHEAD", Number::Whole),
    ("QUEEN_RAFT_TIMER_FIRE_BATCH", Number::Whole),
    ("QUEEN_RAFT_TIMER_FIRE_MAX_BYTES", Number::Whole),
    ("QUEEN_RAFT_TIMER_TICK_MS", Number::Whole),
    ("QUEEN_RAFT_TIMING_LOG_MS", Number::Whole),
    ("QUEEN_RAFT_TRACE_MAP_BYTES", Number::Whole),
    ("QUEEN_RAFT_TRACE_RETENTION_S", Number::Whole),
    ("QUEEN_RAFT_TRACE_TRIM_LIMIT", Number::Whole),
    ("QUEEN_RAFT_TXN_WINDOW_MIN_S", Number::Whole),
    ("QUEEN_READ_PAGE_MAX_BYTES", Number::Whole),
    ("QUEEN_S3_SHUTDOWN_GRACE_MS", Number::Signed),
    ("QUEEN_S3_THREADS", Number::Whole),
    ("QUEEN_SMALL_BODY_MAX_KB", Number::Whole),
    ("QUEEN_STMT_TIMEOUT_MS", Number::Signed),
    ("QUEEN_STORE_CACHE_BYTES", Number::Whole),
    ("QUEEN_STORE_CACHE_MB", Number::Whole),
    ("QUEEN_STORE_REPACK_EVERY_S", Number::Whole),
    ("QUEEN_STORE_REPACK_ROWS_PER_S", Number::Whole),
    ("QUEEN_STORE_SCRUB_EVERY_S", Number::Whole),
    ("QUEEN_STORE_SCRUB_ROWS_PER_S", Number::Whole),
    ("QUEEN_STREAMS_MAX_STATE_BYTES", Number::Whole),
    ("QUEEN_STREAMS_MAX_STATE_OPS", Number::Whole),
    ("QUEEN_STREAMS_STATE_TTL_S", Number::Signed),
    ("QUEEN_SWEEPER_BACKOFF_MAX_MS", Number::Whole),
    ("QUEEN_SWEEPER_BACKOFF_MIN_MS", Number::Whole),
    ("QUEEN_SWEEPER_MAX_ATTEMPTS", Number::Whole),
    ("QUEEN_SWEEPER_TRANSIENT_BACKOFF_MS", Number::Whole),
    ("QUEEN_TEST_FSYNC_DELAY_MS", Number::Whole),
    ("QUEEN_TIMERS_MAX_HORIZON_S", Number::Whole),
    ("QUEEN_TIMERS_MAX_OPS_PER_CALL", Number::Whole),
    ("QUEEN_TIMERS_MAX_PAYLOAD_BYTES", Number::Whole),
    ("QUEEN_TRACE_MAX_BYTES", Number::Whole),
    ("QUEEN_WARM_CONCURRENCY", Number::Whole),
    ("QUEEN_WHERE_MAX_CONDITIONS", Number::Whole),
    ("QUEEN_WHERE_MAX_IN", Number::Whole),
    ("RETENTION_BATCH_SIZE", Number::Whole),
    ("RETENTION_INTERVAL", Number::Whole),
];

/// The settings whose value is not what they hold, all in one message. The
/// binary exits on it ([`load`]); the embedded library, which must not end its
/// host, answers `StartError::Config`.
pub(crate) fn check_settings() -> Result<(), String> {
    check_settings_of(|k| std::env::var(k).ok())
}

fn check_settings_of(value: impl Fn(&str) -> Option<String>) -> Result<(), String> {
    let bools = BOOL_KEYS
        .iter()
        .filter_map(|k| resolve_bool(k, value(k).as_deref(), false).err());
    let numbers = NUMBER_KEYS
        .iter()
        .filter_map(|(k, number)| number.check(k, value(k).as_deref()).err());
    let wrong: Vec<String> = bools.chain(numbers).collect();
    if wrong.is_empty() {
        Ok(())
    } else {
        Err(wrong.join("; "))
    }
}

pub fn load() -> Config {
    if let Err(wrong) = check_settings() {
        crate::obs::fatal(wrong);
    }

    let tenancy_header = env_bool("QUEEN_TENANCY_HEADER", false);
    // §9.4 correction 4. `tenant.rs` is explicit that with the header on, the tenant
    // is OPAQUE and validated against nothing — the trust is the cell network. With
    // KV on top of that, a client rotating the header per request gets a fresh key
    // space, a fresh (unlimited) quota lookup and a permanent entry in the broker's
    // maps, on a deployment the design itself calls real (self-hosted / dedicated
    // with no proxy). So the combination requires the operator to STATE that a proxy
    // sets the header, and the boot dies otherwise: a safety interlock must fail
    // closed, and `env_bool` already treats a typo as fatal for the same reason.
    // The unsafe thing here is NOT the KV surface, it is an opaque tenant identity
    // that nothing validates. KV only made it visible, because it is the first
    // surface addressable purely BY NAME.
    //
    // So the interlock is KEYED ON THE TENANCY MODE ALONE. It used to also test the
    // KV flag; with that flag gone the requirement is simply unconditional for anyone
    // running with the header, which is the honest shape it always had: choosing
    // QUEEN_TENANCY_HEADER=1 IS the assertion that a proxy in front sets the header
    // and strips the client's, and a deployment that cannot assert it is not a
    // deployment missing a feature, it is a deployment with an open door.
    //
    // FATAL, and there is no third option to offer. There is no longer a flag that
    // could switch KV off to make this safe — and there should not be: "the engine is
    // missing on some cells" is worse than a boot that tells you which env to set. If
    // an operator genuinely has to take the KV surface down on a live cell, that is
    // the RUNTIME kill switch (`switches.rs`, `kv_enabled` in `queen.system_state`,
    // POST /api/v1/system/kv-timers), which is a different instrument for a different
    // situation and does not make an unvalidated tenant header safe anyway.
    if tenancy_header && !env_bool("QUEEN_KV_TRUSTED_PROXY", false) {
        crate::obs::fatal(
            "QUEEN_TENANCY_HEADER=1 without QUEEN_KV_TRUSTED_PROXY=1: the tenant header \
             is opaque and validated against nothing, so any caller could read and write \
             another tenant's KV state BY NAME. Set QUEEN_KV_TRUSTED_PROXY=1 to affirm \
             that a proxy in front sets x-queen-tenant and strips the client's. If you \
             cannot affirm that, do not run with QUEEN_TENANCY_HEADER=1 — the KV surface \
             is part of the engine and cannot be switched off at boot to make an \
             unvalidated tenant identity safe (an operator pausing KV on a running cell \
             wants the runtime kill switch: POST /api/v1/system/kv-timers)",
        );
    }

    Config {
        port: env_str("PORT", "6632"),
        bind_addr: http_bind_addr(),
        stmt_timeout: Duration::from_millis(env_int("QUEEN_STMT_TIMEOUT_MS", 30000) as u64),
        // RUSTFIX item 19: honor DEFAULT_TIMEOUT (C++ name) first, then
        // POP_DEFAULT_TIMEOUT_MS, then 30000 — not the old 2000.
        pop_default_timeout_ms: env_int("DEFAULT_TIMEOUT", env_int("POP_DEFAULT_TIMEOUT_MS", 30000))
            .max(1) as u64,
        // Subscription mode applied when a pop names a consumer group but does NOT
        // send subscriptionMode. `new` = the group starts at the tail; `all` = it
        // replays the whole retained backlog.
        //
        // Two things happened here. The C++ broker honored DEFAULT_SUBSCRIPTION_MODE
        // and the shipped charts set it to `new`; the Rust port dropped the env var
        // (this file had no "subscription" in it at all) AND hardcoded the
        // per-request default to `all`. So a chart that still says `new` was
        // silently serving `all`, and the first group created after traffic resumed
        // replayed from the start. This restores the env var — same treatment as
        // DEFAULT_TIMEOUT above — and makes `new` the default it always claimed to
        // be. Set DEFAULT_SUBSCRIPTION_MODE=all to get the old Rust behavior back
        // without a rebuild.
        default_subscription_mode: normalize_subscription_mode(&env_str(
            "DEFAULT_SUBSCRIPTION_MODE",
            "new",
        )),
        auth: AuthConfig::from_env(),
        server_id: resolve_server_id(),
        kafka_facade: KafkaFacadeConfig::from_env(),
        s3_sink: S3SinkConfig::from_env(),
        pg_connectors: PgConnectorsConfig::from_env(),
        tenancy_header,
        raft_dir: env_str("QUEEN_RAFT_DIR", "/var/lib/queen/raft"),
        raft_ready_lag_ms: env_int("QUEEN_RAFT_READY_LAG_MS", 2000).max(0) as u64,
        raft_ready_quorum_ms: env_int("QUEEN_RAFT_READY_QUORUM_MS", 5000).max(0) as u64,
        raft_disk_high_pct: env_pct("QUEEN_RAFT_DISK_HIGH_PCT", 85.0),
        raft_disk_low_pct: env_pct("QUEEN_RAFT_DISK_LOW_PCT", 80.0),
        raft_planner_queue_depth: env_int("QUEEN_RAFT_PLANNER_QUEUE_DEPTH", 1024).max(1) as usize,
        kv_require_grant: env_bool("QUEEN_KV_REQUIRE_GRANT", tenancy_header),
        kv_read_rate: env_int("QUEEN_KV_READ_RATE", 200).max(1) as u32,
        kv_read_burst: env_int("QUEEN_KV_READ_BURST", 400).max(1) as u32,
        kv_write_rate: env_int("QUEEN_KV_WRITE_RATE", 100).max(1) as u32,
        kv_write_burst: env_int("QUEEN_KV_WRITE_BURST", 200).max(1) as u32,
        kv_txn_write_rate: env_int("QUEEN_KV_TXN_WRITE_RATE", 10_000).max(1) as u32,
        kv_txn_write_burst: env_int("QUEEN_KV_TXN_WRITE_BURST", 20_000).max(1) as u32,
        kv_max_tenants: env_int("QUEEN_KV_MAX_TENANTS", 10_000).max(1) as usize,
        // Clamped to 1..=99: 100 would mean "release exactly at the cap", i.e. no
        // band and the oscillation the band exists to remove; 0 would mean a tenant
        // that ever blocked can only be released by emptying itself completely.
        kv_quota_release_percent: env_int("QUEEN_KV_QUOTA_RELEASE_PERCENT", 90).clamp(1, 99),
        kv_quota_count_s: env_int("QUEEN_KV_QUOTA_COUNT_S", 10).clamp(1, 86_400) as u64,
        kv_quota_hot_percent: env_int("QUEEN_KV_QUOTA_HOT_PERCENT", 80).clamp(1, 100),
        // ------------------------------------- ephemeral (EPHEMERAL_QUEUES.md §3.8)
        // `.max(1)` and not `.max(0)` on the three budgets: 0 in this engine means
        // UNLIMITED, and an operator who types `QUEEN_EPHEMERAL_MAX_BYTES=0`
        // meaning "off" would get a cell with no memory ceiling at all. There is
        // no way to spell "off" here on purpose (no boot gate — M9), so the floor
        // makes the typo harmless instead of catastrophic.
        ephemeral_max_bytes: env_int("QUEEN_EPHEMERAL_MAX_BYTES", 256 * 1024 * 1024).max(1),
        ephemeral_queue_max_bytes: env_int("QUEEN_EPHEMERAL_QUEUE_MAX_BYTES", 16 * 1024 * 1024)
            .max(1),
        ephemeral_queue_max_length: env_int("QUEEN_EPHEMERAL_QUEUE_MAX_LENGTH", 10_000).max(1),
        // Clamped to a day: a lease longer than that is indistinguishable from a
        // lost message on a class whose contents do not survive a deploy.
        ephemeral_lease_s: env_int("QUEEN_EPHEMERAL_LEASE_S", 30).clamp(1, 86_400),
        ephemeral_retry_limit: env_int("QUEEN_EPHEMERAL_RETRY_LIMIT", 5).clamp(1, 1000) as u32,
        // 0 IS legal here and means "never collect implicit queues" — unlike the
        // budgets, an operator who wants that is asking for something coherent.
        ephemeral_implicit_idle_s: env_int("QUEEN_EPHEMERAL_IMPLICIT_IDLE_S", 300).max(0),
        // DERIVED from the tenancy flag, exactly like `kv_require_grant` above: a
        // self-hosted operator never has to discover why they should configure
        // something, and a cloud cell is off until the plan grants it.
        ephemeral_require_grant: env_bool("QUEEN_EPHEMERAL_REQUIRE_GRANT", tenancy_header),
        ephemeral_rate: env_int("QUEEN_EPHEMERAL_RATE", 5000).max(1) as u32,
        ephemeral_burst: env_int("QUEEN_EPHEMERAL_BURST", 10_000).max(1) as u32,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn parses_every_accepted_spelling_case_insensitively() {
        for t in [
            "true", "TRUE", "True", "1", "yes", "YES", "on", "ON", " true ", "\tOn\n",
        ] {
            assert_eq!(parse_bool(t), Some(true), "{t:?} should parse as true");
        }
        for f in [
            "false", "FALSE", "False", "0", "no", "NO", "off", "OFF", " false ", "\tOff\n",
        ] {
            assert_eq!(parse_bool(f), Some(false), "{f:?} should parse as false");
        }
    }

    #[test]
    fn rejects_unrecognised_values() {
        // Including the near-misses that a permissive parser would guess at.
        for bad in [
            "maybe", "y", "n", "t", "f", "2", "-1", "enabled", "disabled", "truthy", "0.0",
        ] {
            assert_eq!(parse_bool(bad), None, "{bad:?} should not parse");
        }
    }

    #[test]
    fn unrecognised_value_is_an_error_not_the_default() {
        // The regression this whole change exists for: a bad value must NOT
        // silently resolve to the default in either direction.
        let err = resolve_bool("JWT_ENABLED", Some("maybe"), false).unwrap_err();
        assert_eq!(
            err,
            "JWT_ENABLED=\"maybe\" is not a boolean (expected true/false, 1/0, yes/no, on/off)"
        );
        // A default of `true` is just as unusable a fallback.
        assert!(resolve_bool("QUEEN_TENANCY_HEADER", Some("sure"), true).is_err());
        // The message names the variable and quotes the offending value verbatim.
        let err = resolve_bool("QUEEN_HOTLIST", Some(" Yep "), true).unwrap_err();
        assert!(err.starts_with("QUEEN_HOTLIST=\" Yep \""), "got: {err}");
    }

    #[test]
    fn unset_and_empty_use_the_default() {
        assert_eq!(resolve_bool("JWT_ENABLED", None, false), Ok(false));
        assert_eq!(resolve_bool("QUEEN_HOTLIST", None, true), Ok(true));
        // Present-but-empty (`JWT_ENABLED=` in a compose/Helm file) means "leave
        // it alone", NOT false — the old parser resolved "" to false, which for a
        // default-true knob like PG_SSL_REJECT_UNAUTHORIZED was a silent downgrade.
        assert_eq!(resolve_bool("JWT_ENABLED", Some(""), false), Ok(false));
        assert_eq!(
            resolve_bool("QUEEN_TENANCY_HEADER", Some("   "), true),
            Ok(true)
        );
    }

    #[test]
    fn set_values_win_over_the_default() {
        assert_eq!(resolve_bool("JWT_ENABLED", Some("1"), false), Ok(true));
        assert_eq!(resolve_bool("QUEEN_HOTLIST", Some("off"), true), Ok(false));
    }

    #[test]
    fn env_lookup_round_trips_through_the_same_rules() {
        // Uniquely named so parallel tests can't observe each other's env.
        const K: &str = "QUEEN_TEST_ENV_BOOL_ROUNDTRIP";
        assert_eq!(env_bool_checked(K, true), Ok(true)); // unset -> default
        std::env::set_var(K, "YES");
        assert_eq!(env_bool_checked(K, false), Ok(true));
        std::env::set_var(K, "banana");
        assert!(env_bool_checked(K, false).is_err());
        std::env::remove_var(K);
    }

    #[test]
    fn every_wrong_boolean_is_named_at_once() {
        let env = |k: &str| {
            let v = match k {
                "QUEEN_RAFT_JOIN" => "flase",
                "QUEEN_RESTORED" => "ture",
                "QUEEN_LOG_JSON" => "off",
                "QUEEN_STORE_VERIFY" => "",
                _ => return None,
            };
            Some(v.to_string())
        };
        assert_eq!(
            check_settings_of(env),
            Err(
                "QUEEN_RAFT_JOIN=\"flase\" is not a boolean (expected true/false, 1/0, yes/no, \
                 on/off); QUEEN_RESTORED=\"ture\" is not a boolean (expected true/false, 1/0, \
                 yes/no, on/off)"
                    .to_string()
            )
        );
        assert_eq!(check_settings_of(|_| None), Ok(()));
    }

    /// A boolean and numbers of every kind, in one message.
    #[test]
    fn every_wrong_number_is_named_with_the_booleans() {
        let env = |k: &str| {
            let v = match k {
                "QUEEN_RAFT_JOIN" => "flase",
                "QUEEN_RAFT_GROUPS" => "tow",
                "QUEEN_RAFT_DURABLE_EVERY_MS" => "1s",
                "QUEEN_RAFT_DURABLE_PHASE_MS" => "of",
                "QUEEN_RAFT_PLAN_NICE" => "-1.5",
                "QUEEN_RAFT_DISK_HIGH_PCT" => "85%",
                // Right, or left alone.
                "QUEEN_RAFT_PIPELINE" => " 8 ",
                "QUEEN_RAFT_QLOG_ZSTD_LEVEL" => "-3",
                "QUEEN_RAFT_DISK_LOW_PCT" => "79.5",
                "QUEEN_QLOG_SHARDS" => "",
                _ => return None,
            };
            Some(v.to_string())
        };
        let wrong = check_settings_of(env).expect_err("six are wrong");
        let mut wrong: Vec<&str> = wrong.split("; ").collect();
        wrong.sort_unstable();
        assert_eq!(
            wrong,
            [
                r#"QUEEN_RAFT_DISK_HIGH_PCT="85%" is not a number (no unit)"#,
                r#"QUEEN_RAFT_DURABLE_EVERY_MS="1s" is not a whole number from 0 (digits only, no unit)"#,
                r#"QUEEN_RAFT_DURABLE_PHASE_MS="of" is not a whole number from 0 (digits only, no unit) or `off`"#,
                r#"QUEEN_RAFT_GROUPS="tow" is not a whole number from 0 (digits only, no unit)"#,
                r#"QUEEN_RAFT_JOIN="flase" is not a boolean (expected true/false, 1/0, yes/no, on/off)"#,
                r#"QUEEN_RAFT_PLAN_NICE="-1.5" is not a whole number (digits only, no unit)"#,
            ]
        );
    }

    #[test]
    fn a_number_is_read_by_the_same_rule_as_a_boolean() {
        let unset = [None, Some(""), Some("  ")];
        let of = |number: Number, raw| number.check("X", raw).is_ok();
        for number in [
            Number::Whole,
            Number::WholeOrOff,
            Number::Signed,
            Number::Decimal,
        ] {
            for raw in unset {
                assert!(of(number, raw), "{number:?} {raw:?}");
            }
            for raw in ["x", "64k", "1s", "1 000", "0x10", "true", "-", "nan", "inf"] {
                assert!(!of(number, Some(raw)), "{number:?} {raw:?}");
            }
            for raw in ["0", "7", " 1048576 "] {
                assert!(of(number, Some(raw)), "{number:?} {raw:?}");
            }
        }
        for (raw, whole, or_off, signed, decimal) in [
            ("-5", false, false, true, true),
            ("1.5", false, false, false, true),
            ("off", false, true, false, false),
            ("OFF", false, true, false, false),
            ("18446744073709551615", true, true, false, true),
        ] {
            assert_eq!(of(Number::Whole, Some(raw)), whole, "{raw}");
            assert_eq!(of(Number::WholeOrOff, Some(raw)), or_off, "{raw}");
            assert_eq!(of(Number::Signed, Some(raw)), signed, "{raw}");
            assert_eq!(of(Number::Decimal, Some(raw)), decimal, "{raw}");
        }
        let read = |raw| resolve("X", raw, Number::Whole.expected(), whole);
        assert_eq!(read(Some(" 1048576 ")), Ok(Some(1_048_576)));
        for raw in unset {
            assert_eq!(read(raw), Ok(None), "{raw:?}");
        }
    }

    /// Never a limit of zero where zero is no value: the default, as unset.
    #[test]
    fn zero_keeps_the_default_of_a_setting_it_is_no_value_of() {
        assert_eq!(positive(None, 64_usize), 64);
        assert_eq!(positive(Some(0), 64_usize), 64);
        assert_eq!(positive(Some(1), 64_usize), 1);
        assert_eq!(positive(Some(u64::MAX), 64_u64), u64::MAX);
        // More than the setting's type holds: no wrap to a negative number.
        assert_eq!(positive(Some(u64::MAX), 64_i64), 64);
    }

    #[test]
    fn a_percentage_is_from_1_to_100() {
        for (v, ok) in [(0.0, false), (0.9, false), (1.0, true), (100.0, true)] {
            assert_eq!(is_pct(v), ok, "{v}");
        }
        assert!(!is_pct(100.1) && !is_pct(f64::NAN));
    }

    /// The settings a source reads with `reader`, by name; `None` for a call
    /// that is given something else than a literal name.
    fn read_with<'a>(source: &'a str, reader: &str) -> Vec<Option<&'a str>> {
        source
            .split(reader)
            .skip(1)
            .filter_map(|rest| {
                // `env_u64` and never `env_u64_or_off`.
                let args = match rest.strip_prefix("::<") {
                    Some(typed) => typed.split_once('>')?.1,
                    None => rest,
                };
                let first = args.strip_prefix('(')?.trim_start();
                Some(first.strip_prefix('"').and_then(|n| n.split('"').next()))
            })
            .collect()
    }

    /// The settings a source reads by itself and makes a number of: what
    /// `env::var` is given, a name or a variable.
    fn parsed_by_hand(source: &str) -> Vec<&str> {
        source
            .split("env::var(")
            .skip(1)
            .filter_map(|rest| {
                let (name, after) = rest.split_once(')')?;
                let after = after
                    .split(
                        "
fn ",
                    )
                    .next()?;
                let near: String = after.chars().take(260).collect();
                (near.contains(".parse()") || near.contains(".parse::<")).then_some(name)
            })
            .collect()
    }

    /// The settings a source reads with `env_bool`, by name.
    fn read_as_booleans(source: &str) -> Vec<&str> {
        source
            .split("env_bool(")
            .skip(1)
            .filter_map(|rest| rest.trim_start().strip_prefix('"')?.split('"').next())
            .collect()
    }

    /// The settings a source reads by itself and holds against a boolean's
    /// spelling: what `env::var` is given, a name or a variable.
    fn read_by_hand(source: &str) -> Vec<&str> {
        const SPELLED: [&str; 8] = [
            r#""0""#,
            r#""1""#,
            r#""true""#,
            r#""false""#,
            r#""on""#,
            r#""off""#,
            r#""yes""#,
            r#""no""#,
        ];
        source
            .split("env::var(")
            .skip(1)
            .filter_map(|rest| {
                let (name, after) = rest.split_once(')')?;
                // The expression and no more: the rest of the statement, and
                // never the function after this one.
                let after = after.split("\nfn ").next()?;
                let near: String = after.chars().take(260).collect();
                SPELLED.iter().any(|s| near.contains(s)).then_some(name)
            })
            .collect()
    }

    /// Every source under `dir` and its text, the test files left out.
    pub(crate) fn sources(dir: &std::path::Path, out: &mut Vec<(String, String)>) {
        for entry in std::fs::read_dir(dir).expect("a source directory") {
            let path = entry.expect("an entry").path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.contains("tests") {
                continue;
            }
            if path.is_dir() {
                sources(&path, out);
            } else if name.ends_with(".rs") {
                let source = std::fs::read_to_string(&path).expect("a source");
                out.push((path.display().to_string(), source));
            }
        }
    }

    /// The README's promise, for every boolean setting there is. Until
    /// 2026-12-22 about forty of them were read by hand where they are used:
    /// `flase` was on, `QUEEN_RESTORED=true` was off, and an empty value turned
    /// on what is off by default.
    #[test]
    fn every_boolean_setting_is_checked_at_boot() {
        // The scan sees the ways they were read.
        for old in [
            r#"std::env::var("X").map_or(true, |v| v != "0")"#,
            r#"std::env::var("X").is_ok_and(|v| v.trim() == "1")"#,
            r#"match std::env::var("X") { Ok(v) => !matches!(v.trim(), "0" | "false"), _ => true }"#,
        ] {
            assert_eq!(read_by_hand(old), [r#""X""#], "{old}");
        }
        // Not booleans of the broker: a setting of mimalloc's, which reads it
        // too; `unwind` or a boolean; a number of milliseconds or `off`; a
        // node's id, `1` by default.
        const OTHERS: [&str; 4] = [
            r#""MIMALLOC_ALLOW_THP""#,
            r#""QUEEN_PANIC_POISON""#,
            r#""QUEEN_RAFT_DURABLE_PHASE_MS""#,
            r#""QUEEN_RAFT_NODE_ID""#,
        ];
        let mut files = Vec::new();
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        sources(&src, &mut files);
        assert!(files.len() > 100, "{} sources", files.len());
        let mut read = std::collections::BTreeSet::from(["QUEEN_LOG_JSON"]);
        for (file, source) in &files {
            // This module's own code, not the tests that spell the old ways.
            let source = if file.ends_with("src/config.rs") {
                source.split("mod tests {").next().expect("the module")
            } else {
                source
            };
            read.extend(read_as_booleans(source));
            let mut by_hand = read_by_hand(source);
            by_hand.retain(|name| !OTHERS.contains(name));
            assert!(
                by_hand.is_empty(),
                "{file}: {by_hand:?} go through env_bool"
            );
        }
        let listed: std::collections::BTreeSet<&str> = BOOL_KEYS.iter().copied().collect();
        assert_eq!(listed.len(), BOOL_KEYS.len(), "each is listed once");
        assert_eq!(read, listed, "read (left), checked at boot (right)");
    }

    /// The same promise for every number: what a reader is asked for is in the
    /// list, as what that reader takes, and nothing parses a setting itself.
    #[test]
    fn every_number_setting_is_checked_at_boot() {
        use std::collections::BTreeMap;
        // The scan sees the ways they were read.
        for old in [
            r#"std::env::var("X").ok().and_then(|v| v.trim().parse::<u64>().ok())"#,
            r#"match std::env::var("X") { Ok(v) => v.trim().parse().unwrap_or(10), _ => 10 }"#,
        ] {
            assert_eq!(parsed_by_hand(old), [r#""X""#], "{old}");
        }
        assert_eq!(
            read_with(r#"env_u64("X"); env_u64_or_off("Y")"#, "env_u64"),
            [Some("X")]
        );
        assert_eq!(
            read_with(r#"env_positive::<i64>("X", 1)"#, "env_positive"),
            [Some("X")]
        );
        assert_eq!(read_with("env_int(name, 1)", "env_int"), [None]);
        // Not numbers, or not the broker's to refuse here.
        const OTHERS: [&str; 13] = [
            // A node's id, or `ordinal` (`node_id_from_env` refuses the rest).
            r#""QUEEN_RAFT_NODE_ID""#,
            r#""HOSTNAME""#,
            // Refused where they are read, whatever is wrong with them.
            r#""QUEEN_RAFT_FORCE_RECOVER""#,
            r#""QUEEN_SUB_CLUSTER""#,
            r#""QUEEN_LINK_SEED""#,
            "name",
            // Lists with numbers inside.
            r#""QUEEN_KAFKA_PEERS""#,
            r#""QUEEN_TENANT_GROUPS""#,
            r#""QUEEN_TEST_FAULTS""#,
            // The listener that cannot bind it says so, and to a program that
            // embeds the broker it is the program's own.
            r#""PORT""#,
            // A benchmark's.
            r#""RAM_BENCH_REPEAT""#,
            r#""RAM_BENCH_ONLY""#,
            r#""RAM_BENCH_ROWS""#,
        ];
        const READERS: [(&str, Number); 7] = [
            ("env_u64", Number::Whole),
            ("env_usize", Number::Whole),
            ("env_positive", Number::Whole),
            ("env_u64_or_off", Number::WholeOrOff),
            ("env_int", Number::Signed),
            ("env_f64", Number::Decimal),
            ("env_pct", Number::Decimal),
        ];
        let mut files = Vec::new();
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        sources(&src, &mut files);
        let mut read: BTreeMap<&str, Number> = BTreeMap::new();
        for (file, source) in &files {
            let this = file.ends_with("src/config.rs");
            // This module's own code, not the tests that spell the old ways.
            let source = if this {
                source.split("mod tests {").next().expect("the module")
            } else {
                source
            };
            for (reader, number) in READERS {
                for name in read_with(source, reader) {
                    // The readers call each other with the name they are given.
                    let Some(name) = name else {
                        assert!(this, "{file}: {reader} takes a literal name");
                        continue;
                    };
                    let known = *read.entry(name).or_insert(number);
                    assert_eq!(known, number, "{file}: {name} is read as two things");
                }
            }
            let mut by_hand = parsed_by_hand(source);
            // Parsed as a number elsewhere, `ordinal` (every node of a
            // StatefulSet) is no id at all.
            assert!(
                !by_hand.contains(&r#""QUEEN_RAFT_NODE_ID""#) || file.ends_with("raft/cluster.rs"),
                "{file}: the node's id goes through node_id_from_env"
            );
            by_hand.retain(|name| !OTHERS.contains(name));
            assert!(
                by_hand.is_empty(),
                "{file}: {by_hand:?} go through a reader of config.rs"
            );
        }
        let listed: BTreeMap<&str, Number> = NUMBER_KEYS.iter().copied().collect();
        assert_eq!(listed.len(), NUMBER_KEYS.len(), "each is listed once");
        let differ: Vec<_> = read
            .keys()
            .chain(listed.keys())
            .filter(|k| read.get(*k) != listed.get(*k))
            .map(|k| (*k, read.get(k), listed.get(k)))
            .collect();
        assert!(
            differ.is_empty(),
            "(setting, as it is read, as NUMBER_KEYS has it): {differ:?}"
        );
    }

    /// A removed setting is named when it is set, and nothing reads one: a
    /// switch that comes back leaves the list.
    #[test]
    fn a_removed_setting_is_named_and_never_read() {
        assert_eq!(removed_of(|_| false), Vec::<&str>::new());
        assert_eq!(
            removed_of(|k| ["QUEEN_RAFT_QLOG", "QUEEN_RAFT_METRICS"].contains(&k)),
            ["QUEEN_RAFT_QLOG"],
            "a setting that is still read is not named"
        );
        assert_eq!(removed_of(|_| true), REMOVED_KEYS);
        let mut files = Vec::new();
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        sources(&src, &mut files);
        for (file, source) in &files {
            if file.ends_with("src/config.rs") {
                continue;
            }
            for key in REMOVED_KEYS {
                assert!(
                    !source.contains(&format!("\"{key}\"")),
                    "{file} reads {key}"
                );
            }
        }
    }

    /// The embedded proxy reads its own settings: the same spellings.
    #[cfg(feature = "server")]
    #[test]
    fn the_proxy_takes_the_same_booleans() {
        for v in [
            "true", "TRUE", "1", "yes", " On ", "false", "0", "no", "off", "flase", "2", "", " ",
        ] {
            assert_eq!(queen_proxy::config::parse_bool(v), parse_bool(v), "{v:?}");
        }
    }

    #[test]
    fn secrets_are_masked_never_printed() {
        assert_eq!(mask(""), "<unset>");
        let m = mask("hunter2-super-secret");
        assert!(!m.contains("hunter2"), "mask leaked the secret: {m}");
        assert_eq!(m, "<set:20 chars>");
    }

    /// The broker's copy of the proxy's tenant IS the proxy's value: a copy
    /// that drifted would keep HTTP off a tenant nobody uses while the proxy's
    /// state sat under another one.
    #[cfg(feature = "server")]
    #[test]
    fn the_proxy_system_tenant_is_the_proxys_own() {
        assert_eq!(
            PROXY_SYSTEM_TENANT,
            queen_proxy::store::schema::PROXY_TENANT
        );
    }

    #[test]
    fn the_reserved_tenants_are_recognised_in_any_spelling() {
        for reserved in [
            PROXY_SYSTEM_TENANT,
            SYSTEM_TENANT,
            crate::namespaces::CROSS_INDEX_TENANT,
            PROBE_TENANT,
        ] {
            assert!(is_reserved_tenant(reserved), "{reserved}");
            assert!(
                is_reserved_tenant(&reserved.to_ascii_uppercase()),
                "{reserved} upper-cased"
            );
            assert!(
                is_reserved_tenant(&format!(" {reserved}\t")),
                "{reserved} padded"
            );
        }
        // The default tenant is every tenancy-off client's: not reserved.
        assert!(!is_reserved_tenant(DEFAULT_TENANT));
        assert!(!is_reserved_tenant(""));
        assert!(!is_reserved_tenant("aabbccdd-1122-3344-5566-778899aabbcc"));
        // The index of steps across namespaces took `…fffc`, the operator's
        // probe `…fffb`; the neighbour below is nobody's.
        assert!(!is_reserved_tenant("00000000-0000-0000-0000-00000000fffa"));
    }
}

#[cfg(test)]
mod subscription_mode_tests {
    use super::normalize_subscription_mode;

    /// `new-only` is documented as an alias of `new` by the Go SDK constant, the
    /// CLI --from-mode help and the JS README, but the SQL compares the literal
    /// exactly, so it used to reach `= 'new'`, miss, and replay the whole backlog:
    /// the exact opposite of what it advertises.
    #[test]
    fn documented_aliases_of_new_all_resolve_to_new() {
        for raw in [
            "new",
            "new-only",
            "new_only",
            "newonly",
            "NEW",
            " New-Only ",
        ] {
            assert_eq!(normalize_subscription_mode(raw), "new", "{raw}");
        }
    }

    /// Anything unrecognized keeps resolving to `all`: that is both the historical
    /// fallthrough and the safe direction. Replaying too much is recoverable;
    /// skipping messages is not.
    #[test]
    fn everything_else_resolves_to_all() {
        for raw in ["all", "ALL", "from_beginning", "earliest", "", "garbage"] {
            assert_eq!(normalize_subscription_mode(raw), "all", "{raw}");
        }
    }

    /// The output must be one of the two spellings the SQL understands, never a
    /// pass-through of the caller's text.
    #[test]
    fn output_is_always_one_of_the_two_sql_literals() {
        for raw in ["new", "all", "whatever", "new-only"] {
            let m = normalize_subscription_mode(raw);
            assert!(m == "new" || m == "all", "{raw} -> {m}");
        }
    }
}
