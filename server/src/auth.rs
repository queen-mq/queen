//! JWT authentication for the segments broker — a real per-request validator
//! that mirrors the C++ auth (server/src/auth/{auth_middleware,jwt_validator}.cpp)
//! and its per-route access-level map (get_route_access_level).
//!
//! RUSTFIX item 7: signatures are verified with the `jsonwebtoken` crate, which
//! supports HS256/384/512, RS256/384/512 and EdDSA. `JWT_ALGORITHM=auto` dispatches
//! on the token header. RS256/EdDSA keys come from a static `JWT_PUBLIC_KEY` PEM or
//! from a JWKS endpoint (cached by `kid`, refreshed on unknown-kid and on an
//! interval). The temporal (exp/nbf/iat ±clock skew) and issuer/audience checks
//! stay in this file (the crate's own checks are disabled) so those semantics
//! remain byte-for-byte at C++ parity.
//!
//! Access levels (PUBLIC < READ_ONLY < WRITE_ONLY < READ_WRITE < ADMIN) are NOT
//! a strict ladder: WRITE_ONLY is non-hierarchical (a produce-only role passes
//! `push` but is rejected on any read/consume route — issue #31), so the checks
//! are role-set membership tests, not numeric comparisons. ANY_ROLE is the one
//! level both a read-only and a write-only token pass: the map of the
//! namespaces, which a client of either needs to find its broker.

use crate::config::AuthConfig;
use axum::extract::{Request, State};
use axum::http::{header, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64URL, Engine};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

pub(crate) mod failures;

/// Authenticated producer identity, stamped into request extensions by the
/// middleware. `None` means: auth disabled, a skip/PUBLIC route, a token
/// without a `sub`, or one that did not pass and was served all the same
/// (`JWT_REPORT_ONLY`). Handlers read this to stamp `producerSub` — it is the ONLY
/// source of that value (a client-supplied `producerSub` is never honored).
#[derive(Clone, Debug)]
pub struct AuthedSub(pub Option<String>);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AccessLevel {
    Public,
    /// A token with any of the four roles.
    AnyRole,
    ReadOnly,
    WriteOnly,
    ReadWrite,
    Admin,
}

/// Decoded + validated JWT claims we care about.
struct Claims {
    sub: String,
    role: String,
    roles: Vec<String>,
    exp: Option<i64>,
    iat: Option<i64>,
    nbf: Option<i64>,
    iss: Option<String>,
    aud: Vec<String>,
}

impl Claims {
    fn has_role(&self, name: &str) -> bool {
        (!self.role.is_empty() && self.role == name) || self.roles.iter().any(|r| r == name)
    }
}

pub struct Authenticator {
    cfg: AuthConfig,
    /// JWKS decoding keys, keyed by `kid` (empty string key = a single-key set's
    /// fallback). Refreshed by `fetch_jwks`.
    jwks: RwLock<HashMap<String, DecodingKey>>,
    /// Unix seconds of the last JWKS fetch — throttles refresh-on-miss.
    last_refresh: AtomicI64,
}

impl Authenticator {
    pub fn new(cfg: AuthConfig) -> Arc<Self> {
        Arc::new(Self {
            cfg,
            jwks: RwLock::new(HashMap::new()),
            last_refresh: AtomicI64::new(0),
        })
    }

    /// Whether this deployment should pre-fetch / refresh JWKS on startup.
    pub fn uses_jwks(&self) -> bool {
        self.cfg.enabled
            && !self.cfg.jwks_url.is_empty()
            && matches!(
                self.cfg.algorithm.as_str(),
                "RS256" | "RS384" | "RS512" | "EdDSA" | "auto"
            )
    }

    pub fn jwks_refresh_interval(&self) -> Duration {
        Duration::from_secs(self.cfg.jwks_refresh_interval_seconds.max(1) as u64)
    }

    /// GET the JWKS endpoint and rebuild the key cache. Returns the key count.
    pub async fn fetch_jwks(&self) -> Result<usize, String> {
        if self.cfg.jwks_url.is_empty() {
            return Err("JWT_JWKS_URL not set".into());
        }
        let timeout = Duration::from_millis(self.cfg.jwks_request_timeout_ms.max(1) as u64);
        let json = crate::httpget::get_json(&self.cfg.jwks_url, timeout).await?;
        let keys = json
            .get("keys")
            .and_then(|k| k.as_array())
            .ok_or("JWKS has no `keys` array")?;
        let mut map = HashMap::new();
        for k in keys {
            if let Some((kid, dk)) = jwk_to_decoding_key(k) {
                map.insert(kid, dk);
            }
        }
        let n = map.len();
        *self.jwks.write().await = map;
        self.last_refresh.store(now_secs(), Ordering::Relaxed);
        Ok(n)
    }

    /// Look up a cached JWKS key by `kid`; refresh once (throttled) on a miss so a
    /// rotated key is picked up without a restart (jwt_validator.cpp:279).
    async fn key_for_kid(&self, kid: &str) -> Option<DecodingKey> {
        if let Some(k) = self.lookup(kid).await {
            return Some(k);
        }
        // Throttle refresh-on-miss to avoid a fetch stampede under load.
        if now_secs() - self.last_refresh.load(Ordering::Relaxed) >= 5 {
            // Boxed: the download's state (an HTTP request, about 9.7 KB) is
            // otherwise part of EVERY request's state for as long as the
            // request lives, through `validate` and the auth middleware. A
            // waiting pop carried it for its whole wait: 10 KB of the 42 KB
            // each one cost (2026-12-01, [`state_sizes`]). The box is paid on
            // this path only, a few times an hour.
            let _ = Box::pin(self.fetch_jwks()).await;
        }
        self.lookup(kid).await
    }

    async fn lookup(&self, kid: &str) -> Option<DecodingKey> {
        let map = self.jwks.read().await;
        if kid.is_empty() {
            // Empty kid: single-key fallback (get_public_key_for_kid:551).
            map.values().next().cloned()
        } else {
            map.get(kid).cloned()
        }
    }

    // -- role -> capability (mirror JwtClaims::is_* in jwt_validator.cpp) --
    fn is_admin(&self, c: &Claims) -> bool {
        c.has_role(&self.cfg.role_admin)
    }
    fn is_read_write(&self, c: &Claims) -> bool {
        self.is_admin(c) || c.has_role(&self.cfg.role_read_write)
    }
    fn is_read_only(&self, c: &Claims) -> bool {
        // Any reader (read-only, read-write, admin). Excludes write-only.
        self.is_read_write(c) || c.has_role(&self.cfg.role_read_only)
    }
    fn is_write_only(&self, c: &Claims) -> bool {
        // Any writer (write-only, read-write, admin). Excludes read-only.
        self.is_read_write(c) || c.has_role(&self.cfg.role_write_only)
    }

    fn allows(&self, c: &Claims, level: AccessLevel) -> bool {
        match level {
            AccessLevel::Public => true,
            AccessLevel::AnyRole => self.is_read_only(c) || self.is_write_only(c),
            AccessLevel::ReadOnly => self.is_read_only(c),
            AccessLevel::WriteOnly => self.is_write_only(c),
            AccessLevel::ReadWrite => self.is_read_write(c),
            AccessLevel::Admin => self.is_admin(c),
        }
    }

    /// Whether a call to a route of `level` passes with `token`: the token's
    /// `sub`, if it has one, or the refusal.
    async fn check(
        &self,
        token: Option<&str>,
        level: AccessLevel,
    ) -> Result<Option<String>, (StatusCode, &'static str)> {
        let token = token.ok_or((StatusCode::UNAUTHORIZED, failures::NO_TOKEN))?;
        let claims = self.validate(token).await?;
        if !self.allows(&claims, level) {
            return Err((StatusCode::FORBIDDEN, "Insufficient permissions"));
        }
        Ok((!claims.sub.is_empty()).then_some(claims.sub))
    }

    /// The level a call has to show a token for. `None`: it needs none, with
    /// auth off, on a skipped path or on a public route.
    fn level_to_show(&self, method: &Method, path: &str) -> Option<AccessLevel> {
        if !self.cfg.enabled || self.cfg.should_skip(path) {
            return None;
        }
        Some(route_access_level(method, path)).filter(|l| *l != AccessLevel::Public)
    }

    /// Full validation: signature (HS256/384/512, RS256/384/512, EdDSA per the
    /// configured algorithm + token header), exp/nbf/iat (±clock skew), and
    /// optional issuer/audience. Returns the decoded claims or an (HTTP status,
    /// message) pair for the middleware to surface.
    async fn validate(&self, token: &str) -> Result<Claims, (StatusCode, &'static str)> {
        let header = jsonwebtoken::decode_header(token)
            .map_err(|_| (StatusCode::UNAUTHORIZED, "Bad token header"))?;
        let alg = header.alg;

        // Algorithm dispatch (jwt_validator.cpp:88-116): the token's alg must be
        // permitted by the configured JWT_ALGORITHM.
        self.check_alg_allowed(alg)?;

        // Select the verification key for this alg.
        let key = self.decoding_key_for(alg, header.kid.as_deref()).await?;

        // Verify ONLY the signature + alg with jsonwebtoken; the crate's own
        // temporal/audience checks are disabled so the parity code below (with the
        // configured clock skew, and treating exp as OPTIONAL like C++ jwt-cpp) is
        // the single source of truth. required_spec_claims is cleared so a token
        // with no `exp` is accepted (jsonwebtoken otherwise requires it).
        let mut val = Validation::new(alg);
        val.algorithms = vec![alg];
        val.required_spec_claims = std::collections::HashSet::new();
        val.validate_exp = false;
        val.validate_nbf = false;
        val.validate_aud = false;
        let data = jsonwebtoken::decode::<serde_json::Value>(token, &key, &val)
            .map_err(|_| (StatusCode::UNAUTHORIZED, "Invalid token signature"))?;
        let claims = self.parse_claims(&data.claims);

        // Temporal checks with clock skew.
        let now = now_secs();
        let skew = self.cfg.clock_skew_seconds;
        if let Some(exp) = claims.exp {
            if now > exp + skew {
                return Err((StatusCode::UNAUTHORIZED, failures::EXPIRED));
            }
        }
        if let Some(nbf) = claims.nbf {
            if now + skew < nbf {
                return Err((StatusCode::UNAUTHORIZED, "Token not yet valid"));
            }
        }
        if let Some(iat) = claims.iat {
            if iat > now + skew {
                return Err((StatusCode::UNAUTHORIZED, "Token issued in the future"));
            }
        }

        // Optional issuer / audience.
        if !self.cfg.issuer.is_empty() && claims.iss.as_deref() != Some(self.cfg.issuer.as_str()) {
            return Err((StatusCode::UNAUTHORIZED, "Invalid token issuer"));
        }
        if !self.cfg.audience.is_empty() && !claims.aud.iter().any(|a| a == &self.cfg.audience) {
            return Err((StatusCode::UNAUTHORIZED, "Invalid token audience"));
        }

        Ok(claims)
    }

    /// Is the token's `alg` permitted by the configured JWT_ALGORITHM?
    /// (jwt_validator.cpp:88-116: auto accepts HS256/RS*/EdDSA; explicit configs
    /// require a matching family.)
    fn check_alg_allowed(&self, alg: Algorithm) -> Result<(), (StatusCode, &'static str)> {
        use Algorithm::*;
        let ok = match self.cfg.algorithm.as_str() {
            "auto" => matches!(alg, HS256 | HS384 | HS512 | RS256 | RS384 | RS512 | EdDSA),
            "HS256" => matches!(alg, HS256),
            "HS384" => matches!(alg, HS384),
            "HS512" => matches!(alg, HS512),
            "RS256" => matches!(alg, RS256 | RS384 | RS512),
            "RS384" => matches!(alg, RS384),
            "RS512" => matches!(alg, RS512),
            "EdDSA" => matches!(alg, EdDSA),
            _ => false,
        };
        if ok {
            Ok(())
        } else {
            Err((StatusCode::UNAUTHORIZED, "Unsupported token algorithm"))
        }
    }

    /// Choose the verification key for `alg`: HMAC secret for HS*, else the static
    /// JWT_PUBLIC_KEY PEM if set, else the JWKS key for `kid` (jwt_validator.cpp
    /// :269-287,408-426).
    async fn decoding_key_for(
        &self,
        alg: Algorithm,
        kid: Option<&str>,
    ) -> Result<DecodingKey, (StatusCode, &'static str)> {
        use Algorithm::*;
        match alg {
            HS256 | HS384 | HS512 => {
                if self.cfg.secret.is_empty() {
                    return Err((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "HS secret not configured",
                    ));
                }
                Ok(DecodingKey::from_secret(self.cfg.secret.as_bytes()))
            }
            RS256 | RS384 | RS512 => {
                if !self.cfg.public_key.is_empty() {
                    DecodingKey::from_rsa_pem(self.cfg.public_key.as_bytes()).map_err(|_| {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "invalid RSA public key PEM",
                        )
                    })
                } else {
                    self.key_for_kid(kid.unwrap_or(""))
                        .await
                        .ok_or((StatusCode::UNAUTHORIZED, "Unknown key ID"))
                }
            }
            EdDSA => {
                if !self.cfg.public_key.is_empty() {
                    DecodingKey::from_ed_pem(self.cfg.public_key.as_bytes()).map_err(|_| {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "invalid Ed public key PEM",
                        )
                    })
                } else {
                    self.key_for_kid(kid.unwrap_or(""))
                        .await
                        .ok_or((StatusCode::UNAUTHORIZED, "Unknown key ID"))
                }
            }
            _ => Err((StatusCode::UNAUTHORIZED, "Unsupported token algorithm")),
        }
    }

    fn parse_claims(&self, v: &serde_json::Value) -> Claims {
        let get_str = |k: &str| v.get(k).and_then(|x| x.as_str()).map(|s| s.to_string());
        let role = v
            .get(self.cfg.roles_claim.as_str())
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let mut roles = Vec::new();
        if let Some(arr) = v
            .get(self.cfg.roles_array_claim.as_str())
            .and_then(|x| x.as_array())
        {
            for it in arr {
                if let Some(r) = it.as_str() {
                    roles.push(r.to_string());
                }
            }
        }
        let mut aud = Vec::new();
        match v.get("aud") {
            Some(serde_json::Value::String(a)) => aud.push(a.clone()),
            Some(serde_json::Value::Array(arr)) => {
                for it in arr {
                    if let Some(a) = it.as_str() {
                        aud.push(a.to_string());
                    }
                }
            }
            _ => {}
        }
        Claims {
            sub: get_str("sub").unwrap_or_default(),
            role,
            roles,
            exp: v.get("exp").and_then(|x| x.as_i64()),
            iat: v.get("iat").and_then(|x| x.as_i64()),
            nbf: v.get("nbf").and_then(|x| x.as_i64()),
            iss: get_str("iss"),
            aud,
        }
    }
}

/// Convert one JWK object to a (kid, DecodingKey). RSA uses the n/e components;
/// OKP/Ed25519 uses the raw 32-byte `x` public key (ring expects it raw). Returns
/// None for unsupported key types / malformed keys.
fn jwk_to_decoding_key(k: &serde_json::Value) -> Option<(String, DecodingKey)> {
    let kty = k.get("kty")?.as_str()?;
    let kid = k
        .get("kid")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    match kty {
        "RSA" => {
            let n = k.get("n")?.as_str()?;
            let e = k.get("e")?.as_str()?;
            let dk = DecodingKey::from_rsa_components(n, e).ok()?;
            Some((kid, dk))
        }
        "OKP" => {
            if k.get("crv").and_then(|x| x.as_str()) != Some("Ed25519") {
                return None;
            }
            let x = k.get("x")?.as_str()?;
            let raw = B64URL.decode(x).ok()?;
            if raw.len() != 32 {
                return None;
            }
            // from_ed_der takes the raw 32-byte Ed25519 public key (ring's form).
            let dk = DecodingKey::from_ed_der(&raw);
            Some((kid, dk))
        }
        _ => None,
    }
}

/// `/api/v1/connectors` and everything under it — and nothing that merely
/// starts with the same letters.
fn is_connectors_path(path: &str) -> bool {
    path == "/api/v1/connectors" || path.starts_with("/api/v1/connectors/")
}

/// Per-route required access level — a faithful port of the C++
/// `get_route_access_level`, extended with the segments broker's `/streams/*`
/// surface (queries/cycle = READ_WRITE, state/get and state/partitions =
/// READ_ONLY).
pub fn route_access_level(method: &Method, path: &str) -> AccessLevel {
    use AccessLevel::*;
    let m = method.as_str();

    // The level is the one of the route that answers, and the adapter behind
    // the router decodes a path's segments before it matches them
    // (`phase2/reads.rs`, `api_dynamic`): `DELETE
    // /api/v1/resources/%71ueues/orders` deletes the queue.
    let decoded: String;
    let path = if path.contains('%') {
        decoded = crate::util::pct_decode(path);
        decoded.as_str()
    } else {
        path
    };

    // -------- PUBLIC (health / metrics / static) --------
    // RUSTFIX item 7: /status is NOT public (C++ had no /status branch); it is
    // demoted to READ_ONLY below so broker info is not served unauthenticated.
    if path == "/health" || path == "/metrics" || path == "/metrics/prometheus" {
        return Public;
    }
    if path == "/" || path.starts_with("/assets/") || path.starts_with("/favicon") {
        return Public;
    }
    // Broker-direct dashboard identity surface (handlers/standalone.rs). Public
    // by design: /auth/me answers 401 ITSELF when auth is enabled, and
    // /auth/login is the page that explains auth — it must render to an
    // unauthenticated browser or it explains nothing. /auth/logout is a
    // session no-op (the broker holds no sessions).
    if path == "/auth/me" || path == "/auth/login" || path == "/auth/logout" {
        return Public;
    }

    // -------- ADMIN --------
    if path.starts_with("/api/v1/system/") || path.starts_with("/internal/") {
        return Admin;
    }
    if m == "DELETE" && path.starts_with("/api/v1/consumer-groups/") {
        return Admin;
    }
    if m == "DELETE" && path.starts_with("/api/v1/resources/queues/") {
        return Admin;
    }
    if m == "DELETE" && path == "/api/v1/dlq" {
        return Admin;
    }
    if path == "/api/v1/stats/refresh" {
        return Admin;
    }
    // The tenant purge and the quota grant act on the tenant the request NAMES
    // (in its query or body), not on the one the edge resolved: they are
    // operator verbs, at the level the same quota handler already takes under
    // `/api/v1/system/quota`. Path-exact and for EVERY verb, so no method on
    // either path reaches a lower level by falling through. The proxy blocks
    // both for every client (proxy/src/routes.rs) and runs the purge from its
    // control plane (proxy/src/cp.rs).
    if path == "/api/v1/resources/tenant" || path == "/api/v1/resources/quota" {
        return Admin;
    }
    // PLAN_PG_CONNECTORS.md §3.1 — the Postgres connectors. Creating,
    // replacing, deleting or resyncing one points the broker at a database
    // with a password and decides what it writes where (a source's queues, a
    // sink's table), and a delete can drop a replication slot: every verb but
    // GET is the operator's. The reads — redacted, never a password — are in
    // the GET block below.
    if is_connectors_path(path) && m != "GET" {
        return Admin;
    }
    // The cluster itself (`rsm/facade/groups/cluster.rs`): its sub-clusters,
    // the moves between them, the homes, the advice. The operator's on every
    // verb: a move or a retirement is for every service of the cluster at
    // once, and the reads name every node, tenant and namespace of it.
    if path == "/api/v1/cluster" || path.starts_with("/api/v1/cluster/") {
        return Admin;
    }
    // Where a namespace lives, and what moves with it: the operator's to
    // write. As loose a match as the router's own (`nsroute::ns_api`), which
    // takes `/api/v1/namespacesbilling` for `billing`.
    if path.starts_with("/api/v1/namespaces") && m != "GET" {
        return Admin;
    }

    // -------- READ_ONLY (GET status / info endpoints) --------
    if m == "GET" {
        // The map a 3.0 client routes by, read with that client's own token:
        // a service that only pushes must learn where to push.
        if path.trim_end_matches('/') == "/api/v1/namespaces" {
            return AnyRole;
        }
        // One namespace's row.
        if path.starts_with("/api/v1/namespaces") {
            return ReadOnly;
        }
        // The connectors' reads (see the Admin arm above).
        if is_connectors_path(path) {
            return ReadOnly;
        }
        // RUSTFIX item 7: the bare /status GET route (main.rs) is READ_ONLY, not
        // public and not the READ_WRITE default.
        if path == "/status" {
            return ReadOnly;
        }
        if path.starts_with("/api/v1/status") || path.starts_with("/api/v1/analytics") {
            return ReadOnly;
        }
        if path.starts_with("/api/v1/resources/") {
            return ReadOnly;
        }
        if path.starts_with("/api/v1/messages") {
            return ReadOnly;
        }
        if path.starts_with("/api/v1/consumer-groups") {
            return ReadOnly;
        }
        if path.starts_with("/api/v1/dlq") {
            return ReadOnly;
        }
        if path.starts_with("/api/v1/traces") {
            return ReadOnly;
        }
        // PLAN_KV_TIMERS.md §8.1. WITHOUT these two lines the KV and timer GETs
        // fall through to the ReadWrite default at the bottom of this function,
        // and a read-only token gets 403 on `GET /api/v1/kv/:ns/*key` — i.e. the
        // broker demands WRITE access to read a key. They must live INSIDE this
        // `if m == "GET"` block: the hurried fix is a `starts_with` placed just
        // outside it, which hands write access to every read-only token.
        if path.starts_with("/api/v1/kv") {
            return ReadOnly;
        }
        if path.starts_with("/api/v1/timers") {
            return ReadOnly;
        }
        // EPHEMERAL_QUEUES.md §3.9. The two STATUS reads only — `/queues` and
        // `/queues/:queue/depth` — and they are inside this block for the exact
        // reason the KV lines above are: a `starts_with` placed just outside it
        // is the hurried version of this fix and hands WRITE access to every
        // read-only token. `GET /api/v1/ephemeral/pop` is deliberately NOT here:
        // a pop mutates (it moves a cursor and takes a lease), so it carries the
        // same level the durable pop does, one arm further down.
        if path.starts_with("/api/v1/ephemeral/queues") {
            return ReadOnly;
        }
    }

    // PLAN_QUEEN_KAFKA.md C2 — `POST /api/v1/fetch` is a pure READ (no lease,
    // no cursor movement, no claim), so it takes the same level as the other
    // message reads and NOT the ReadWrite fallthrough, which would demand write
    // access to read a log. It cannot ride the `m == "GET"` block above only
    // because its request is a batch body. Spelled with the method for the same
    // reason `/api/v1/ephemeral/push` is: the route is POST-only today and a
    // future verb on it must not inherit this level by accident.
    if m == "POST" && path == "/api/v1/fetch" {
        return ReadOnly;
    }

    // `POST /api/v1/feed` reads the same message records as `/api/v1/fetch`,
    // in log order across a tenant's queues: nothing leased, nothing moved, no
    // cursor (rsm/facade/real/phase2/feed.rs). Same level as the fetch beside
    // it, spelled with the method for the same reason.
    if m == "POST" && path == "/api/v1/feed" {
        return ReadOnly;
    }

    // `POST /api/v1/fetch/offsets` is the fetch arm's other twin: which offset
    // a partition's log had reached at a time, read from the same partition
    // and txns rows a fetch reads, nothing leased and nothing moved
    // (rsm/facade/real/phase2/offsets.rs). An offset and a time are strictly
    // less than the payloads `/api/v1/fetch` already serves at this level.
    if m == "POST" && path == "/api/v1/fetch/offsets" {
        return ReadOnly;
    }

    // PLAN_S3_SINK.md §5.1 — `POST /api/v1/partitions/changed` is the fetch
    // arm's twin and takes the same level for the same reason: it is a pure
    // read (two indexed selects, nothing leased, nothing moved) that cannot
    // ride the `m == "GET"` block above only because its request is a batch
    // body. It hands out partition names and offsets, which is strictly less
    // than the message payloads the fetch beside it already serves at this
    // level. Spelled with the method so a future verb on the path does not
    // inherit the level by accident.
    if m == "POST" && path == "/api/v1/partitions/changed" {
        return ReadOnly;
    }

    // PLAN_DASHBOARD_ACTIONS.md §2.5 — the console's keyset page over a KV
    // namespace. A pure read that cannot ride the `m == "GET"` block above for
    // the same reason the two arms before it cannot: its request is a body. And
    // the body is not a convenience here — the cursor IS a key, and a key in a
    // query string is recorded by every access log between the browser and the
    // database, which is the rule the KV path routes enforce by rejecting a
    // query string outright.
    //
    // Without this arm the route reaches the ReadWrite fallthrough at the bottom
    // of this function and a READ-ONLY JWT gets 403 for browsing broker-direct:
    // the broker would be demanding write access to list keys. That is the exact
    // trap the KV GET lines in the block above were written to close, reappearing
    // on the one KV read that is a POST.
    //
    // The GET sibling needs no arm: `/api/v1/resources/kv/namespaces` is already
    // covered by the `/api/v1/resources/` read inside the GET block. Method- and
    // path-exact, so a future verb on this path does not inherit the level.
    if m == "POST" && path == "/api/v1/resources/kv/list" {
        return ReadOnly;
    }

    // -------- Streams --------
    if path == "/streams/v1/state/get" || path == "/streams/v1/state/partitions" {
        return ReadOnly;
    }
    // The console's list of streams: a read, whatever the token may write.
    if m == "GET" && path == "/streams/v1/queries" {
        return ReadOnly;
    }
    if path.starts_with("/streams/") {
        return ReadWrite;
    }

    // -------- WRITE_ONLY (pure produce; non-hierarchical, see issue #31) --------
    if path == "/api/v1/push" {
        return WriteOnly;
    }
    // Scheduling a timer IS a produce operation — the timer becomes a message —
    // so a produce-only token must be able to do it, and without this line it
    // would take 403 from the ReadWrite default (§8.1). The CANCEL is
    // deliberately NOT here: `DELETE /api/v1/timers/:queue/*timerKey` is
    // ReadWrite by the fallthrough below, which is right for a route that
    // removes state, and it is the route §9.6 guarantees is never blocked.
    if m == "POST" && path == "/api/v1/timers" {
        return WriteOnly;
    }
    // An ephemeral push is a produce operation and nothing else, so it takes the
    // same level as `/api/v1/push` — a produce-only token must be able to fill an
    // inbox it can never read. Spelled with the method as well as the path: the
    // route is POST-only today, and a future GET on it must not inherit
    // write-only by accident.
    if m == "POST" && path == "/api/v1/ephemeral/push" {
        return WriteOnly;
    }

    // -------- KV and timer writes: READ_WRITE, stated rather than inherited ---
    // These already land on the fallthrough, and the whole point of writing them
    // is that the fallthrough is not a decision. `webdoc/scripts/gen-routes.mjs`
    // mirrors this function behind a fingerprint and publishes the result, so an
    // access level nobody chose becomes an access level the site advertises.
    if path.starts_with("/api/v1/kv") || path.starts_with("/api/v1/timers") {
        return ReadWrite;
    }
    // Locks: one route, POST only, and its body may take, renew or give back
    // a permit — a KV write each. A `get` in that body is a read, and it is
    // ReadWrite all the same, as a `get` in `POST /api/v1/kv` is: the level
    // belongs to the route, which cannot be opened to a read-only token for
    // one of its four operations. The console reads the same rows through
    // `POST /api/v1/resources/kv/list`, which a read-only token may call.
    if path.starts_with("/api/v1/locks") {
        return ReadWrite;
    }
    // EPHEMERAL_QUEUES.md §3.9 — everything else on the family: pop, ack,
    // configure, reset and the queue delete. They already land on the
    // fallthrough, and the whole point of writing them is that the fallthrough
    // is not a decision: `webdoc/scripts/gen-routes.mjs` mirrors this function
    // behind a fingerprint and PUBLISHES the result, so a level nobody chose
    // becomes a level the site advertises. The DELETE is ReadWrite and not Admin
    // — unlike a durable queue delete, which destroys committed history — because
    // here it destroys only what was already promised to be lost (§1.2).
    if path.starts_with("/api/v1/ephemeral") {
        return ReadWrite;
    }

    // -------- READ_WRITE (pop / ack / transaction / lease / configure / seek
    //          / subscription / traces POST / message DELETE / unknown) --------
    ReadWrite
}

/// The calls one broker of this cluster makes on another with no client
/// behind them (`handlers/ephemeral.rs`, §3.7 across raft nodes): the ring
/// hand-over, the leaving notice and the readiness probe. They prove
/// themselves with the cluster token ([`is_peer_call`]), never a JWT: there is
/// no end user to present one, and a broker holds no key to mint one. Exact
/// method and path: every other route stays a client's. A call that a broker
/// relays for a client, a push, a pop or an ack of an ephemeral queue among
/// them, re-presents its caller's own credential, or was checked before it
/// was relayed ([`checked_by_a_broker`]).
const PEER_CALLS: [(&str, &str); 4] = [
    ("POST", "/api/v1/ephemeral/_adopt"),
    ("POST", "/api/v1/ephemeral/_leaving"),
    ("GET", "/api/v1/ephemeral/_ready"),
    ("POST", "/api/v1/kafka/_txn/stage"),
];

/// Is this one broker's call on another ([`PEER_CALLS`]), proven by the
/// forward mark and the cluster token (`peerclient::verified_relay`, compared
/// in constant time)? Never true on a cluster without `QUEEN_RAFT_TOKEN`: the
/// mark alone is a header anyone can send. The token is the one every Raft
/// RPC carries — whoever holds it can already vote and append — so believing
/// it here grants nothing it did not.
pub(crate) fn is_peer_call(method: &Method, path: &str, headers: &axum::http::HeaderMap) -> bool {
    PEER_CALLS
        .iter()
        .any(|(m, p)| method.as_str() == *m && path == *p)
        && crate::peerclient::verified_relay(headers)
}

/// Is this a call that another broker of this cluster took from a client and
/// relays without a credential? That broker checked the caller itself: behind
/// the console's own port (`QUEEN_PROXY_PORT`) the proxy does, and takes the
/// credential off, so the relay has none to re-present. Until 2026-12-30 the
/// other broker's PORT refused it with `JWT_ENABLED`. Proven as
/// [`is_peer_call`] is, and on the paths brokers call alone. A relay that
/// does carry its caller's credential is checked here too.
fn checked_by_a_broker(path: &str, headers: &axum::http::HeaderMap) -> bool {
    !headers.contains_key(header::AUTHORIZATION)
        && crate::peerclient::is_peer_path(path)
        && crate::peerclient::verified_relay(headers)
}

fn extract_bearer(req: &Request) -> Option<String> {
    let raw = req.headers().get(header::AUTHORIZATION)?.to_str().ok()?;
    if raw.len() > 7 && raw[..7].eq_ignore_ascii_case("bearer ") {
        Some(raw[7..].to_string())
    } else {
        // Some clients send the bare token with no "Bearer " prefix.
        Some(raw.to_string())
    }
}

fn error_response(code: StatusCode, msg: &str) -> Response {
    (
        code,
        [(header::CONTENT_TYPE, "application/json")],
        format!("{{\"error\":\"{msg}\"}}"),
    )
        .into_response()
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// The router's authorization, for a call that never became an HTTP request:
/// the in-process Kafka facade's typed record path (src/kafka_inproc.rs). Same
/// rules as [`auth_middleware`] for the route the call stands for — auth off,
/// a skipped or public route, a missing or invalid bearer, a level the claims
/// do not allow, `JWT_REPORT_ONLY` — answering the JWT subject when there is
/// one.
pub async fn authorize_route(
    auth: &Authenticator,
    method: &Method,
    path: &str,
    token: Option<&str>,
) -> Result<Option<String>, (StatusCode, &'static str)> {
    let Some(level) = auth.level_to_show(method, path) else {
        return Ok(None);
    };
    let checked = auth.check(token, level).await;
    let Err(refusal) = checked else {
        return checked;
    };
    failures::note_in_process(method.as_str(), path, refusal, auth.cfg.report_only);
    if auth.cfg.report_only {
        return Ok(None);
    }
    Err(refusal)
}

/// Global axum layer. When auth is disabled it is a transparent pass-through
/// that stamps `AuthedSub(None)`. When enabled it enforces the route's required
/// level, short-circuiting 401 (missing/invalid token) or 403 (valid token,
/// insufficient level), and on success stamps the authenticated `sub`. What it
/// refuses it counts, and says who sends it ([`failures`]); with
/// `JWT_REPORT_ONLY` that is all it does, and the call goes on as with auth
/// disabled.
pub async fn auth_middleware(
    State(auth): State<Arc<Authenticator>>,
    mut req: Request,
    next: Next,
) -> Response {
    let mut sub = None;
    // Another broker of this cluster handing rings over, announcing it is
    // leaving or probing this node is proven by the cluster token, not a JWT,
    // and so is a call it checked itself.
    let (path, headers) = (req.uri().path(), req.headers());
    let level = auth.level_to_show(req.method(), path).filter(|_| {
        !is_peer_call(req.method(), path, headers) && !checked_by_a_broker(path, headers)
    });
    if let Some(level) = level {
        let token = extract_bearer(&req);
        match auth.check(token.as_deref(), level).await {
            Ok(authed) => sub = authed,
            Err((code, msg)) => {
                // A call another broker passed on was counted there.
                if !crate::peerclient::verified_relay(req.headers()) {
                    failures::note_request(&req, (code, msg), auth.cfg.report_only);
                }
                if !auth.cfg.report_only {
                    return error_response(code, msg);
                }
            }
        }
    }
    req.extensions_mut().insert(AuthedSub(sub));
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SUPPORTED_JWT_ALGORITHMS;

    /// Every `alg` a token header can carry, i.e. every input `check_alg_allowed`
    /// can be asked about. Kept honest by `every_alg_is_exhaustive` below.
    const EVERY_ALG: &[Algorithm] = &[
        Algorithm::HS256,
        Algorithm::HS384,
        Algorithm::HS512,
        Algorithm::ES256,
        Algorithm::ES384,
        Algorithm::RS256,
        Algorithm::RS384,
        Algorithm::RS512,
        Algorithm::PS256,
        Algorithm::PS384,
        Algorithm::PS512,
        Algorithm::EdDSA,
    ];

    /// Compile-time guard, not a runtime one: `jsonwebtoken::Algorithm` is not
    /// `#[non_exhaustive]`, so adding a variant upstream breaks THIS match, which
    /// is the reminder to add it to `EVERY_ALG` (a stale `EVERY_ALG` would make the
    /// parity test below silently stop covering the new algorithm).
    #[allow(dead_code)]
    fn every_alg_is_exhaustive(a: Algorithm) {
        match a {
            Algorithm::HS256
            | Algorithm::HS384
            | Algorithm::HS512
            | Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512
            | Algorithm::EdDSA => {}
        }
    }

    /// An enabled auth config carrying EVERY kind of key material, so
    /// `validate()` answers only the question these tests ask — "is this
    /// algorithm NAME supported?" — and never the independent question of
    /// whether the key material suits it.
    fn cfg_with_alg(algorithm: &str) -> AuthConfig {
        AuthConfig {
            enabled: true,
            report_only: false,
            algorithm: algorithm.to_string(),
            secret: "secret".into(),
            public_key: "pem".into(),
            jwks_url: "https://example.invalid/jwks".into(),
            jwks_refresh_interval_seconds: 3600,
            jwks_request_timeout_ms: 5000,
            issuer: String::new(),
            audience: String::new(),
            clock_skew_seconds: 30,
            skip_paths: Vec::new(),
            roles_claim: "role".into(),
            roles_array_claim: "roles".into(),
            role_admin: "admin".into(),
            role_read_write: "read-write".into(),
            role_read_only: "read-only".into(),
            role_write_only: "write-only".into(),
        }
    }

    /// Would the REQUEST-time verifier ever let a token through with this value
    /// configured? `check_alg_allowed` answers per token `alg`, so the question
    /// "is this configured value usable at all" is asked by sweeping every alg:
    /// an unknown `JWT_ALGORITHM` falls to the `_ => false` arm and matches none.
    fn verifier_accepts(algorithm: &str) -> bool {
        let a = Authenticator::new(cfg_with_alg(algorithm));
        EVERY_ALG
            .iter()
            .any(|&alg| a.check_alg_allowed(alg).is_ok())
    }

    fn boot_accepts(algorithm: &str) -> bool {
        cfg_with_alg(algorithm).validate().is_ok()
    }

    /// The regression this test exists for: `config.rs` refused HS384/HS512 at
    /// boot while `auth.rs` implemented them, so the broker died on a value its
    /// own verifier could serve — and the only way to accept an HS512 token was
    /// `auto`, which also accepts the other six.
    ///
    /// The property is stronger than a list: for EVERY candidate spelling, the
    /// two sides must give the same verdict. Adding an algorithm to either side
    /// alone fails here, in whichever direction the drift happens.
    #[test]
    fn boot_and_the_verifier_accept_the_same_algorithms() {
        let candidates = [
            // The supported set.
            "HS256", "HS384", "HS512", "RS256", "RS384", "RS512", "EdDSA", "auto",
            // Deliberately unsupported: implemented by `jsonwebtoken` but not
            // wired here (ES*/PS*), plus the near-misses and the empty value, so
            // the two sides are pinned on their REFUSALS too, not just their
            // acceptances.
            "ES256", "ES384", "PS256", "PS384", "PS512", "none", "None", "HS128", "hs256", "RS128",
            "eddsa", "", "   ",
        ];
        for c in candidates {
            assert_eq!(
                boot_accepts(c),
                verifier_accepts(c),
                "JWT_ALGORITHM={c:?}: boot validation and the verifier disagree \
                 (config.rs::AuthConfig::validate vs auth.rs::check_alg_allowed)"
            );
        }
    }

    /// The set itself, pinned. The property above only proves the two sides
    /// AGREE; this proves they agree on the intended set rather than on some
    /// other one both drifted to together.
    #[test]
    fn the_supported_set_is_exactly_these_eight() {
        assert_eq!(
            SUPPORTED_JWT_ALGORITHMS,
            &["HS256", "HS384", "HS512", "RS256", "RS384", "RS512", "EdDSA", "auto"],
        );
        for alg in SUPPORTED_JWT_ALGORITHMS {
            assert!(boot_accepts(alg), "{alg} is in the set but boot refuses it");
            assert!(
                verifier_accepts(alg),
                "{alg} is in the set but the verifier refuses it"
            );
        }
    }

    /// The third copy of the list was the error MESSAGE, which named the set to
    /// the operator staring at a dead boot. It is built from the const now, so
    /// this pins the wording the const produces.
    #[test]
    fn the_boot_error_names_every_supported_algorithm() {
        let err = cfg_with_alg("ES256").validate().unwrap_err();
        for alg in SUPPORTED_JWT_ALGORITHMS {
            assert!(
                err.contains(*alg),
                "{alg} missing from the boot error: {err}"
            );
        }
        assert!(
            err.contains("use HS256, HS384, HS512, RS256, RS384, RS512, EdDSA, or auto"),
            "unexpected phrasing: {err}"
        );
    }

    /// Widening the allow-list must not have widened the key-material check:
    /// the HS family still boots on a secret alone, and the asymmetric families
    /// still demand a public key or a JWKS URL.
    #[test]
    fn key_material_is_still_required_per_family() {
        let hs_only_secret = |alg: &str| {
            let mut c = cfg_with_alg(alg);
            c.public_key = String::new();
            c.jwks_url = String::new();
            c.validate()
        };
        for alg in ["HS256", "HS384", "HS512", "auto"] {
            assert!(
                hs_only_secret(alg).is_ok(),
                "{alg} should boot on JWT_SECRET alone"
            );
        }
        for alg in [
            "HS256", "HS384", "HS512", "RS256", "RS384", "RS512", "EdDSA", "auto",
        ] {
            let mut c = cfg_with_alg(alg);
            c.secret = String::new();
            c.public_key = String::new();
            c.jwks_url = String::new();
            assert!(
                c.validate().is_err(),
                "{alg} with NO key material must not boot"
            );
        }
        for alg in ["RS256", "RS384", "RS512", "EdDSA"] {
            let mut c = cfg_with_alg(alg);
            c.public_key = String::new();
            c.jwks_url = String::new();
            assert!(
                c.validate().is_err(),
                "{alg} must not boot on a secret alone"
            );
        }
        // Disabled auth validates whatever it is given: the middleware is a
        // pass-through, so an unsupported value is inert rather than fatal.
        let mut off = cfg_with_alg("ES256");
        off.enabled = false;
        assert!(off.validate().is_ok());
    }

    /// The three calls between brokers — the ring hand-over, the leaving
    /// notice, the readiness probe — pass on the forward mark and the cluster
    /// token whatever else they carry, and only they, at their exact method and
    /// path: no client route is one of them, and the mark alone, the token
    /// alone or a wrong token proves nothing.
    #[test]
    fn only_the_calls_between_brokers_pass_on_the_cluster_token() {
        use crate::peerclient::{FWD_HEADER, TOKEN_HEADER};
        let token = crate::peerclient::test_token();
        let h = |pairs: &[(&'static str, &str)]| {
            let mut m = axum::http::HeaderMap::new();
            for (k, v) in pairs {
                m.insert(*k, axum::http::HeaderValue::from_str(v).unwrap());
            }
            m
        };
        let proven = h(&[(FWD_HEADER, "1"), (TOKEN_HEADER, token)]);
        assert!(is_peer_call(
            &Method::POST,
            "/api/v1/ephemeral/_adopt",
            &proven
        ));
        assert!(is_peer_call(
            &Method::POST,
            "/api/v1/ephemeral/_leaving",
            &proven
        ));
        assert!(is_peer_call(
            &Method::GET,
            "/api/v1/ephemeral/_ready",
            &proven
        ));

        assert!(!is_peer_call(
            &Method::GET,
            "/api/v1/ephemeral/_adopt",
            &proven
        ));
        assert!(!is_peer_call(
            &Method::POST,
            "/api/v1/ephemeral/_ready",
            &proven
        ));
        assert!(!is_peer_call(
            &Method::POST,
            "/api/v1/ephemeral/_adopt/",
            &proven
        ));
        for path in [
            "/api/v1/ephemeral/push",
            "/api/v1/ephemeral/ack",
            "/api/v1/ephemeral/reset",
            "/api/v1/ephemeral/configure",
            "/api/v1/push",
            "/api/v1/system/maintenance",
        ] {
            assert!(!is_peer_call(&Method::POST, path, &proven), "{path}");
        }
        assert!(!is_peer_call(
            &Method::GET,
            "/api/v1/ephemeral/pop",
            &proven
        ));

        let adopt = |hs: &axum::http::HeaderMap| {
            is_peer_call(&Method::POST, "/api/v1/ephemeral/_adopt", hs)
        };
        assert!(!adopt(&h(&[(FWD_HEADER, "1")])), "the mark alone");
        assert!(!adopt(&h(&[(TOKEN_HEADER, token)])), "the token alone");
        assert!(!adopt(&h(&[(FWD_HEADER, "1"), (TOKEN_HEADER, "guess")])));
        assert!(!adopt(&h(&[])));
    }

    /// PLAN_QUEEN_KAFKA.md C2. `POST /api/v1/fetch` reads a log and writes
    /// nothing, so it must sit with the other message reads and NOT on the
    /// ReadWrite fallthrough — a read-only token that takes 403 on a read is
    /// the failure this arm exists to prevent. Its neighbours are pinned in
    /// the same test because the value of stating the level is that the
    /// STATEMENT is what is checked, not the fallthrough.
    #[test]
    fn a_fetch_is_a_read_and_a_push_is_still_a_write() {
        let post = Method::POST;
        assert_eq!(
            route_access_level(&post, "/api/v1/fetch"),
            AccessLevel::ReadOnly
        );
        // The method is part of the decision: a future verb on the same path
        // must not inherit this level by accident.
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/fetch"),
            AccessLevel::ReadWrite
        );
        // Unchanged neighbours: produce stays write-only, consume stays
        // read-write (a pop takes a lease and moves a cursor).
        assert_eq!(
            route_access_level(&post, "/api/v1/push"),
            AccessLevel::WriteOnly
        );
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/pop/queue/orders"),
            AccessLevel::ReadWrite
        );
    }

    /// `POST /api/v1/fetch/offsets` answers which offset a log had reached at
    /// a time: a read-only token that may fetch may ask it, and the arm is
    /// method- and path-exact like the fetch arm.
    #[test]
    fn the_offset_for_a_time_is_a_read_like_the_fetch_it_feeds() {
        let post = Method::POST;
        assert_eq!(
            route_access_level(&post, "/api/v1/fetch/offsets"),
            AccessLevel::ReadOnly
        );
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/fetch/offsets"),
            AccessLevel::ReadWrite
        );
        assert_eq!(
            route_access_level(&post, "/api/v1/fetch/offsets/x"),
            AccessLevel::ReadWrite
        );
    }

    /// PLAN_S3_SINK.md §5.1. `POST /api/v1/partitions/changed` is the fetch
    /// arm's twin: a pure read that must NOT land on the ReadWrite
    /// fallthrough, or a read-only token is refused the one route that tells it
    /// what partitions exist.
    #[test]
    fn partition_discovery_is_a_read_like_the_fetch_it_feeds() {
        let post = Method::POST;
        assert_eq!(
            route_access_level(&post, "/api/v1/partitions/changed"),
            AccessLevel::ReadOnly
        );
        assert_eq!(
            route_access_level(&post, "/api/v1/partitions/changed"),
            route_access_level(&post, "/api/v1/fetch"),
            "discovery hands out strictly less than the fetch beside it"
        );
        // The method is part of the decision, same as the fetch arm.
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/partitions/changed"),
            AccessLevel::ReadWrite
        );
        // ...and the arm is exact: no neighbouring path inherits it.
        assert_eq!(
            route_access_level(&post, "/api/v1/partitions"),
            AccessLevel::ReadWrite
        );
    }

    /// PLAN_DASHBOARD_ACTIONS.md §2.5. The console's KV list is a POST because
    /// its cursor is a key, and a POST defaults to ReadWrite here — so without
    /// its own arm the broker would demand write access to BROWSE, and a
    /// read-only JWT (the dashboard's Viewer, broker-direct) would see a 403 on
    /// the one page whose whole purpose is looking.
    #[test]
    fn the_console_kv_list_is_a_read_even_though_it_is_a_post() {
        let post = Method::POST;
        assert_eq!(
            route_access_level(&post, "/api/v1/resources/kv/list"),
            AccessLevel::ReadOnly
        );
        assert_eq!(
            route_access_level(&post, "/api/v1/resources/kv/list"),
            route_access_level(&post, "/api/v1/fetch"),
            "the same reason as the fetch: a read whose request is a body"
        );
        // The arm is method- and path-exact. A future verb on the path, or a
        // neighbouring path, does not inherit the level — which is the whole
        // difference between a decision and a fallthrough.
        assert_eq!(
            route_access_level(&Method::DELETE, "/api/v1/resources/kv/list"),
            AccessLevel::ReadWrite
        );
        assert_eq!(
            route_access_level(&post, "/api/v1/resources/kv"),
            AccessLevel::ReadWrite
        );
        // And POST /api/v1/kv — the batch that can write — is untouched by it.
        assert_eq!(
            route_access_level(&post, "/api/v1/kv"),
            AccessLevel::ReadWrite
        );
    }

    /// The locks route takes and gives back permits: a read-write token, and
    /// neither a read-only one (its `get` shares a body with `acquire`) nor a
    /// produce-only one.
    #[test]
    fn the_locks_route_is_read_write() {
        assert_eq!(
            route_access_level(&Method::POST, "/api/v1/locks"),
            AccessLevel::ReadWrite
        );
        // Nothing is served under it; whatever is asked there is not a read.
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/locks/daily-report"),
            AccessLevel::ReadWrite
        );
    }

    /// The GET sibling needs no arm of its own: it is already inside the
    /// `/api/v1/resources/` read of the GET block. Pinned anyway, because "it
    /// falls in an existing arm" is a claim that stops being true the day
    /// somebody narrows that arm.
    #[test]
    fn the_console_kv_namespaces_get_is_read_only() {
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/resources/kv/namespaces"),
            AccessLevel::ReadOnly
        );
        // Still a GET decision, not a path one: a write verb on the same path
        // lands on the fallthrough, as it should.
        assert_eq!(
            route_access_level(&Method::POST, "/api/v1/resources/kv/namespaces"),
            AccessLevel::ReadWrite
        );
    }

    #[test]
    fn bulk_dlq_purge_requires_admin_access() {
        assert_eq!(
            route_access_level(&Method::DELETE, "/api/v1/dlq"),
            AccessLevel::Admin
        );
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/dlq"),
            AccessLevel::ReadOnly
        );
    }

    /// PLAN_PG_CONNECTORS.md §3.1: the connectors are read with a read-only
    /// token and written only by an admin — every write verb, on the
    /// collection, one connector and its resync.
    #[test]
    fn connectors_are_read_only_to_read_and_admin_to_write() {
        for path in [
            "/api/v1/connectors",
            "/api/v1/connectors/orders-src",
            "/api/v1/connectors/orders-src/resync",
        ] {
            assert_eq!(
                route_access_level(&Method::GET, path),
                AccessLevel::ReadOnly,
                "GET {path}"
            );
            for method in [Method::PUT, Method::POST, Method::DELETE, Method::PATCH] {
                assert_eq!(
                    route_access_level(&method, path),
                    AccessLevel::Admin,
                    "{method} {path}"
                );
            }
        }
        // A path that merely starts with the same letters is not one of them.
        assert_eq!(
            route_access_level(&Method::PUT, "/api/v1/connectorsx"),
            AccessLevel::ReadWrite
        );
    }

    /// The tenant purge and the quota grant name their target tenant in the
    /// request, so they are operator verbs: Admin on every verb, and the
    /// `/api/v1/system/quota` aliases the same handler answers under agree.
    #[test]
    fn tenant_purge_and_quota_grants_require_admin_access() {
        for path in ["/api/v1/resources/tenant", "/api/v1/resources/quota"] {
            for method in [
                Method::GET,
                Method::POST,
                Method::PUT,
                Method::PATCH,
                Method::DELETE,
            ] {
                assert_eq!(
                    route_access_level(&method, path),
                    AccessLevel::Admin,
                    "{method} {path}"
                );
            }
        }
        for alias in ["/api/v1/system/quota", "/api/v1/system/quotas"] {
            assert_eq!(
                route_access_level(&Method::POST, alias),
                route_access_level(&Method::POST, "/api/v1/resources/quota"),
                "{alias} and /api/v1/resources/quota are one handler"
            );
        }
        // Path-exact: the `/api/v1/resources/` reads keep their level.
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/resources/queues"),
            AccessLevel::ReadOnly
        );
        assert_eq!(
            route_access_level(&Method::POST, "/api/v1/resources/kv/list"),
            AccessLevel::ReadOnly
        );
    }

    /// The same rule through the middleware the router runs, with real
    /// tokens: a read-write token is refused both verbs with 403, an admin
    /// token reaches the handler, a missing token is a 401. The in-process
    /// Kafka path (`authorize_route`) answers the same.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn a_read_write_token_is_refused_the_tenant_purge_and_the_quota_grant() {
        use axum::body::Body;

        let mut cfg = cfg_with_alg("HS256");
        cfg.public_key = String::new();
        cfg.jwks_url = String::new();
        let auth = Authenticator::new(cfg);
        let token = |role: &str| {
            jsonwebtoken::encode(
                &jsonwebtoken::Header::new(Algorithm::HS256),
                &serde_json::json!({"sub": format!("t-{role}"), "role": role}),
                &jsonwebtoken::EncodingKey::from_secret(b"secret"),
            )
            .expect("sign")
        };
        let router = axum::Router::new().fallback(|| async { "reached" }).layer(
            axum::middleware::from_fn_with_state(auth.clone(), auth_middleware),
        );
        let status = |method: Method, uri: &'static str, bearer: Option<String>| {
            let router = router.clone();
            async move {
                let mut req = axum::http::Request::builder().method(method).uri(uri);
                if let Some(t) = bearer {
                    req = req.header(header::AUTHORIZATION, format!("Bearer {t}"));
                }
                queen_proxy::upstream::Upstream::InProcess(router)
                    .call(req.body(Body::empty()).expect("request"))
                    .await
                    .expect("in-process call")
                    .status()
            }
        };
        let routes = [
            (
                Method::DELETE,
                "/api/v1/resources/tenant?tenant=aabbccdd-1122-3344-5566-778899aabbcc",
            ),
            (Method::POST, "/api/v1/resources/quota"),
        ];
        for (method, uri) in routes {
            assert_eq!(
                status(method.clone(), uri, None).await,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} without a token"
            );
            for role in ["read-only", "write-only", "read-write"] {
                assert_eq!(
                    status(method.clone(), uri, Some(token(role))).await,
                    StatusCode::FORBIDDEN,
                    "{method} {uri} as {role}"
                );
            }
            assert_eq!(
                status(method.clone(), uri, Some(token("admin"))).await,
                StatusCode::OK,
                "{method} {uri} as admin"
            );
            let path = uri.split('?').next().unwrap_or(uri);
            assert_eq!(
                authorize_route(&auth, &method, path, Some(&token("read-write")))
                    .await
                    .map_err(|(code, _)| code),
                Err(StatusCode::FORBIDDEN),
                "{method} {path} in-process as read-write"
            );
            assert!(
                authorize_route(&auth, &method, path, Some(&token("admin")))
                    .await
                    .is_ok(),
                "{method} {path} in-process as admin"
            );
        }
    }

    /// HS256 with the secret of [`signed`], and no other key.
    fn hs256() -> AuthConfig {
        let mut cfg = cfg_with_alg("HS256");
        cfg.public_key = String::new();
        cfg.jwks_url = String::new();
        cfg
    }

    /// A token of `role` that [`hs256`] accepts.
    fn signed(role: &str) -> String {
        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &serde_json::json!({"sub": format!("t-{role}"), "role": role}),
            &jsonwebtoken::EncodingKey::from_secret(b"secret"),
        )
        .expect("sign")
    }

    /// The routes of the cluster itself (`rsm/facade/groups/cluster.rs`).
    const CLUSTER_ROUTES: [(Method, &str); 17] = [
        (Method::GET, "/api/v1/cluster"),
        (Method::GET, "/api/v1/cluster/advice"),
        (Method::POST, "/api/v1/cluster/advice/a1/dismiss"),
        (Method::POST, "/api/v1/cluster/advice/a1/start"),
        (Method::GET, "/api/v1/cluster/history"),
        (Method::GET, "/api/v1/cluster/homes"),
        (Method::PUT, "/api/v1/cluster/homes/default"),
        (Method::POST, "/api/v1/cluster/homes/move"),
        (Method::GET, "/api/v1/cluster/moves"),
        (Method::POST, "/api/v1/cluster/moves"),
        (Method::GET, "/api/v1/cluster/moves/m1"),
        (Method::POST, "/api/v1/cluster/moves/m1/cancel"),
        (Method::POST, "/api/v1/cluster/moves/m1/release"),
        (Method::POST, "/api/v1/cluster/moves/m1/take-back"),
        (Method::POST, "/api/v1/cluster/moves/m1/undo"),
        (Method::GET, "/api/v1/cluster/sub-clusters"),
        (Method::POST, "/api/v1/cluster/sub-clusters/1/retire"),
    ];

    /// The cluster itself is its operator's: every route under
    /// `/api/v1/cluster`, the reads too, and every write of where a namespace
    /// lives. Until 2026-12-30 all of it was read-write by the fallthrough, so
    /// with auth on any service's token could move another service's namespace
    /// or retire a sub-cluster.
    #[test]
    fn only_an_admin_token_changes_the_cluster() {
        let auth = Authenticator::new(hs256());
        let may = |role: &str, method: &Method, path: &str| {
            let claims = auth.parse_claims(&serde_json::json!({ "role": role }));
            auth.allows(&claims, route_access_level(method, path))
        };
        let writes = [
            (Method::PUT, "/api/v1/namespaces/billing"),
            (Method::PUT, "/api/v1/namespaces/billing/aliases"),
            (Method::POST, "/api/v1/namespaces/billing"),
            (Method::DELETE, "/api/v1/namespaces/billing"),
            // The router takes the name without the slash as well
            // (`nsroute::ns_api`): this one places `billing` too.
            (Method::PUT, "/api/v1/namespacesbilling"),
        ];
        for (method, path) in CLUSTER_ROUTES.iter().chain(&writes) {
            for role in ["read-only", "write-only", "read-write"] {
                assert!(!may(role, method, path), "{method} {path} as {role}");
            }
            assert!(may("admin", method, path), "{method} {path} as admin");
        }
        // Paths that merely start with the same letters are not the cluster's.
        assert_eq!(
            route_access_level(&Method::POST, "/api/v1/clusters"),
            AccessLevel::ReadWrite
        );
    }

    /// The adapter behind the router decodes a path's segments before it
    /// matches them, so a route is reached with any letter of it escaped, and
    /// each spelling must ask for what the plain one asks. Until 2026-12-30 it
    /// did not: `DELETE /api/v1/resources/%71ueues/orders` deleted the queue
    /// for a read-write token.
    #[test]
    fn a_route_spelled_with_an_escape_asks_for_the_same_level() {
        let routes = [
            (Method::DELETE, "/api/v1/resources/queues/orders"),
            (Method::DELETE, "/api/v1/consumer-groups/billing"),
            (
                Method::DELETE,
                "/api/v1/consumer-groups/billing/queues/orders",
            ),
            (Method::GET, "/api/v1/messages/p1/t1"),
            (Method::PUT, "/api/v1/namespaces/billing"),
        ];
        for (method, plain) in routes.iter().chain(&CLUSTER_ROUTES) {
            let level = route_access_level(method, plain);
            for (i, c) in plain.char_indices().skip(1) {
                let escaped = format!("{}%{:02X}{}", &plain[..i], c as u32, &plain[i + 1..]);
                assert_eq!(
                    route_access_level(method, &escaped),
                    level,
                    "{method} {escaped}"
                );
            }
        }
        // The escapes of a name change nothing.
        assert_eq!(
            route_access_level(&Method::DELETE, "/api/v1/resources/queues/a%2Fb%25"),
            AccessLevel::Admin
        );
        assert_eq!(
            route_access_level(&Method::GET, "/api/v1/kv/orders/a%2Fb"),
            AccessLevel::ReadOnly
        );
    }

    /// The map of the namespaces is what a 3.0 client routes by, and it reads
    /// it with its own token, whatever that token may do: one that only pushes
    /// must learn where to push. One namespace's row is a read like any other.
    #[test]
    fn every_role_reads_the_map_that_clients_route_by() {
        let auth = Authenticator::new(hs256());
        let may = |role: &str, path: &str| {
            let claims = auth.parse_claims(&serde_json::json!({ "role": role }));
            auth.allows(&claims, route_access_level(&Method::GET, path))
        };
        for path in ["/api/v1/namespaces", "/api/v1/namespaces/"] {
            for role in ["read-only", "write-only", "read-write", "admin"] {
                assert!(may(role, path), "{path} as {role}");
            }
            // A token the broker can verify, whose role it does not know.
            assert!(!may("auditor", path), "{path} as a role nobody defined");
        }
        for role in ["read-only", "read-write", "admin"] {
            assert!(may(role, "/api/v1/namespaces/billing"), "{role}");
        }
        assert!(!may("write-only", "/api/v1/namespaces/billing"));
    }

    /// One call through the middleware, `bearer` as its token: the status, and
    /// the `sub` its handler saw.
    #[cfg(feature = "server")]
    async fn through(
        auth: &Arc<Authenticator>,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
    ) -> (StatusCode, String) {
        // The middleware reads the cluster's token, and the first reader in
        // this process fixes it.
        crate::peerclient::test_token();
        let router = axum::Router::new()
            .fallback(|sub: axum::extract::Extension<AuthedSub>| async move {
                sub.0 .0.unwrap_or_else(|| "nobody".into())
            })
            .layer(axum::middleware::from_fn_with_state(
                auth.clone(),
                auth_middleware,
            ));
        let mut req = axum::http::Request::builder().method(method).uri(uri);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let resp = queen_proxy::upstream::Upstream::InProcess(router)
            .call(req.body(axum::body::Body::empty()).expect("request"))
            .await
            .expect("in-process call");
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    /// `JWT_REPORT_ONLY`: the calls that auth would refuse are served, as
    /// nobody's, and counted under the reason they would be refused for. A
    /// call whose token passes is its token's. Without the setting the same
    /// calls are refused, and counted the same.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn report_only_counts_what_auth_would_refuse_and_serves_it() {
        let expired = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &serde_json::json!({"sub": "old", "role": "read-write", "exp": 1}),
            &jsonwebtoken::EncodingKey::from_secret(b"secret"),
        )
        .expect("sign");
        let foreign = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &serde_json::json!({"sub": "other", "role": "read-write"}),
            &jsonwebtoken::EncodingKey::from_secret(b"another secret"),
        )
        .expect("sign");
        let cases = [
            (None, "missing", StatusCode::UNAUTHORIZED),
            (Some(expired), "expired", StatusCode::UNAUTHORIZED),
            (Some(foreign), "invalid", StatusCode::UNAUTHORIZED),
            (Some(signed("read-only")), "role", StatusCode::FORBIDDEN),
        ];
        let count = |reason: &str| {
            let i = failures::REASONS.iter().position(|r| *r == reason);
            failures::counts()[i.expect("a reason")]
        };
        for report_only in [true, false] {
            let auth = Authenticator::new(AuthConfig {
                report_only,
                ..hs256()
            });
            for (token, reason, code) in &cases {
                let bearer = token.as_ref().map(|t| format!("Bearer {t}"));
                let headers: Vec<(&str, &str)> = bearer
                    .iter()
                    .map(|b| ("authorization", b.as_str()))
                    .collect();
                let before = count(reason);
                let (status, body) = through(&auth, Method::POST, "/api/v1/ack", &headers).await;
                let in_process =
                    authorize_route(&auth, &Method::POST, "/api/v1/ack", token.as_deref()).await;
                if report_only {
                    assert_eq!(
                        (status, body.as_str()),
                        (StatusCode::OK, "nobody"),
                        "{reason}"
                    );
                    assert_eq!(in_process, Ok(None), "{reason}");
                } else {
                    assert_eq!(status, *code, "{reason}: {body}");
                    assert_eq!(in_process.map_err(|e| e.0), Err(*code), "{reason}");
                }
                // Other tests count too, in this same process.
                assert!(count(reason) >= before + 2, "{reason}, both ways in");
            }
            let ok = format!("Bearer {}", signed("read-write"));
            let (status, body) = through(
                &auth,
                Method::POST,
                "/api/v1/ack",
                &[("authorization", &ok)],
            )
            .await;
            assert_eq!((status, body.as_str()), (StatusCode::OK, "t-read-write"));
        }
    }

    /// What another broker checked and passed on needs no token here: the
    /// cluster's proof is enough, on the paths brokers call on each other and
    /// nowhere else. A relay that carries a credential is judged by it, and a
    /// client that sets the mark has proven nothing.
    #[cfg(feature = "server")]
    #[tokio::test]
    async fn a_call_that_a_broker_checked_and_passed_on_needs_no_token() {
        use crate::peerclient::{FWD_HEADER, SC_FWD_HEADER, TOKEN_HEADER};
        let token = crate::peerclient::test_token();
        let auth = Authenticator::new(hs256());
        let relayed = [
            (Method::POST, "/api/v1/ephemeral/push"),
            (Method::GET, "/api/v1/ephemeral/pop?queue=q"),
            (Method::POST, "/api/v1/ephemeral/reset"),
            (Method::DELETE, "/api/v1/ephemeral/queue/q"),
            (Method::POST, "/api/v1/feed"),
            (Method::POST, "/streams/v1/claim"),
        ];
        for (m, uri) in &relayed {
            for mark in [FWD_HEADER, SC_FWD_HEADER] {
                let proof = [(mark, "1"), (TOKEN_HEADER, token)];
                let (s, sub) = through(&auth, m.clone(), uri, &proof).await;
                assert_eq!((s, sub.as_str()), (StatusCode::OK, "nobody"), "{m} {uri}");
                let bad = [proof[0], proof[1], ("authorization", "Bearer x.y.z")];
                let (s, _) = through(&auth, m.clone(), uri, &bad).await;
                assert_eq!(s, StatusCode::UNAUTHORIZED, "{m} {uri}, a bad token");
                for unproven in [
                    &proof[..1],
                    &proof[1..],
                    &[(mark, "1"), (TOKEN_HEADER, "?")],
                ] {
                    let (s, _) = through(&auth, m.clone(), uri, unproven).await;
                    assert_eq!(s, StatusCode::UNAUTHORIZED, "{m} {uri} {unproven:?}");
                }
            }
        }
        for (m, uri) in [
            (Method::POST, "/api/v1/push"),
            (Method::GET, "/api/v1/pop/queue/q"),
            (Method::GET, "/api/v1/resources/queues"),
            (Method::POST, "/api/v1/cluster/moves"),
            (Method::POST, "/streams/v1/cycle"),
        ] {
            let proof = [(FWD_HEADER, "1"), (TOKEN_HEADER, token)];
            let (s, _) = through(&auth, m.clone(), uri, &proof).await;
            assert_eq!(s, StatusCode::UNAUTHORIZED, "{m} {uri}");
        }
    }

    /// Every request's state holds `validate()`'s, for as long as the request
    /// lives (a waiting pop: its whole wait). With the JWKS download awaited
    /// in place it was 10,328 B, of which the download's HTTP request was
    /// 9.7 KB; boxed in `key_for_kid` it is 720 B. See `state_sizes_tests.rs`
    /// (facade) for the pop's own share.
    #[test]
    fn a_request_does_not_carry_the_key_download() {
        let auth = Authenticator::new(cfg_with_alg("RS256"));
        // Created, never polled: only its size is read.
        let validate = auth.validate("not.a.token");
        let size = std::mem::size_of_val(&validate);
        drop(validate);
        assert!(
            size <= 2048,
            "validate() holds {size} B: it was 10,328 B with the key download awaited in \
             place, and 720 B with it boxed"
        );
    }
}
