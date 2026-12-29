//! Transport: retry, 429 backoff, failover, and Host pinning.
//!
//! Three retry mechanisms sit on top of each other and are deliberately kept
//! apart:
//!
//! 1. **429 in place** — the backend is alive and shedding load. Retried
//!    against the *same* backend with backoff; moving elsewhere would spread
//!    the very traffic the proxy is trying to reduce.
//! 2. **Failover** — a 5xx or a transport fault means this backend is suspect.
//!    Mark it down and try the next one.
//! 3. **Retry** — with a single backend (or failover off) there is nowhere to
//!    move, so the same URL is retried with exponential backoff.
//!
//! A 4xx other than 429 never triggers any of them: it is the caller's
//! mistake, and repeating it just delays the error.

use std::sync::Arc;
use std::time::Duration;

use rand::Rng;
use serde::de::DeserializeOwned;
use serde::Serialize;

use queen_protocol::{
    ErrorBody, PopResponse, PushItem, PushResult, TransactionRequest, TransactionResponse,
};

use crate::config::{Config, RetryKind};
use crate::error::{Error, Result};
use crate::lb::{LoadBalancer, Strategy};
use crate::namespace_router::{FetchFn, NamespaceRouter, RouteHint, ROUTES_PATH, WRONG_GROUP_CODE};
use crate::{pop_frames, push_binary};

/// Per-request knobs.
#[derive(Debug, Clone, Default)]
pub(crate) struct Opts {
    /// Overrides the client timeout. A long-poll pop needs its own, larger than
    /// the poll window.
    pub timeout: Option<Duration>,
    /// Pins this request to a backend on the affinity ring.
    pub affinity_key: Option<String>,
    pub retry_kind: RetryKindOpt,
    /// The body's `Content-Type`, when it is not the client's JSON.
    pub content_type: Option<&'static str>,
    /// Where [`Strategy::Namespace`] should route this request's first attempt.
    pub route: Option<RouteHint>,
    /// Disable the outer 5xx/network retry and failover loop (one attempt, one
    /// backend) for non-idempotent writes (KV `put_if_absent`/`incr`/`delete`/
    /// conditional `put`, lock `release`/`renew`/ownerless `acquire`).
    /// Does not disable 429 in-place retry.
    pub no_failover_retry: bool,
}

pub(crate) type RetryKindOpt = Option<RetryKind>;

impl Opts {
    pub fn affinity(key: Option<String>) -> Self {
        Self {
            affinity_key: key,
            ..Default::default()
        }
    }

    pub fn route(hint: RouteHint) -> Self {
        Self {
            route: Some(hint),
            ..Default::default()
        }
    }

    pub fn with_route(mut self, hint: Option<RouteHint>) -> Self {
        self.route = hint;
        self
    }

    pub fn no_failover_retry(mut self) -> Self {
        self.no_failover_retry = true;
        self
    }

    pub fn kind(mut self, kind: RetryKind) -> Self {
        self.retry_kind = Some(kind);
        self
    }

    pub fn timeout(mut self, t: Duration) -> Self {
        self.timeout = Some(t);
        self
    }
}

#[derive(Debug, Clone, Copy)]
enum Target<'a> {
    Backend(usize),
    Routed {
        base_url: &'a str,
        group: usize,
        seed_idx: Option<usize>,
    },
    /// A node the router asks for its map: nothing to learn from its headers.
    Asked(&'a str),
}

pub(crate) struct HttpClient {
    /// One entry per backend when a Host override is configured (each pins its
    /// connections to that backend's address while advertising the same virtual
    /// Host); otherwise a single shared client used for every backend.
    clients: Vec<reqwest::Client>,
    lb: LoadBalancer,
    config: Config,
}

/// The credential of one attempt: a token from the source, sensitive.
fn bearer(token: &str) -> Result<reqwest::header::HeaderValue> {
    let mut v = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|_| Error::Token("the token is not a valid header value".into()))?;
    v.set_sensitive(true);
    Ok(v)
}

impl HttpClient {
    pub fn new(config: Config) -> Result<Arc<Self>> {
        config.validate()?;

        let lb = LoadBalancer::new(
            config.urls.clone(),
            config.strategy,
            config.affinity_hash_ring,
            config.health_retry_after,
        );

        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/json"),
        );
        if let Some(token) = &config.bearer_token {
            let mut v = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Error::Config("bearer token is not a valid header value".into()))?;
            v.set_sensitive(true);
            headers.insert(reqwest::header::AUTHORIZATION, v);
        }
        for (name, value) in &config.headers {
            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| Error::Config(format!("invalid header name '{name}'")))?;
            let value = reqwest::header::HeaderValue::from_str(value)
                .map_err(|_| Error::Config(format!("invalid value for header '{name}'")))?;
            headers.insert(name, value);
        }

        let clients = match &config.host_header {
            None => vec![build_client(&headers, None)?],
            Some(h) => {
                // curl --resolve semantics: the URL (and so the Host header and
                // the TLS SNI) names the tenant cluster, while the socket goes
                // to the configured address. One client per backend keeps
                // failover working with a single virtual Host.
                let mut out = Vec::with_capacity(lb.urls().len());
                for url in lb.urls() {
                    let addrs = resolve_backend(url)?;
                    out.push(build_client(&headers, Some((&h.hostname, addrs)))?);
                }
                out
            }
        };

        let http = Arc::new(Self {
            clients,
            lb,
            config,
        });

        if http.config.strategy == Strategy::Namespace {
            let weak = Arc::downgrade(&http);
            let fetch: FetchFn = Arc::new(move || {
                let weak = weak.clone();
                Box::pin(async move {
                    let Some(client) = weak.upgrade() else {
                        return Err(Error::Invalid("client closed".into()));
                    };
                    client.get_bytes(ROUTES_PATH, &Opts::default()).await
                })
            });
            let mut nr_cfg = http.config.namespace_routing.clone().unwrap_or_default();
            // With a Host override only the configured nodes can be reached.
            nr_cfg.known_urls_only |= http.config.host_header.is_some();
            let fallback_suspect_ms = http.config.health_retry_after.as_millis() as u64;
            let router =
                NamespaceRouter::new(http.lb.urls(), nr_cfg, fallback_suspect_ms, Some(fetch));
            let weak = Arc::downgrade(&http);
            router.set_probe(Arc::new(move |base| {
                let weak = weak.clone();
                Box::pin(async move {
                    let Some(client) = weak.upgrade() else {
                        return Err(Error::Invalid("client closed".into()));
                    };
                    client.routes_of(&base).await
                })
            }));
            // It starts by itself, at the first answer that names a sub-cluster.
            http.lb.set_namespace_router(router);
        }

        Ok(http)
    }

    /// Read the routing map from the node at `base_url`, once: the router's
    /// question whether this client reaches it.
    async fn routes_of(&self, base_url: &str) -> Result<Vec<u8>> {
        let token = match &self.config.token_source {
            Some(s) => Some(s.get(None).await?),
            None => None,
        };
        let body = self
            .attempt_once(
                reqwest::Method::GET,
                &Target::Asked(base_url),
                ROUTES_PATH,
                None,
                &Opts::default(),
                token.as_deref(),
            )
            .await?;
        Ok(body.unwrap_or_default())
    }

    /// Stop background tasks held by the transport (e.g. the namespace router).
    pub fn close(&self) {
        self.lb.close_namespace_router();
    }

    /// The attached [`NamespaceRouter`], when [`Strategy::Namespace`] is active.
    pub fn namespace_router(&self) -> Option<Arc<NamespaceRouter>> {
        self.lb.namespace_router()
    }

    /// A client to one node, with this client's credentials, timeouts and
    /// retry policy (the JS client's `#nodeClient`): no Host override and the
    /// plain JSON wire, so it speaks to that node exactly as configured.
    pub fn for_node(&self, base_url: &str) -> Result<Arc<HttpClient>> {
        let mut config = self.config.clone();
        config.urls = vec![base_url.to_string()];
        config.strategy = Strategy::RoundRobin;
        config.namespace_routing = None;
        config.host_header = None;
        config.binary_push = false;
        config.push_compression = false;
        config.framed_pop = false;
        HttpClient::new(config)
    }

    /// `https` when the first configured URL is, else `http`.
    pub fn scheme(&self) -> &'static str {
        match self.config.urls.first() {
            Some(u) if u.starts_with("https://") => "https",
            _ => "http",
        }
    }

    /// The URL a request to `backend` should carry.
    ///
    /// With a Host override this is the *virtual* authority; the connection
    /// still reaches the real backend through that backend's pinned client.
    fn request_url(&self, backend: usize, path: &str) -> String {
        let base = &self.lb.urls()[backend];
        match &self.config.host_header {
            None => format!("{base}{path}"),
            Some(h) => {
                let scheme = if base.starts_with("https://") {
                    "https"
                } else {
                    "http"
                };
                match h.port {
                    Some(p) => format!("{scheme}://{}:{}{}", h.hostname, p, path),
                    None => format!("{scheme}://{}{}", h.hostname, path),
                }
            }
        }
    }

    fn client_for(&self, backend: usize) -> &reqwest::Client {
        self.clients.get(backend).unwrap_or(&self.clients[0])
    }

    fn request_url_for(&self, target: &Target<'_>, path: &str) -> String {
        match *target {
            Target::Backend(backend) => self.request_url(backend, path),
            Target::Routed {
                base_url,
                seed_idx: Some(idx),
                ..
            } => {
                if self.config.host_header.is_some() {
                    self.request_url(idx, path)
                } else {
                    format!("{base_url}{path}")
                }
            }
            Target::Routed { base_url, .. } | Target::Asked(base_url) => {
                format!("{base_url}{path}")
            }
        }
    }

    fn client_for_target(&self, target: &Target<'_>) -> &reqwest::Client {
        match *target {
            Target::Backend(backend) => self.client_for(backend),
            Target::Routed {
                seed_idx: Some(idx),
                ..
            } => self.client_for(idx),
            Target::Routed { seed_idx: None, .. } | Target::Asked(_) => &self.clients[0],
        }
    }

    /// Full send: optional namespace-routed first attempt, failover across
    /// backends, retry within one, 429 in place.
    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Vec<u8>>,
        opts: &Opts,
    ) -> Result<Option<Vec<u8>>> {
        let n = self.lb.urls().len();
        let mut attempted: Vec<usize> = Vec::with_capacity(n);
        let mut total_attempted: usize = 0;
        let mut last: Option<Error> = None;

        // Under Strategy::Namespace, the first attempt of a request that names
        // its route goes directly to its namespace's group; whatever the router
        // cannot place, and every retry/failover, falls back to any configured node.
        let routed_target = opts
            .route
            .as_ref()
            .and_then(|h| self.lb.route_url(h))
            .and_then(|(base_url, group)| {
                let seed_idx = self.lb.urls().iter().position(|u| u == &base_url);
                if self.config.host_header.is_some() && seed_idx.is_none() {
                    None
                } else {
                    Some((base_url, group, seed_idx))
                }
            });

        if let Some((base_url, group, seed_idx)) = routed_target {
            let target = Target::Routed {
                base_url: &base_url,
                group,
                seed_idx,
            };
            total_attempted += 1;
            if let Some(idx) = seed_idx {
                attempted.push(idx);
            }

            match self
                .attempt_with_429(method.clone(), &target, path, body.clone(), opts)
                .await
            {
                Ok(v) => {
                    if let Some(idx) = seed_idx {
                        self.lb.mark_healthy(idx);
                    }
                    return Ok(v);
                }
                Err(e) => {
                    if matches!(e, Error::Token(_)) {
                        return Err(e);
                    }
                    let status = e.status();
                    let is_client_error = matches!(status, Some(s) if (400..500).contains(&s));
                    if is_client_error {
                        if is_wrong_group(&e) {
                            self.lb.route_failed(&base_url, true);
                        }
                        return Err(e);
                    }
                    self.lb.route_failed(&base_url, false);
                    if let Some(idx) = seed_idx {
                        self.lb.mark_unhealthy(idx);
                    }
                    if opts.no_failover_retry {
                        return Err(e);
                    }
                    last = Some(e);
                }
            }

            // Routed first attempt failed with a 5xx or transport fault: fall
            // back to configured backends (any broker node can forward).
            // With one configured node there is no other to go to: it gets the
            // attempts and the waits a client of one node has always made.
            let only_seed_is_fresh = self.config.failover && n == 1 && seed_idx.is_none();
            if self.config.failover && n > 1 {
                for _ in 0..n {
                    let backend = self.lb.pick(opts.affinity_key.as_deref());
                    if attempted.contains(&backend) {
                        continue;
                    }
                    attempted.push(backend);
                    total_attempted += 1;
                    let target = Target::Backend(backend);

                    match self
                        .attempt_with_429(method.clone(), &target, path, body.clone(), opts)
                        .await
                    {
                        Ok(v) => {
                            self.lb.mark_healthy(backend);
                            return Ok(v);
                        }
                        Err(e) => {
                            if matches!(e, Error::Token(_)) {
                                return Err(e);
                            }
                            let is_client_error =
                                matches!(e.status(), Some(s) if (400..500).contains(&s));
                            if !is_client_error {
                                self.lb.mark_unhealthy(backend);
                            }
                            if is_client_error {
                                return Err(e);
                            }
                            last = Some(e);
                        }
                    }
                }
            } else if only_seed_is_fresh || self.config.retry_attempts > 1 {
                let (start, first) = if only_seed_is_fresh {
                    (0, None)
                } else {
                    (1, last.take())
                };
                let backend = self.lb.pick(opts.affinity_key.as_deref());
                let target = Target::Backend(backend);
                match self
                    .attempt_with_retry_from(method, &target, path, body, opts, start, first)
                    .await
                {
                    Ok(v) => {
                        self.lb.mark_healthy(backend);
                        return Ok(v);
                    }
                    Err(e) => {
                        let is_client_error =
                            matches!(e.status(), Some(s) if (400..500).contains(&s));
                        if !is_client_error && !matches!(e, Error::Token(_)) {
                            self.lb.mark_unhealthy(backend);
                        }
                        return Err(e);
                    }
                }
            }

            return Err(match last {
                Some(e) if total_attempted > 1 => Error::AllBackendsFailed {
                    attempted: total_attempted,
                    last: Box::new(e),
                },
                Some(e) => e,
                None => Error::Network("no backend available".into()),
            });
        }

        // Non-routed path.
        if opts.no_failover_retry {
            let backend = self.lb.pick(opts.affinity_key.as_deref());
            let target = Target::Backend(backend);
            return match self
                .attempt_with_429(method, &target, path, body, opts)
                .await
            {
                Ok(v) => {
                    self.lb.mark_healthy(backend);
                    Ok(v)
                }
                Err(e) => {
                    let is_client_error = matches!(e.status(), Some(s) if (400..500).contains(&s));
                    if !is_client_error && !matches!(e, Error::Token(_)) {
                        self.lb.mark_unhealthy(backend);
                    }
                    Err(e)
                }
            };
        }

        let use_failover = self.config.failover && n > 1;
        let rounds = if use_failover { n } else { 1 };

        for _ in 0..rounds {
            let backend = self.lb.pick(opts.affinity_key.as_deref());
            if use_failover && attempted.contains(&backend) {
                continue;
            }
            attempted.push(backend);
            let target = Target::Backend(backend);

            let result = if use_failover {
                // Failover already provides the "try elsewhere" behaviour, so
                // one attempt per backend.
                self.attempt_with_429(method.clone(), &target, path, body.clone(), opts)
                    .await
            } else {
                self.attempt_with_retry_from(
                    method.clone(),
                    &target,
                    path,
                    body.clone(),
                    opts,
                    0,
                    None,
                )
                .await
            };

            match result {
                Ok(v) => {
                    self.lb.mark_healthy(backend);
                    return Ok(v);
                }
                Err(e) => {
                    if matches!(e, Error::Token(_)) {
                        return Err(e);
                    }
                    // 429 is not a health signal — the backend answered. Nor is
                    // any other 4xx, which is the caller's fault.
                    let status = e.status();
                    let is_client_error = matches!(status, Some(s) if (400..500).contains(&s));
                    if !is_client_error {
                        self.lb.mark_unhealthy(backend);
                    }
                    if is_client_error {
                        return Err(e);
                    }
                    last = Some(e);
                }
            }
        }

        Err(match last {
            Some(e) if attempted.len() > 1 => Error::AllBackendsFailed {
                attempted: attempted.len(),
                last: Box::new(e),
            },
            Some(e) => e,
            None => Error::Network("no backend available".into()),
        })
    }

    /// Single backend, `retry_attempts` tries with exponential backoff.
    #[allow(clippy::too_many_arguments)]
    async fn attempt_with_retry_from(
        &self,
        method: reqwest::Method,
        target: &Target<'_>,
        path: &str,
        body: Option<Vec<u8>>,
        opts: &Opts,
        start_attempt: u32,
        mut last: Option<Error>,
    ) -> Result<Option<Vec<u8>>> {
        if start_attempt > 0 {
            if let Some(ref e) = last {
                if !e.is_retryable() {
                    return Err(last.unwrap());
                }
                let delay = self.config.retry_delay * 2u32.pow(start_attempt - 1);
                tracing::warn!(
                    path,
                    attempt = start_attempt,
                    delay_ms = delay.as_millis() as u64,
                    error = %e,
                    "retrying request"
                );
                tokio::time::sleep(delay).await;
            }
        }
        for attempt in start_attempt..self.config.retry_attempts {
            match self
                .attempt_with_429(method.clone(), target, path, body.clone(), opts)
                .await
            {
                Ok(v) => return Ok(v),
                Err(e) => {
                    if !e.is_retryable() {
                        return Err(e);
                    }
                    if attempt + 1 < self.config.retry_attempts {
                        let delay = self.config.retry_delay * 2u32.pow(attempt);
                        tracing::warn!(
                            path,
                            attempt = attempt + 1,
                            delay_ms = delay.as_millis() as u64,
                            error = %e,
                            "retrying request"
                        );
                        tokio::time::sleep(delay).await;
                    }
                    last = Some(e);
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Network("retry loop produced no error".into())))
    }

    /// One logical request, transparently absorbing 429s per the policy.
    async fn attempt_with_429(
        &self,
        method: reqwest::Method,
        target: &Target<'_>,
        path: &str,
        body: Option<Vec<u8>>,
        opts: &Opts,
    ) -> Result<Option<Vec<u8>>> {
        let policy = &self.config.retry_429;
        let max_attempts = match opts.retry_kind {
            // A long-poll pop keeps waiting through a throttle unless the
            // application explicitly bounded it.
            Some(RetryKind::Pop) => policy
                .max_attempts
                .filter(|_| policy_was_customized(policy)),
            _ => policy.max_attempts.or(Some(10)),
        };

        let mut tries: u32 = 0;
        let mut refreshed = false;
        loop {
            tries += 1;
            // A fixed credential rides in the client's default headers; a
            // source's token is asked for on every attempt (it is cached).
            let token = match &self.config.token_source {
                Some(s) => Some(s.get(None).await?),
                None => None,
            };
            match self
                .attempt_once(
                    method.clone(),
                    target,
                    path,
                    body.clone(),
                    opts,
                    token.as_deref(),
                )
                .await
            {
                Ok(v) => return Ok(v),
                // A token the broker no longer takes (expired, or its key
                // changed): one new token and the request once more. It
                // counts as no attempt; a second 401 is the caller's.
                Err(e) if e.status() == Some(401) && !refreshed => {
                    let (Some(source), Some(used)) = (&self.config.token_source, &token) else {
                        return Err(e);
                    };
                    refreshed = true;
                    tries -= 1;
                    tracing::warn!(path, "401 with a token source: fetching a new token");
                    source.get(Some(used)).await?;
                }
                Err(e) if e.status() != Some(429) => return Err(e),
                Err(e) => {
                    if let Some(max) = max_attempts {
                        if tries >= max {
                            tracing::warn!(path, attempts = tries, "429 budget exhausted");
                            return Err(e);
                        }
                    }
                    let delay = self.backoff_429(tries - 1, e.retry_after_seconds());
                    tracing::warn!(
                        path,
                        attempt = tries,
                        delay_ms = delay.as_millis() as u64,
                        "rate limited, backing off"
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// `Retry-After` when the server sent one, else exponential backoff — both
    /// jittered ±20% so a fleet of consumers does not come back in lockstep.
    fn backoff_429(&self, attempt: u32, retry_after_seconds: Option<f64>) -> Duration {
        let policy = &self.config.retry_429;
        let base = match retry_after_seconds {
            Some(s) if s.is_finite() && s >= 0.0 => Duration::from_secs_f64(s),
            _ => policy
                .base
                .saturating_mul(2u32.saturating_pow(attempt.min(16)))
                .min(policy.cap),
        };
        let jitter = rand::thread_rng().gen_range(0.8..1.2);
        Duration::from_secs_f64((base.as_secs_f64() * jitter).max(0.0))
    }

    async fn attempt_once(
        &self,
        method: reqwest::Method,
        target: &Target<'_>,
        path: &str,
        body: Option<Vec<u8>>,
        opts: &Opts,
        token: Option<&str>,
    ) -> Result<Option<Vec<u8>>> {
        let url = self.request_url_for(target, path);
        let timeout = opts.timeout.unwrap_or(self.config.timeout);

        let mut req = self
            .client_for_target(target)
            .request(method, &url)
            .timeout(timeout);
        if let Some(t) = token {
            req = req.header(reqwest::header::AUTHORIZATION, bearer(t)?);
        }
        if let Some(content_type) = opts.content_type {
            req = req.header(reqwest::header::CONTENT_TYPE, content_type);
        }
        if let Some(b) = body {
            req = req.body(b);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| map_reqwest_error(e, timeout))?;
        if let Target::Routed {
            base_url, group, ..
        } = *target
        {
            self.lb.observe_route(base_url, group, resp.headers());
        } else {
            self.lb.wake_router(resp.headers());
        }
        let status = resp.status();

        if status == reqwest::StatusCode::NO_CONTENT {
            return Ok(None);
        }

        if !status.is_success() {
            let retry_after = status
                .as_u16()
                .eq(&429)
                .then(|| {
                    resp.headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<f64>().ok())
                })
                .flatten();

            let bytes = resp.bytes().await.unwrap_or_default();
            let parsed: Option<ErrorBody> = serde_json::from_slice(&bytes).ok();
            // The whole answer too, for a caller that reads more than the code.
            let body: Option<Box<serde_json::Value>> = serde_json::from_slice(&bytes)
                .ok()
                .filter(|v: &serde_json::Value| v.is_object())
                .map(Box::new);
            let (message, code) = match parsed {
                Some(b) => (
                    b.error.unwrap_or_else(|| {
                        status.canonical_reason().unwrap_or("error").to_string()
                    }),
                    b.code,
                ),
                None => (
                    status.canonical_reason().unwrap_or("error").to_string(),
                    None,
                ),
            };

            return Err(Error::Http {
                status: status.as_u16(),
                message,
                code,
                retry_after_seconds: retry_after,
                body,
            });
        }

        let bytes = resp
            .bytes()
            .await
            .map_err(|e| Error::Network(e.to_string()))?;
        Ok(if bytes.is_empty() {
            None
        } else {
            Some(bytes.to_vec())
        })
    }

    // ---------------------------------------------------------- typed helpers

    pub async fn get_json<T: DeserializeOwned>(
        &self,
        path: &str,
        opts: &Opts,
    ) -> Result<Option<T>> {
        let body = self.send(reqwest::Method::GET, path, None, opts).await?;
        decode(body)
    }

    pub async fn post_json<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        opts: &Opts,
    ) -> Result<Option<T>> {
        let bytes = serde_json::to_vec(body)?;
        let out = self
            .send(reqwest::Method::POST, path, Some(bytes), opts)
            .await?;
        decode(out)
    }

    /// [`Self::post_json`] whose answer is left as its bytes, for a caller
    /// that decodes it its own way (a feed page: in one pass, or in parts).
    pub(crate) async fn post_bytes<B: Serialize>(
        &self,
        path: &str,
        body: &B,
        opts: &Opts,
    ) -> Result<Option<Vec<u8>>> {
        let bytes = serde_json::to_vec(body)?;
        self.send(reqwest::Method::POST, path, Some(bytes), opts)
            .await
    }

    /// `POST /api/v1/push`.
    ///
    /// With [`Config::binary_push`] the items go out as the binary push body
    /// (with [`Config::push_compression`], framed and compressed here);
    /// otherwise, and for an item that body does not carry, as the JSON
    /// request. The answer is the same either way.
    pub async fn push(&self, items: &[PushItem], opts: &Opts) -> Result<Vec<PushResult>> {
        if self.config.binary_push {
            if let Ok(body) = push_binary::body_of(items, self.config.push_compression) {
                let opts = Opts {
                    content_type: Some(push_binary::CONTENT_TYPE),
                    ..opts.clone()
                };
                // Encoded once: every attempt sends the same bytes (with
                // push_compression, the same message ids).
                let out = self
                    .send(reqwest::Method::POST, "/api/v1/push", Some(body), &opts)
                    .await?;
                return Ok(decode(out)?.unwrap_or_default());
            }
        }
        /// Same wire shape as `queen_protocol::PushRequest`, borrowing the
        /// items: a buffer drain keeps its chunk to put it back on a failure.
        #[derive(Serialize)]
        struct Body<'a> {
            items: &'a [PushItem],
        }
        let results: Option<Vec<PushResult>> = self
            .post_json("/api/v1/push", &Body { items }, opts)
            .await?;
        Ok(results.unwrap_or_default())
    }

    /// `POST /api/v1/transaction`.
    ///
    /// With [`Config::binary_push`] and [`Config::push_compression`] a bundle
    /// that pushes goes out as the binary transaction body: its pushes framed
    /// and compressed here, the rest of it as the JSON head in front of them.
    /// A bundle without pushes, or with a push that carries a trace id, stays
    /// JSON. The results come back in the order of the caller's operations
    /// either way.
    pub async fn transaction(
        &self,
        req: &TransactionRequest,
        opts: &Opts,
    ) -> Result<Option<TransactionResponse>> {
        if self.config.binary_push && self.config.push_compression {
            if let Some((body, order)) = push_binary::transaction_frames(req) {
                let opts = Opts {
                    content_type: Some(push_binary::CONTENT_TYPE),
                    ..opts.clone()
                };
                let out = self
                    .send(
                        reqwest::Method::POST,
                        "/api/v1/transaction",
                        Some(body),
                        &opts,
                    )
                    .await?;
                let mut resp: Option<TransactionResponse> = decode(out)?;
                // The broker answers the head's acks before the pushes.
                if let (Some(resp), Some(order)) = (resp.as_mut(), order.as_deref()) {
                    push_binary::restore_result_order(resp, order);
                }
                return Ok(resp);
            }
        }
        self.post_json("/api/v1/transaction", req, opts).await
    }

    /// One pop: `url` is a pop route with its query string.
    ///
    /// With [`Config::framed_pop`] the request carries `frames=true` and a
    /// framed answer is unpacked into the [`PopResponse`] the JSON answer
    /// parses to. A JSON answer (a broker that does not know the parameter, a
    /// conflated claim, an encrypted queue) is read as always.
    pub async fn pop(&self, url: &str, opts: &Opts) -> Result<Option<PopResponse>> {
        if !self.config.framed_pop {
            return self.get_json(url, opts).await;
        }
        let url = format!(
            "{url}{}frames=true",
            if url.contains('?') { '&' } else { '?' }
        );
        match self.send(reqwest::Method::GET, &url, None, opts).await? {
            Some(bytes) if pop_frames::is_pop_frames(&bytes) => {
                pop_frames::decode_pop_frames(&bytes).map(Some)
            }
            other => decode(other),
        }
    }

    pub async fn post_empty<T: DeserializeOwned>(
        &self,
        path: &str,
        opts: &Opts,
    ) -> Result<Option<T>> {
        let out = self
            .send(reqwest::Method::POST, path, Some(b"{}".to_vec()), opts)
            .await?;
        decode(out)
    }

    pub async fn put_json<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        opts: &Opts,
    ) -> Result<Option<T>> {
        let bytes = serde_json::to_vec(body)?;
        let out = self
            .send(reqwest::Method::PUT, path, Some(bytes), opts)
            .await?;
        decode(out)
    }

    pub async fn delete_json<T: DeserializeOwned>(
        &self,
        path: &str,
        opts: &Opts,
    ) -> Result<Option<T>> {
        let out = self.send(reqwest::Method::DELETE, path, None, opts).await?;
        decode(out)
    }

    /// DELETE with a body — the KV delete route reads an optional `expect`
    /// there. An empty body is legal on that route and is the common case, so
    /// callers that have nothing to say use [`HttpClient::delete_json`].
    pub async fn delete_json_body<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        opts: &Opts,
    ) -> Result<Option<T>> {
        let bytes = serde_json::to_vec(body)?;
        let out = self
            .send(reqwest::Method::DELETE, path, Some(bytes), opts)
            .await?;
        decode(out)
    }

    /// For endpoints that answer with raw bytes (e.g. `GET /api/v1/namespaces`).
    pub async fn get_bytes(&self, path: &str, opts: &Opts) -> Result<Vec<u8>> {
        let out = self.send(reqwest::Method::GET, path, None, opts).await?;
        Ok(out.unwrap_or_default())
    }

    /// For endpoints that answer with something other than JSON (Prometheus
    /// metrics, notably).
    pub async fn get_text(&self, path: &str, opts: &Opts) -> Result<String> {
        let out = self.send(reqwest::Method::GET, path, None, opts).await?;
        Ok(out
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .unwrap_or_default())
    }
}

fn is_wrong_group(e: &Error) -> bool {
    e.code().is_some_and(|c| c.as_str() == WRONG_GROUP_CODE)
        || matches!(
            e,
            Error::Http { message, .. }
                if message == WRONG_GROUP_CODE || message.starts_with("wrong_group:")
        )
}

fn decode<T: DeserializeOwned>(body: Option<Vec<u8>>) -> Result<Option<T>> {
    match body {
        None => Ok(None),
        Some(b) => serde_json::from_slice(&b).map(Some).map_err(|e| {
            Error::Decode(format!(
                "{e} (body: {})",
                truncate(&String::from_utf8_lossy(&b), 256)
            ))
        }),
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

/// Whether the application set its own 429 bounds. A long-poll pop is unbounded
/// *by default*, but an explicit `max_attempts` applies to it too.
fn policy_was_customized(policy: &crate::config::Retry429) -> bool {
    policy.max_attempts != crate::config::Retry429::default().max_attempts
}

fn build_client(
    headers: &reqwest::header::HeaderMap,
    pin: Option<(&str, Vec<std::net::SocketAddr>)>,
) -> Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .default_headers(headers.clone())
        .pool_idle_timeout(Duration::from_secs(30))
        .use_rustls_tls();
    if let Some((host, addrs)) = pin {
        b = b.resolve_to_addrs(host, &addrs);
    }
    b.build()
        .map_err(|e| Error::Config(format!("could not build HTTP client: {e}")))
}

/// Resolve a backend URL's authority to socket addresses, so a Host override
/// can dial it while advertising a different name.
fn resolve_backend(url: &str) -> Result<Vec<std::net::SocketAddr>> {
    use std::net::ToSocketAddrs;

    let rest = url
        .strip_prefix("https://")
        .map(|r| (r, 443u16))
        .or_else(|| url.strip_prefix("http://").map(|r| (r, 80u16)));
    let (rest, default_port) =
        rest.ok_or_else(|| Error::Config(format!("backend URL is not http(s): '{url}'")))?;
    let authority = rest.split('/').next().unwrap_or(rest);

    let (host, port) = if let Some(inner) = authority.strip_prefix('[') {
        let (h, tail) = inner
            .split_once(']')
            .ok_or_else(|| Error::Config(format!("unclosed IPv6 bracket in '{url}'")))?;
        let port = tail
            .strip_prefix(':')
            .map(|p| p.parse::<u16>())
            .transpose()
            .map_err(|_| Error::Config(format!("invalid port in '{url}'")))?
            .unwrap_or(default_port);
        (h.to_string(), port)
    } else {
        match authority.rsplit_once(':') {
            Some((h, p)) => (
                h.to_string(),
                p.parse::<u16>()
                    .map_err(|_| Error::Config(format!("invalid port in '{url}'")))?,
            ),
            None => (authority.to_string(), default_port),
        }
    };

    let addrs: Vec<std::net::SocketAddr> = (host.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| {
            Error::Config(format!(
                "host_header is set, so '{url}' must resolve at construction: {e}"
            ))
        })?
        .collect();
    if addrs.is_empty() {
        return Err(Error::Config(format!("'{url}' resolved to no addresses")));
    }
    Ok(addrs)
}

fn map_reqwest_error(e: reqwest::Error, timeout: Duration) -> Error {
    if e.is_timeout() {
        return Error::Timeout {
            millis: timeout.as_millis() as u64,
        };
    }
    // reqwest nests the real cause (ECONNREFUSED, socket hang up, …) — surface
    // it, otherwise every transport failure reads as a bare "error sending
    // request" and is undiagnosable.
    let mut msg = e.to_string();
    let mut src: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(&e);
    while let Some(s) = src {
        msg = format!("{msg}: {s}");
        src = s.source();
    }
    Error::Network(msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Retry429;

    fn client(cfg: Config) -> Arc<HttpClient> {
        HttpClient::new(cfg).unwrap()
    }

    #[test]
    fn plain_urls_pass_through_unchanged() {
        let c = client(Config::new("http://localhost:6789"));
        assert_eq!(
            c.request_url(0, "/api/v1/push"),
            "http://localhost:6789/api/v1/push"
        );
    }

    #[test]
    fn host_override_rewrites_the_authority_only() {
        let cfg = Config::new("http://127.0.0.1:6789")
            .host_header("acme.eu1.queenmq.cloud")
            .unwrap();
        let c = client(cfg);
        // No port on the override: the virtual URL drops to the scheme default
        // while the socket still goes to 6789.
        assert_eq!(
            c.request_url(0, "/api/v1/push"),
            "http://acme.eu1.queenmq.cloud/api/v1/push"
        );
    }

    #[test]
    fn host_override_keeps_an_explicit_port() {
        let cfg = Config::new("http://127.0.0.1:6789")
            .host_header("acme.local:6711")
            .unwrap();
        let c = client(cfg);
        assert_eq!(c.request_url(0, "/health"), "http://acme.local:6711/health");
    }

    #[test]
    fn host_override_preserves_the_scheme() {
        let cfg = Config::new("https://127.0.0.1:6789")
            .host_header("acme.eu1.queenmq.cloud")
            .unwrap();
        let c = client(cfg);
        assert!(c.request_url(0, "/x").starts_with("https://acme."));
    }

    #[test]
    fn host_override_builds_one_pinned_client_per_backend() {
        let cfg = Config::urls(["http://127.0.0.1:6789", "http://127.0.0.1:6790"])
            .host_header("acme.eu1.queenmq.cloud")
            .unwrap();
        let c = client(cfg);
        assert_eq!(c.clients.len(), 2, "failover needs one pinned client each");
    }

    #[test]
    fn without_an_override_one_client_is_shared() {
        let c = client(Config::urls([
            "http://127.0.0.1:6789",
            "http://127.0.0.1:6790",
        ]));
        assert_eq!(c.clients.len(), 1);
    }

    #[test]
    fn backoff_honours_retry_after_within_jitter() {
        let c = client(Config::new("http://localhost:6789"));
        for _ in 0..50 {
            let d = c.backoff_429(0, Some(2.0)).as_secs_f64();
            assert!((1.6..=2.4).contains(&d), "{d} outside ±20% of 2s");
        }
    }

    #[test]
    fn backoff_grows_exponentially_and_is_capped() {
        let cfg = Config::new("http://localhost:6789").retry_429(Retry429 {
            max_attempts: Some(10),
            base: Duration::from_millis(500),
            cap: Duration::from_secs(4),
        });
        let c = client(cfg);
        // attempt 0 → ~500ms, attempt 1 → ~1s, attempt 2 → ~2s
        assert!((0.4..=0.6).contains(&c.backoff_429(0, None).as_secs_f64()));
        assert!((0.8..=1.2).contains(&c.backoff_429(1, None).as_secs_f64()));
        // and never past the cap (plus jitter)
        for attempt in 3..20 {
            let d = c.backoff_429(attempt, None).as_secs_f64();
            assert!(d <= 4.8, "attempt {attempt} produced {d}s, past the cap");
        }
    }

    #[test]
    fn pop_is_unbounded_by_default_but_respects_an_explicit_bound() {
        let default = Retry429::default();
        assert!(!policy_was_customized(&default));

        let custom = Retry429 {
            max_attempts: Some(3),
            ..Default::default()
        };
        assert!(policy_was_customized(&custom));

        let unbounded = Retry429 {
            max_attempts: None,
            ..Default::default()
        };
        assert!(policy_was_customized(&unbounded));
    }

    #[test]
    fn decode_maps_an_empty_body_to_none() {
        let got: Option<serde_json::Value> = decode(None).unwrap();
        assert!(got.is_none());
    }

    #[test]
    fn decode_reports_the_offending_body() {
        let err = decode::<serde_json::Value>(Some(b"not json".to_vec())).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("not json"), "{msg}");
    }

    #[test]
    fn truncate_respects_char_boundaries() {
        let s = "à".repeat(200);
        let t = truncate(&s, 11);
        assert!(t.ends_with('…'));
        assert!(t.len() <= 14);
    }

    #[test]
    fn resolve_backend_handles_the_authority_forms() {
        assert!(resolve_backend("http://127.0.0.1:6789").is_ok());
        assert!(resolve_backend("http://127.0.0.1").is_ok());
        assert!(resolve_backend("http://[::1]:6789").is_ok());
        assert!(resolve_backend("http://127.0.0.1:6789/some/path").is_ok());
        assert!(resolve_backend("ftp://127.0.0.1").is_err());
        assert!(resolve_backend("http://127.0.0.1:notaport").is_err());
    }
}
