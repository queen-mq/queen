//! Route classification — the executable form of PLAN_QUEEN_PROXY_CLOUD.md §14.
//! Every broker route falls into exactly one class; anything unknown under /api,
//! /streams or /internal is Blocked by default (fail closed), everything else
//! (the SPA fallback) is Read.
//!
//! This file is the enforcement spec. Owned by the orchestrator — agents must
//! not edit it; report desired changes instead.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Feature {
    Streams,
    Traces,
    /// PLAN_KV_TIMERS.md §9.8 P1. `plans.features` is deliberately open JSONB,
    /// so gating these is a data change, not a migration — and until a plan
    /// says otherwise the key is missing, which `parse_features` reads as
    /// false. A cell that has never heard of KV therefore denies it.
    Kv,
    Timers,
    /// EPHEMERAL_QUEUES.md §5.1. Same posture as `Kv`/`Timers` and for the
    /// same reason: the plan key is `ephemeral`, a missing key is false
    /// (`parse_features`), so a cell whose plan has never heard of the RAM
    /// class denies it. The broker's own grant row is the second lock — the
    /// family is deliberately double-gated (§8).
    Ephemeral,
}

/// Which half of PLAN_KV_TIMERS.md §9.5 a gated request sits on. The plan
/// gate (`Feature`) says whether the tenant may touch the family at all; this
/// says what happens to the request when the tenant is over a quota, and the
/// two decisions are genuinely independent.
///
/// The trap this exists to avoid (§9.6): `POST /api/v1/timers` carries
/// `cancel` in the SAME array as `schedule`. Classifying the family as a
/// Produce variant — which is what makes the storage/monthly blocks apply
/// automatically — would 403 the cancels too, while nothing stops an
/// already-scheduled fire on its own. The tenant would keep producing
/// messages it has lost the ability to stop, until the horizon or an operator.
/// The block would produce the opposite of its purpose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GatedOp {
    /// GET. Read-level authorization, never quota-blocked.
    Read,
    /// Grows stored state (PUT). Write-level authorization, blocked exactly
    /// like `Produce` — this is the half a storage quota is FOR.
    Grow,
    /// Write-level authorization and never quota-blocked. Two populations:
    /// the DELETE/cancel paths, which are how a full tenant gets back under
    /// its quota and how a firing timer gets stopped (§9.5, §9.6); and the
    /// pre-existing gated surfaces (traces, and the streams register/state
    /// routes), which have never been on the storage gate. The streams CYCLE
    /// left this class deliberately (2026-08-27 tenant-compat decision): its
    /// sink emits are produce, so it is `Mixed` below — that is not the
    /// "silent join" this doc used to warn against, it is the feature.
    Open,
    /// One array, both halves: `POST /api/v1/kv`, `POST /api/v1/timers` and
    /// `POST /streams/v1/cycle` (sink push_items + the source ack in one
    /// body). Blocked only when the body really contains a growing op, and
    /// then the WHOLE batch is refused with a named reason rather than half
    /// of it silently dropped (§9.6). For the cycle the growing half is a
    /// non-empty `push_items`; an ack-/state-only cycle always passes, or a
    /// blocked tenant could never drain its source backlog.
    Mixed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteClass {
    /// push, transaction — counts messages, may implicitly create queues/partitions
    Produce,
    /// pop/ack/lease and the C2 fetch — parked gauge applies on wait=true pops
    Consume,
    /// configure, deletes, seeks, subscription changes
    QueueAdmin,
    /// listings, status, analytics, dlq/messages reads
    Read,
    /// plan-gated feature surfaces. The `GatedOp` half is the quota decision
    /// (§9.5/§9.6), NOT a second feature flag.
    Gated(Feature, GatedOp),
    /// Cell-wide surfaces a live OPERATOR principal may open (F3). Not
    /// tenant-scopable, so they are unreachable for every tenant credential —
    /// a non-operator gets the same 404 a `Blocked` route gives, and on a cell
    /// with `QUEEN_PROXY_OPERATOR_ENABLED` off the 404 is returned before
    /// authentication runs at all.
    Operator,
    /// operator-only broker surfaces — never exposed to tenants
    Blocked,
}

/// The EXACT set of otherwise-blocked broker surfaces a live operator may
/// open. Everything else `classify` blocks stays blocked for EVERY principal:
/// `/api/v1/migration/*`, `/internal/*`, `/api/v1/stats/refresh`, the
/// discovery `GET /api/v1/pop`, bare `/metrics`, the broker's own `/status`,
/// the rest of `/api/v1/system/*` and the rest of `/api/v1/raft/*` (the
/// liveness probe) are not dashboard data. The two raft routes are the System
/// page's replicated log and members: GET-only at the broker, cell-wide by
/// nature (every node, its log, its disk). The health score
/// (`/api/v1/status/health`) is NOT here: it is an open read whose broker
/// leaves the nodes out for every caller but a live operator, on the mark
/// `gateway::stamp_tenant_view` sets.
fn is_operator_route(p: &str) -> bool {
    matches!(
        p,
        "/api/v1/status"
            | "/api/v1/analytics/system-metrics"
            | "/api/v1/analytics/worker-metrics"
            | "/api/v1/raft/status"
            | "/api/v1/raft/members"
            | "/metrics/prometheus"
    )
}

/// The exact shapes the broker serves under `/api/v1/cluster`
/// (PLAN_GROUPS_AND_MOVES_API.md, `rsm/facade/groups/cluster.rs`): the
/// sub-cluster overview, history, sub-clusters list & retire, moves list /
/// detail / start / cancel / undo / take-back / restore-release, and advice
/// list / start / dismiss. Cell-wide by nature (every node, sub-cluster,
/// tenant namespace and live move on this cell), so every verb is
/// `RouteClass::Operator` and every other spelling under `/api/v1/cluster`
/// fails closed.
fn is_cluster_route(m: &axum::http::Method, p: &str) -> bool {
    use axum::http::Method;
    let read = *m == Method::GET || *m == Method::HEAD;
    if p == "/api/v1/cluster" {
        return read;
    }
    let Some(rest) = p.strip_prefix("/api/v1/cluster/") else {
        return false;
    };
    let mut seg = rest.split('/');
    match (seg.next(), seg.next(), seg.next(), seg.next()) {
        (Some("history" | "sub-clusters" | "advice"), None, None, None) => read,
        (Some("moves"), None, None, None) => read || *m == Method::POST,
        (Some("moves"), Some(id), None, None) if !id.is_empty() => read,
        (Some("sub-clusters"), Some(n), Some("retire"), None) if !n.is_empty() => {
            *m == Method::POST
        }
        (Some("moves"), Some(id), Some("cancel" | "undo" | "take-back" | "release"), None)
            if !id.is_empty() =>
        {
            *m == Method::POST
        }
        (Some("advice"), Some(id), Some("start" | "dismiss"), None) if !id.is_empty() => {
            *m == Method::POST
        }
        _ => false,
    }
}

/// The exact shapes the broker serves under `/api/v1/namespaces`
/// (PLAN_GROUPS_AND_MOVES_API.md, `rsm/facade/groups/nsroute.rs`): the routing
/// map (`GET /api/v1/namespaces`, trailing slash allowed), one namespace's
/// placement & aliases (`GET` / `PUT /api/v1/namespaces/:ns`), and alias
/// binding (`PUT /api/v1/namespaces/:ns/aliases`).
///
/// `RouteClass::Operator` on every verb: `GET /api/v1/namespaces` names every
/// sub-cluster's private broker addresses and leaders, and the `PUT`s trigger
/// cross-sub-cluster moves or move-scoped aliases — cell-operator topology
/// control, never a tenant's surface on a shared cloud cell.
fn is_namespaces_route(m: &axum::http::Method, p: &str) -> bool {
    use axum::http::Method;
    let read = *m == Method::GET || *m == Method::HEAD;
    if p == "/api/v1/namespaces" || p == "/api/v1/namespaces/" {
        return read;
    }
    let Some(rest) = p.strip_prefix("/api/v1/namespaces/") else {
        return false;
    };
    let mut seg = rest.split('/');
    match (seg.next(), seg.next(), seg.next()) {
        (Some(ns), None, None) if !ns.is_empty() => read || *m == Method::PUT,
        (Some(ns), Some("aliases"), None) if !ns.is_empty() => *m == Method::PUT,
        _ => false,
    }
}

/// The exact shapes the broker serves under `/api/v1/connectors`: the
/// collection (GET), one connector (GET, PUT, DELETE) and its resync (POST).
/// A connector name is one non-empty segment.
fn is_connectors_route(m: &axum::http::Method, p: &str) -> bool {
    use axum::http::Method;
    let read = *m == Method::GET || *m == Method::HEAD;
    if p == "/api/v1/connectors" {
        return read;
    }
    let Some(rest) = p.strip_prefix("/api/v1/connectors/") else {
        return false;
    };
    let mut seg = rest.split('/');
    match (seg.next(), seg.next(), seg.next()) {
        (Some(name), None, None) if !name.is_empty() => {
            read || *m == Method::PUT || *m == Method::DELETE
        }
        (Some(name), Some("resync"), None) if !name.is_empty() => *m == Method::POST,
        _ => false,
    }
}

/// `path` with nothing escaped that needs no escape: a letter, a digit, `-`,
/// `.`, `_` or `~` stands for itself, so `%71` is one more spelling of `q`
/// (RFC 3986, 6.2.2.2). The broker decodes a segment before it matches it
/// (`server/src/rsm/facade/real/phase2/reads.rs`, `api_dynamic`), so the
/// gateway spells the path plainly before anything reads it: what it checks is
/// the route that answers. What stays escaped is part of a name. No route has
/// such a character, and a `%2F` ends no segment, here or at the broker.
pub fn plain_path(path: &str) -> std::borrow::Cow<'_, str> {
    if !path.contains('%') {
        return path.into();
    }
    let hex = |c: u8| (c as char).to_digit(16);
    let mut out: Vec<u8> = Vec::with_capacity(path.len());
    for c in path.bytes() {
        out.push(c);
        // `while`: a character can complete an escape begun before it
        // (`%%37%31` is `%71`), and none is to be left for the broker.
        while let [.., b'%', hi, lo] = out[..] {
            let c = match (hex(hi), hex(lo)) {
                (Some(hi), Some(lo)) => (hi * 16 + lo) as u8,
                _ => break,
            };
            if !c.is_ascii_alphanumeric() && !b"-._~".contains(&c) {
                break;
            }
            out.truncate(out.len() - 3);
            out.push(c);
        }
    }
    String::from_utf8_lossy(&out).into_owned().into()
}

/// `uri` with its path spelled plainly ([`plain_path`]) and its query as it
/// came.
pub fn plain_uri(uri: &axum::http::Uri) -> axum::http::Uri {
    let path = plain_path(uri.path());
    let line = match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path.into_owned(),
    };
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(
        line.parse()
            .expect("a path is still one with a letter in the place of its escape"),
    );
    axum::http::Uri::from_parts(parts).expect("the parts of a URI")
}

/// Classify a broker-bound request. `path` is the URL path only (no query),
/// spelled plainly ([`plain_path`]).
pub fn classify(method: &axum::http::Method, path: &str) -> RouteClass {
    use axum::http::Method;
    let m = method;
    let p = path;

    // --- operator-eligible, checked FIRST: the Read prefixes below would
    //     otherwise hand /api/v1/status and the host analytics to every tenant.
    //     Reaching one of these still requires a live operator principal (see
    //     RouteClass::Operator); classification alone opens nothing.
    if is_operator_route(p) {
        return RouteClass::Operator;
    }
    if p == "/api/v1/cluster" || p.starts_with("/api/v1/cluster/") {
        return if is_cluster_route(m, p) {
            RouteClass::Operator
        } else {
            RouteClass::Blocked
        };
    }
    if p == "/api/v1/namespaces" || p.starts_with("/api/v1/namespaces/") {
        return if is_namespaces_route(m, p) {
            RouteClass::Operator
        } else {
            RouteClass::Blocked
        };
    }

    // --- operator-only, always blocked at the proxy (all cells) ---
    if p.starts_with("/api/v1/migration")
        || p.starts_with("/api/v1/system")
        || p.starts_with("/internal")
        || p == "/api/v1/resources/tenant"
        || p == "/api/v1/resources/quota"
        || p == "/api/v1/stats/refresh"
        || p == "/metrics"
        || p == "/status"
    {
        return RouteClass::Blocked;
    }
    // discovery pop (namespace/task, no queue) — removed from the product surface
    if p == "/api/v1/pop" || p == "/api/v1/pop/" {
        return RouteClass::Blocked;
    }
    // System aggregates are not tenant-scopable by nature (host CPU, worker
    // lifetime counters) — they are the
    // `Operator` set above, reachable by nobody else. Everything queue-shaped
    // (namespaces/tasks/overview, queue-lag/ops/parked, retention,
    // status/analytics) IS tenant-scoped broker-side since Track B2 and falls
    // through to Read below.

    // --- data plane ---
    if p == "/api/v1/push" {
        return RouteClass::Produce;
    }
    if p == "/api/v1/transaction" {
        // mixed push+ack; counted as produce, ack ops ownership-checked broker-side
        return RouteClass::Produce;
    }
    if p.starts_with("/api/v1/pop/queue/") {
        return RouteClass::Consume;
    }
    if p == "/api/v1/ack" || p == "/api/v1/ack/batch" {
        return RouteClass::Consume;
    }
    if p.starts_with("/api/v1/lease/") {
        return RouteClass::Consume;
    }
    // PLAN_QUEEN_KAFKA.md C2 — `POST /api/v1/fetch`, the batched
    // read-from-offset the Kafka facade consumes through, and the ONLY consume
    // path it has. It is non-destructive: no lease, no cursor read or write, no
    // claim (server/src/handlers/fetch.rs), so two callers asking for the same
    // offsets get the same records and nothing has to be acked. Without an arm
    // here it fell through to the fail-closed `/api/` default and every Cloud
    // Kafka consumer got a 404.
    //
    // `Consume` rather than the `Read` its read-only semantics suggest, because
    // this class is an AUTHORIZATION decision and the route hands out message
    // payloads. `Read` for an api key is `scopes.read || scopes.admin`
    // (auth.rs), which the consume-scoped key a Kafka consumer holds does not
    // carry — it would be 403'd on the one route it exists to call — and `Read`
    // for a user principal is true for EVERY role, so a Viewer who may not pop
    // could read every message of every queue by offset instead. `Consume` is
    // exactly the authority of the pop it stands in for: `scopes.consume`, or
    // Admin/Consumer.
    //
    // It is never quota-blocked, which is both the §9.6 posture and what the
    // route needs: a fetch grows nothing the storage quota bounds, and a read a
    // block can refuse strands a consumer at an offset it can never move past
    // while the backlog it would drain keeps growing.
    //
    // Metering needs no new `op_for` arm: a fetch is not an `is_pop_path`, so
    // it books reqs-only `Read` like ack and lease. Deliberate and conservative
    // — `OpClass::Delivery` would debit the delivery bucket (`debit_deliveries`
    // drives it NEGATIVE, and the next `check_msgs` then 429s) off a count
    // `count_pop_messages` cannot read from the fetch body shape. Billing Kafka
    // deliveries is a decision, not a default.
    //
    // POST only, and the exact path only. The broker registers one method here
    // (`main.rs`, `.route("/api/v1/fetch", post(handle_fetch))`) and axum
    // redirects no trailing slash, so every other spelling fails closed instead
    // of travelling to a 405 or the broker's own 404 — the same rule the kv,
    // timer and ephemeral families state below.
    if p == "/api/v1/fetch" {
        return if *m == Method::POST {
            RouteClass::Consume
        } else {
            RouteClass::Blocked
        };
    }
    // PLAN_S3_SINK.md §5.1/§8 — `POST /api/v1/partitions/changed`, the
    // partition-discovery call, and the fetch arm above copied with the path
    // swapped. Everything that argument says holds here, for the same reasons:
    //
    // `Consume` rather than `Read`, because the class is an AUTHORIZATION
    // decision and this route hands out the partition NAMES, offsets and
    // retention watermarks of a tenant's queues — the map a consumer needs and
    // the only way an entity-partitioned queue is readable at all. That is the
    // authority of the pop it stands beside: `Read` for an api key is
    // `scopes.read || scopes.admin` (auth.rs), which the consume-scoped key a
    // sink holds does not carry — it would be 403'd on the route it exists to
    // call — and `Read` for a user principal is true for EVERY role, so a
    // Viewer who may not pop could enumerate every partition of every queue
    // and then read them by offset through the fetch beside this.
    //
    // Never quota-blocked, and here the trap has one extra tooth. A discovery
    // call grows nothing a storage quota bounds, and refusing it strands a sink
    // exactly as refusing a fetch strands a consumer — but a sink refused
    // DISCOVERY cannot even learn which partitions it is behind on, so it
    // stops mirroring a queue whose backlog keeps growing, which is the
    // opposite of what a storage block is for.
    //
    // Metering needs no new `op_for` arm: this is not an `is_pop_path`, so it
    // books reqs-only `Read` like ack, lease and fetch. `OpClass::Delivery`
    // would debit the delivery bucket off a count that does not exist here —
    // the response carries no messages at all.
    //
    // POST only, and the exact path only. The broker registers one method
    // (`main.rs`, `.route("/api/v1/partitions/changed", post(...))`) and axum
    // redirects no trailing slash, so every other spelling fails closed instead
    // of travelling to a 405 or the broker's own 404.
    if p == "/api/v1/partitions/changed" {
        return if *m == Method::POST {
            RouteClass::Consume
        } else {
            RouteClass::Blocked
        };
    }
    // `POST /api/v1/fetch/offsets` (2026-10-01) — the first offset each
    // partition appended at or after a time, which is how the Kafka facade
    // answers a timestamp ListOffsets (KIP-79: Flink's timestamp start, every
    // "reset to a date"). The fetch arm's twin once more, and `Consume` for
    // the same reason: it hands out offsets and append times of a tenant's
    // queues, strictly less than the payloads the fetch beside it serves, and a
    // consume-scoped key must reach it. Without this arm it fails closed here
    // as a 404, which the facade reads as "this Queen answers no time" — the
    // answer every timestamp got before the route existed. POST only, the
    // exact path only.
    if p == "/api/v1/fetch/offsets" {
        return if *m == Method::POST {
            RouteClass::Consume
        } else {
            RouteClass::Blocked
        };
    }
    // `POST /api/v1/feed` (2026-11-06) — the tenant feed: the pushes of every
    // queue of the tenant (or of the queues and patterns a body names) in the
    // order the log committed them, read from a position, filtered by
    // `where`. `queen.feed()` and `Stream.fromFeed()` read through it. The
    // fetch arm's argument once more, and harder: it hands out the PAYLOADS
    // of every queue at once, so it is `Consume` — `scopes.consume`, or
    // Admin/Consumer — and never the `Read` every user role has, or a Viewer
    // could read every message of the tenant through one call. Nothing is
    // leased or moved and no consumer group sees it, so it is never
    // quota-blocked, for the fetch's reason: a read a block can refuse
    // strands a reader that would drain the backlog.
    //
    // Metering needs no new `op_for` arm: not an `is_pop_path`, so it books
    // reqs-only `Read` like the fetch. Its long poll is a body field
    // (`maxWaitMs`, at most 30 s), inside the 35 s upstream timeout, and it
    // holds no parked slot, like the fetch's. A cluster's leader serves no
    // feed read (it answers 421 and names its followers, which a caller
    // behind this proxy cannot reach): the gateway asks the broker to relay
    // the read to a follower instead (`FEED_RELAY_HEADER`).
    //
    // POST only, and the exact path only, the rule of the fetch family: the
    // broker serves one method here, so every other spelling fails closed.
    if p == "/api/v1/feed" {
        return if *m == Method::POST {
            RouteClass::Consume
        } else {
            RouteClass::Blocked
        };
    }

    // --- queue admin ---
    if p == "/api/v1/configure" {
        return RouteClass::QueueAdmin;
    }
    if p.starts_with("/api/v1/resources/queues/") && *m == Method::DELETE {
        return RouteClass::QueueAdmin;
    }
    // THE DLQ REPLAY PAIR, and they sit ABOVE the `/api/v1/messages/` DELETE
    // arm below on purpose — see the last paragraph.
    //
    // `POST /api/v1/messages/:pid/:txid/retry` re-pushes a dead-letter snapshot
    // into its queue and then deletes the dead-letter row: a push and a
    // `QueueAdmin` delete in one call. Until this arm existed it matched
    // nothing here and fell through to the reads block at the bottom of this
    // function, whose `/api/v1/messages` prefix was written for the LISTING and
    // the single-message GET beside it — so the proxy answered `Read`, which is
    // the one class EVERY user role has (`auth::authorize`) and which an api
    // key gets from `scopes.read` alone. A Viewer session, or a read-scoped
    // key, could therefore replay dead letters through the proxy: write
    // authority handed out by a prefix, on the one route of the family that
    // writes. `plan_gates` compounded it — the storage and monthly push blocks
    // only ever look at `Produce` and `Gated(_, Grow)` — so the replay also
    // pushed into a cluster that is blocked from pushing at all. Nothing
    // broker-direct was ever affected: `auth::route_access_level` gives a POST
    // its `ReadWrite` default.
    //
    // `QueueAdmin` is the authority of the half that cannot be undone — the
    // dead-letter row goes away, exactly as it does under the single-row
    // `DELETE` on this same prefix and the bulk purge below. The push half is
    // not a class question but a QUOTA one, and it is answered where every
    // other quota is: `gateway::plan_gates`, through `is_dlq_replay`.
    //
    // Method-exact and SHAPE-exact, the rule the fetch, kv, timer and ephemeral
    // families state above: the broker registers exactly one method on this
    // path (`main.rs`, `.route(".../retry", post(handle_retry_message))`), so
    // every other spelling fails closed here instead of travelling to a 405.
    // DELETE is the one that has to be seen HERE rather than by the
    // `/api/v1/messages/` arm below, which would read a `.../retry` address as
    // a message delete and forward a request the broker does not register; the
    // plain `/api/v1/messages/:pid/:txid` address keeps that arm unchanged.
    //
    // "Shape" and not "ends with `/retry`", which is the neighbour this arm
    // would otherwise swallow: a transaction id is arbitrary caller text
    // (`delete_message_v1(p_partition_id UUID, p_transaction_id TEXT)`
    // validates nothing), so `/api/v1/messages/:pid/retry` is the plain address
    // of a message whose transaction id happens to be `retry` — and a suffix
    // test would answer `Blocked` for its GET and its DELETE, taking a readable,
    // deletable message away from the dashboard with a 404 `route_blocked`
    // raised before the credential is even looked at. Two non-empty segments
    // between the prefix and the suffix is the route; anything else is not, and
    // a longer or shorter one falls through to the method-bounded messages arm
    // in the reads section, which fails it closed for every method but GET.
    if p.strip_prefix("/api/v1/messages/")
        .and_then(|rest| rest.strip_suffix("/retry"))
        .is_some_and(|mid| {
            let mut seg = mid.split('/');
            matches!(
                (seg.next(), seg.next(), seg.next()),
                (Some(pid), Some(txid), None) if !pid.is_empty() && !txid.is_empty()
            )
        })
    {
        return if *m == Method::POST {
            RouteClass::QueueAdmin
        } else {
            RouteClass::Blocked
        };
    }
    // `POST /api/v1/dlq/:id/replay` — the same act keyed by the dead-letter row
    // id instead of by the message address (PLAN_DASHBOARD_ACTIONS.md §2.3), so
    // the same rule, for the same three reasons — the third being the shape:
    // one non-empty segment between the prefix and the suffix, so a row id that
    // is literally `replay` keeps whatever the arms below give it rather than
    // being read as a replay of itself. `main.rs` registers this route (POST
    // only, `handle_dlq_replay`); every other method on the path is `Blocked`
    // here rather than left to travel to a 405, and an `/api/`-shaped path that
    // matches no arm fails closed the same way — which is what keeps a route
    // like this one from ever inheriting the `Read` its sibling wore before
    // §1.4. `/api/v1/dlq` itself is untouched: the exact-path arms below still
    // own the bulk purge and its listing.
    if p.strip_prefix("/api/v1/dlq/")
        .and_then(|rest| rest.strip_suffix("/replay"))
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return if *m == Method::POST {
            RouteClass::QueueAdmin
        } else {
            RouteClass::Blocked
        };
    }
    if p.starts_with("/api/v1/messages/") && *m == Method::DELETE {
        return RouteClass::QueueAdmin;
    }
    if p == "/api/v1/dlq" && *m == Method::DELETE {
        return RouteClass::QueueAdmin;
    }
    if p.starts_with("/api/v1/consumer-groups") && (*m == Method::DELETE || *m == Method::POST) {
        return RouteClass::QueueAdmin;
    }
    // PLAN_PG_CONNECTORS.md §3.1/§6 — the Postgres connectors of the cluster's
    // broker tenant. `QueueAdmin` for EVERY verb, reads included: it is
    // `scopes.admin` for an api key and `Role::Admin` for a user
    // (auth.rs `authorize`). A connector document names a database, its host,
    // its login and what the broker writes where (a source fills queues, a
    // sink writes a table), and a delete can drop a replication slot: a
    // cluster administrator's business on every verb. A Viewer has no use for
    // a database address, and the reads never carry the password anyway —
    // the broker returns neither it nor its sealed form. Never quota-blocked:
    // `QueueAdmin` is not a class the storage blocks look at, and a connector
    // document grows nothing a storage quota bounds (a source's pushes are
    // the broker's own, admitted where every push is). Metered as
    // `Configure` (`op_for`).
    //
    // Method- and shape-exact, the rule this file states for every family:
    // the broker registers `GET` on the collection, `GET`/`PUT`/`DELETE` on
    // one connector and `POST` on its resync (server/src/handlers/raft.rs,
    // `build_raft_router`), so every other spelling fails closed here instead
    // of travelling to a 405. HEAD rides with GET, which axum answers from it.
    if p == "/api/v1/connectors" || p.starts_with("/api/v1/connectors/") {
        return if is_connectors_route(m, p) {
            RouteClass::QueueAdmin
        } else {
            RouteClass::Blocked
        };
    }

    // --- gated features ---
    // Traces and the streams register/state routes predate the GatedOp split
    // and stay `Open` (never storage-gated). The streams CYCLE is different
    // since the tenant-compat pass: its `push_items` are the produce half of
    // the family — they grow retained bytes exactly like `/api/v1/push` — so
    // it is `Mixed`, storage/monthly-blocked ONLY when the body actually
    // grows (gateway's cycle sniffer). The same request carries the source
    // ack and state deletes a draining tenant needs, which is precisely the
    // §9.6 trap `Mixed` exists for; classifying it Produce would strand a
    // blocked tenant's backlog behind its own quota.
    if p == "/streams/v1/cycle" && *m == Method::POST {
        return RouteClass::Gated(Feature::Streams, GatedOp::Mixed);
    }
    if p.starts_with("/streams/") {
        return RouteClass::Gated(Feature::Streams, GatedOp::Open);
    }
    if p == "/api/v1/traces" && *m == Method::POST {
        return RouteClass::Gated(Feature::Traces, GatedOp::Open);
    }

    // --- kv (PLAN_KV_TIMERS.md §8.1 routes, §9.5 quota rule) ---
    //
    // ONE OVERRIDE LIVES OUTSIDE THIS FILE. `POST /api/v1/kv` is also the only
    // route the Kafka facade has for a consumer group's bookkeeping — committed
    // offsets, the group index, the fence, transaction markers, the node
    // registry, the topic-config records — all under namespace `queen-kafka`
    // and the key prefix `qk:`. `gateway.rs` reclassifies a batch that
    // addresses NOTHING ELSE to `Consume`, using `kafka_kv::is_kafka_only_batch`
    // (which is where the rule, the fail-closed direction and its tests live).
    //
    // It is not expressed here because it cannot be: this function takes
    // `(method, path)` and the rule is a property of the BODY. Nor could the
    // webdoc route table carry it — that table is keyed by (path, method), so
    // stating a body-conditional rule there would publish a falsehood.
    //
    // What the override changes: the `kv` plan flag stops gating Kafka consumer
    // groups (a group's offsets are the facade's internal bookkeeping, not the
    // KV product), and the storage/monthly block stops refusing an OffsetFetch.
    // That second half is the §9.6 trap this file already argues in the
    // `/api/v1/fetch` arm above — a read a block can refuse strands a consumer
    // at an offset it can never move past while the backlog it would drain
    // keeps growing. Metering is unchanged: `Gated(_,_)` and a non-pop
    // `Consume` both book reqs-only `OpClass::Read`.
    //
    // What it does NOT change: a batch carrying one foreign key, one foreign
    // namespace, one op this proxy has not been told about, or no ops at all
    // keeps `Gated(Kv, Mixed)` in every one of its five gates. The classes
    // below are therefore still the whole truth for every non-Kafka caller.
    //
    // The batch endpoint is the COMPLETE surface and the only one that accepts
    // `getPrefix` and `incr`. Any other method on it is a shape the broker does
    // not register, so it stays fail-closed here rather than travelling to a
    // 405. Same reasoning for the `*key` routes: exactly three methods exist.
    if p == "/api/v1/kv" || p == "/api/v1/kv/" {
        return if *m == Method::POST {
            RouteClass::Gated(Feature::Kv, GatedOp::Mixed)
        } else {
            // Also the enforcement of §5.5: there is no prefix-in-a-query-string
            // surface, so a GET here is not a thing that can be made to work.
            RouteClass::Blocked
        };
    }
    if p.starts_with("/api/v1/kv/") {
        // `*key` is a catch-all, so everything under here is one key route.
        return match *m {
            Method::GET => RouteClass::Gated(Feature::Kv, GatedOp::Read),
            Method::PUT => RouteClass::Gated(Feature::Kv, GatedOp::Grow),
            // A DELETE is how a tenant at its row cap gets back under it.
            Method::DELETE => RouteClass::Gated(Feature::Kv, GatedOp::Open),
            _ => RouteClass::Blocked,
        };
    }

    // --- locks (the broker's `locks.rs`: a permit is a KV row) ---
    //
    // The plan gate is KV's — a lock is a `putIfAbsent` with a lifetime, so a
    // cell whose plan has no `kv` has no locks — and the quota half is `Open`:
    // never refused by a storage block or a billing hold. A tenant drains its
    // backlog with the workers its locks coordinate, and a block that took
    // their locks away would stop the consumers that get it back under its
    // quota (the §9.6 argument, on the consume side). What a permit costs is
    // bounded where it is stored: the broker charges every `acquire` to the
    // tenant's KV occupancy and its KV write rate, block or no block.
    //
    // NOT `Mixed`, although one body carries `acquire` beside `release`:
    // `Gated(Kv, Mixed)` is `POST /api/v1/kv` and nothing else, which is what
    // lets `kafka_kv::is_kv_batch` key on the class.
    if p == "/api/v1/locks" || p == "/api/v1/locks/" {
        return if *m == Method::POST {
            RouteClass::Gated(Feature::Kv, GatedOp::Open)
        } else {
            RouteClass::Blocked
        };
    }

    // --- timers (§8.1, §9.6) ---
    if p == "/api/v1/timers" || p == "/api/v1/timers/" {
        return match *m {
            Method::POST => RouteClass::Gated(Feature::Timers, GatedOp::Mixed),
            // every queue's timers at once (the console's State page)
            Method::GET => RouteClass::Gated(Feature::Timers, GatedOp::Read),
            _ => RouteClass::Blocked,
        };
    }
    if p.starts_with("/api/v1/timers/") {
        return match *m {
            // peek (`/:queue/*timerKey`) and list (`/:queue`)
            Method::GET => RouteClass::Gated(Feature::Timers, GatedOp::Read),
            // THE cancel. Its own route and its own class precisely so that no
            // quota, storage block or billing hold can ever reach it (§9.6).
            Method::DELETE => RouteClass::Gated(Feature::Timers, GatedOp::Open),
            _ => RouteClass::Blocked,
        };
    }

    // --- ephemeral (EPHEMERAL_QUEUES.md §3.1 wire, §5.1 classification) ---
    // The RAM class: one family, one feature flag, method-exact on every path.
    // The broker registers exactly one method per path here, so any other
    // shape fails closed rather than travelling to a 405 — the same rule the
    // kv/timers blocks above state.
    //
    // `push` is the ONLY `Grow` half, and it is deliberate over-blocking:
    // `Grow` also inherits the retained-storage push block, which bounds
    // retained storage rather than the broker RAM this family spends (§5.1). Safe
    // direction, and the refinement (a `GrowVolatile` that sees the message
    // quota but not the storage one) is a later call, not a silent default.
    // Everything else is `Open`: `reset`/`delete` are how a tenant at its cap
    // gets its RAM back, and an ack a quota could refuse would strand its own
    // messages in a lease until expiry. The two status reads are `Read` and
    // are never quota-blocked.
    if p.starts_with("/api/v1/ephemeral/") {
        return match *m {
            Method::POST => match p {
                "/api/v1/ephemeral/push" => RouteClass::Gated(Feature::Ephemeral, GatedOp::Grow),
                "/api/v1/ephemeral/ack"
                | "/api/v1/ephemeral/configure"
                | "/api/v1/ephemeral/reset" => RouteClass::Gated(Feature::Ephemeral, GatedOp::Open),
                _ => RouteClass::Blocked,
            },
            Method::GET => match p {
                "/api/v1/ephemeral/pop" => RouteClass::Gated(Feature::Ephemeral, GatedOp::Open),
                "/api/v1/ephemeral/queues" => RouteClass::Gated(Feature::Ephemeral, GatedOp::Read),
                // `/queues/:queue/depth` — one queue segment between two fixed
                // ones. `:queue` is not a catch-all, so the tail is checked
                // rather than assumed: `/queues/orders` alone is not a route.
                _ if p.starts_with("/api/v1/ephemeral/queues/") && p.ends_with("/depth") => {
                    RouteClass::Gated(Feature::Ephemeral, GatedOp::Read)
                }
                _ => RouteClass::Blocked,
            },
            // `DELETE /queue/:queue`. Prefix-matched like its durable sibling
            // `/api/v1/resources/queues/`, and the `queues` listing above is a
            // different path, not a longer one under this prefix.
            Method::DELETE if p.starts_with("/api/v1/ephemeral/queue/") => {
                RouteClass::Gated(Feature::Ephemeral, GatedOp::Open)
            }
            _ => RouteClass::Blocked,
        };
    }

    // --- reads ---
    //
    // Every family here is METHOD-BOUNDED. For the messages family this is the
    // root of the P0 the replay arms above fix (§1.4): a
    // method-agnostic `Read` prefix in front of a family that contains WRITES
    // hands write authority out by path shape, so the one route of the family
    // that pushed a message and deleted a dead-letter row wore the class every
    // user role has. The two known writes are classified above; this arm is
    // what stops the NEXT one from inheriting `Read` before anyone notices.
    // The broker registers exactly four things on this family (`main.rs`): the
    // listing GET, the single-message GET, its DELETE and the retry POST — and
    // the last two are taken above — so what is left here is a GET and nothing
    // else changes today, while a new POST under the prefix fails closed
    // instead of being silently readable by a Viewer.
    //
    // HEAD rides with GET because axum answers one from the other on a `get`
    // route, so blocking it would refuse a request the broker serves.
    //
    // The prefixes below had no method until 2026-12-30, as read families with
    // no write member: a write whose arm above missed it was a `Read`, and that
    // is how a queue's `DELETE` with one letter escaped passed for one. One
    // POST under them MUST be `Read` — the KV browser's
    // `POST /api/v1/resources/kv/list`, whose cursor is a key and therefore
    // cannot travel in a query string (§2.5, pinned by
    // `the_kv_browser_routes_fall_through_to_read_on_purpose` below). The
    // generator that publishes this table guards that choice from the other
    // side: `webdoc/scripts/gen-proxy-routes.mjs` refuses to run when a broker
    // route that is not a GET classifies as `read` without a written reason.
    if p == "/api/v1/messages" || p.starts_with("/api/v1/messages/") {
        return if *m == Method::GET || *m == Method::HEAD {
            RouteClass::Read
        } else {
            RouteClass::Blocked
        };
    }
    if p.starts_with("/api/v1/resources")
        || p.starts_with("/api/v1/status")
        || p.starts_with("/api/v1/analytics")
        || p.starts_with("/api/v1/consumer-groups")
        || p == "/api/v1/dlq"
        || p.starts_with("/api/v1/traces")
    {
        let reads = *m == Method::GET
            || *m == Method::HEAD
            || (*m == Method::POST && p == "/api/v1/resources/kv/list");
        return if reads {
            RouteClass::Read
        } else {
            RouteClass::Blocked
        };
    }

    // Unknown API-shaped path: fail closed. Anything else is the SPA/static
    // fallback, which is a read surface.
    if p.starts_with("/api/") {
        return RouteClass::Blocked;
    }
    RouteClass::Read
}

/// Does this request hold a parked-consumer slot? (long-poll pop)
///
/// Both pop families park the same way and cost the same thing: a connection
/// held open at the cell for the client's timeout. The ephemeral one parks on
/// an in-RAM gate rather than a DB re-query (EPHEMERAL_QUEUES.md §3.4), which
/// makes it cheaper for the broker and changes nothing here — the proxy is
/// counting held sockets, and a forwarded remote pop is held open at its owner
/// for the full timeout (§3.6, Q5). Its query names `wait`/`timeout` as the
/// durable wire does, so `poll_timeout_ms` needs no ephemeral arm.
///
/// The query is read as the broker reads it: with its escapes decoded
/// (`w%61it=true`; everything looked for here is plain letters and digits, so
/// [`plain_path`] decodes all of it), and with the `1` and the `yes` that an
/// ephemeral pop takes for `true` as well.
pub fn is_wait_pop(path: &str, query: Option<&str>) -> bool {
    (path.starts_with("/api/v1/pop/queue/") || path == "/api/v1/ephemeral/pop")
        && query.is_some_and(|q| {
            plain_path(q)
                .split('&')
                .any(|kv| matches!(kv.split_once('='), Some(("wait", "true" | "1" | "yes"))))
        })
}

/// Client-requested long-poll timeout in ms, if present: the last one, as the
/// broker takes it.
pub fn poll_timeout_ms(query: Option<&str>) -> Option<u64> {
    plain_path(query?)
        .split('&')
        .filter_map(|kv| kv.strip_prefix("timeout="))
        .next_back()?
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Method;

    /// Each letter of a route escaped, in either case, is the route itself.
    #[test]
    fn a_path_has_one_spelling() {
        for plain in [
            "/api/v1/resources/queues/orders",
            "/api/v1/consumer-groups/billing/queues/orders/seek",
            "/api/v1/messages/p1/t1/retry",
            "/api/v1/analytics/system-metrics",
        ] {
            assert!(matches!(plain_path(plain), std::borrow::Cow::Borrowed(p) if p == plain));
            for (i, c) in plain.char_indices().filter(|(_, c)| *c != '/') {
                for escape in [format!("%{:02X}", c as u32), format!("%{:02x}", c as u32)] {
                    let spelled = format!("{}{escape}{}", &plain[..i], &plain[i + 1..]);
                    assert_eq!(plain_path(&spelled), plain, "{spelled}");
                }
            }
        }
        // An escape that another one completes leaves none behind.
        assert_eq!(plain_path("/a/%%37%31ueues"), "/a/queues");
        assert_eq!(plain_path("/a/%2%35%371"), "/a/%2571");
        // A name keeps the escapes it needs, and a `%` that is no escape.
        for name in [
            "/a/b%2Fc",
            "/a/50%25",
            "/a/%C3%A9t%C3%A9",
            "/a/x%20y%3Az",
            "/a/100%",
            "/a/%zz%4",
        ] {
            assert_eq!(plain_path(name), name);
        }
        assert_eq!(plain_path("/a/%2571"), "/a/%2571", "the name `%71`");
    }

    /// `Read` is what every role has: under `/api/` no method that writes gets
    /// it, whatever the path, but for the one listing that is a POST.
    #[test]
    fn nothing_that_writes_is_a_read() {
        for prefix in [
            "/api/v1/resources",
            "/api/v1/status",
            "/api/v1/analytics",
            "/api/v1/consumer-groups",
            "/api/v1/messages",
            "/api/v1/dlq",
            "/api/v1/traces",
        ] {
            for path in [
                prefix.to_string(),
                format!("{prefix}/a"),
                format!("{prefix}/a/b"),
            ] {
                for method in [Method::POST, Method::PUT, Method::PATCH, Method::DELETE] {
                    assert_ne!(
                        classify(&method, &path),
                        RouteClass::Read,
                        "{method} {path}"
                    );
                }
            }
        }
    }

    #[test]
    fn classes() {
        assert_eq!(classify(&Method::POST, "/api/v1/push"), RouteClass::Produce);
        assert_eq!(classify(&Method::GET, "/api/v1/pop"), RouteClass::Blocked);
        assert_eq!(
            classify(&Method::GET, "/api/v1/pop/queue/orders"),
            RouteClass::Consume
        );
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/resources/queues/orders"),
            RouteClass::QueueAdmin
        );
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/dlq"),
            RouteClass::QueueAdmin
        );
        assert_eq!(classify(&Method::GET, "/api/v1/dlq"), RouteClass::Read);
        assert_eq!(
            classify(&Method::GET, "/api/v1/resources/queues"),
            RouteClass::Read
        );
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/resources/tenant"),
            RouteClass::Blocked
        );
        assert_eq!(
            classify(&Method::POST, "/api/v1/resources/quota"),
            RouteClass::Blocked
        );
        assert_eq!(
            classify(&Method::POST, "/api/v1/unknown"),
            RouteClass::Blocked
        );
        // system aggregates are operator-class: closed to every tenant
        // credential, openable only by a live operator principal
        assert_eq!(
            classify(&Method::GET, "/api/v1/status"),
            RouteClass::Operator
        );
        // the health score is an open read: its broker leaves the nodes out
        // for anyone but an operator (gateway.rs `stamp_tenant_view`)
        assert_eq!(
            classify(&Method::GET, "/api/v1/status/health"),
            RouteClass::Read
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/analytics/system-metrics"),
            RouteClass::Operator
        );
        // tenant-scoped aggregates (Track B2) are open reads
        assert_eq!(
            classify(&Method::GET, "/api/v1/analytics/queue-lag"),
            RouteClass::Read
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/resources/namespaces"),
            RouteClass::Read
        );
        // and the scoped listings stay open
        assert_eq!(
            classify(&Method::GET, "/api/v1/status/queues"),
            RouteClass::Read
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/status/queues/orders"),
            RouteClass::Read
        );
        assert_eq!(
            classify(&Method::GET, "/streams/v1/queries"),
            RouteClass::Gated(Feature::Streams, GatedOp::Open)
        );
        // The cycle is the produce half of the streams family (tenant-compat
        // pass): Mixed, so the storage/monthly blocks apply only when the body
        // actually grows. Register and state stay Open.
        assert_eq!(
            classify(&Method::POST, "/streams/v1/cycle"),
            RouteClass::Gated(Feature::Streams, GatedOp::Mixed)
        );
        assert_eq!(
            classify(&Method::POST, "/streams/v1/state/get"),
            RouteClass::Gated(Feature::Streams, GatedOp::Open)
        );
        assert_eq!(classify(&Method::GET, "/"), RouteClass::Read);
    }

    /// PLAN_PG_CONNECTORS.md §6: the connectors are `QueueAdmin` on every verb
    /// the broker registers — reads included — and every other shape under the
    /// prefix fails closed.
    #[test]
    fn connectors_are_queue_admin_and_shape_exact() {
        for (m, p) in [
            (Method::GET, "/api/v1/connectors"),
            (Method::HEAD, "/api/v1/connectors"),
            (Method::GET, "/api/v1/connectors/orders-src"),
            (Method::PUT, "/api/v1/connectors/orders-src"),
            (Method::DELETE, "/api/v1/connectors/orders-src"),
            (Method::POST, "/api/v1/connectors/orders-src/resync"),
            // A connector may well be named `resync`.
            (Method::PUT, "/api/v1/connectors/resync"),
        ] {
            assert_eq!(classify(&m, p), RouteClass::QueueAdmin, "{m} {p}");
        }
        for (m, p) in [
            (Method::POST, "/api/v1/connectors"),
            (Method::DELETE, "/api/v1/connectors"),
            (Method::POST, "/api/v1/connectors/orders-src"),
            (Method::PATCH, "/api/v1/connectors/orders-src"),
            (Method::GET, "/api/v1/connectors/orders-src/resync"),
            (Method::POST, "/api/v1/connectors/orders-src/other"),
            (Method::POST, "/api/v1/connectors//resync"),
            (Method::GET, "/api/v1/connectors/"),
            (Method::GET, "/api/v1/connectors/a/b/c"),
        ] {
            assert_eq!(classify(&m, p), RouteClass::Blocked, "{m} {p}");
        }
        // Not under the prefix at all: the fail-closed `/api/` default.
        assert_eq!(
            classify(&Method::GET, "/api/v1/connectorsx"),
            RouteClass::Blocked
        );
    }

    // ---- PLAN_DASHBOARD_ACTIONS.md §1.4/§2.0: the DLQ replay pair ----

    /// The P0 these arms were added for. A replay re-pushes a dead-letter
    /// snapshot and deletes the dead-letter row; with no arm of its own it fell
    /// through the `/api/v1/messages` READS prefix and came back `Read` — the
    /// one class every user role has (`auth::authorize`) and that an api key
    /// gets from `scopes.read` alone. A Viewer session, or a read-scoped key,
    /// could replay through the proxy. `QueueAdmin` is the authority of the
    /// half that cannot be undone; the push half is a quota question and is
    /// answered by `gateway::plan_gates` through `is_dlq_replay`.
    #[test]
    fn dlq_replay_is_queue_admin_and_post_only() {
        let retry = "/api/v1/messages/P/T/retry";
        // W3's route (§2.3), keyed by the `queen.log_dlq` row id the listing
        // already returns. Classified before the handler exists so it cannot
        // ship through a proxy that has never heard of it.
        let replay = "/api/v1/dlq/3f8a9c1e-0000-4000-8000-000000000000/replay";
        for p in [retry, replay] {
            assert_eq!(
                classify(&Method::POST, p),
                RouteClass::QueueAdmin,
                "POST {p}"
            );
            // The regression, stated as the thing it must never be again.
            assert_ne!(classify(&Method::POST, p), RouteClass::Read, "POST {p}");
            // One method per path at the broker, so every other shape fails
            // closed here instead of travelling to a 405 — DELETE included,
            // which is why these arms sit ABOVE the `/api/v1/messages/` DELETE
            // arm: that one would read a `.../retry` address as a message
            // delete and forward a request the broker does not register.
            for m in [Method::GET, Method::PUT, Method::DELETE, Method::PATCH] {
                assert_eq!(classify(&m, p), RouteClass::Blocked, "{m} {p}");
            }
        }
        // The plain message address keeps exactly the arms it always had.
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/messages/P/T"),
            RouteClass::QueueAdmin
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/messages/P/T"),
            RouteClass::Read
        );
        assert_eq!(classify(&Method::GET, "/api/v1/messages"), RouteClass::Read);
        // ...and so does the DLQ's own pair of exact-path arms.
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/dlq"),
            RouteClass::QueueAdmin
        );
        assert_eq!(classify(&Method::GET, "/api/v1/dlq"), RouteClass::Read);
        // Neither prefix swallows a neighbour that is not a replay: both arms
        // are anchored at BOTH ends, so an address under them that the broker
        // does not register stays the fail-closed `Blocked` it was.
        assert_eq!(
            classify(&Method::POST, "/api/v1/dlq/3f8a/purge"),
            RouteClass::Blocked
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/dlq/3f8a"),
            RouteClass::Blocked
        );
    }

    /// The two neighbours a prefix+suffix test would have swallowed, and the
    /// spellings that must not creep back into `Read`.
    ///
    /// A transaction id is arbitrary caller text, so `/api/v1/messages/:pid/retry`
    /// is the plain address of a message whose transaction id is `retry` — a
    /// real, readable, deletable row. Matching the retry route by its suffix
    /// alone answered `Blocked` for both of its methods, i.e. a 404
    /// `route_blocked` from the proxy for a message the broker serves; the
    /// arm matches the route's SHAPE instead, so the neighbour keeps its own
    /// classes. Same for a dead-letter row whose id is `replay`.
    #[test]
    fn the_replay_arms_match_a_shape_not_a_suffix() {
        // txid `retry`: the message read and the message delete, unchanged.
        assert_eq!(
            classify(&Method::GET, "/api/v1/messages/P/retry"),
            RouteClass::Read
        );
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/messages/P/retry"),
            RouteClass::QueueAdmin
        );
        // ...and it is not a replay: the broker registers no POST on the
        // two-segment address, so it fails closed rather than being forwarded.
        assert_eq!(
            classify(&Method::POST, "/api/v1/messages/P/retry"),
            RouteClass::Blocked
        );
        // A dlq row id of `replay` is a row id, not a route.
        assert_eq!(
            classify(&Method::POST, "/api/v1/dlq/replay"),
            RouteClass::Blocked
        );

        // THE OTHER HALF OF THE ROOT CAUSE (§1.4). The messages family used to
        // answer `Read` for EVERY method that reached the reads block, so every
        // near-miss spelling of the write route was readable by a Viewer and
        // skipped the push blocks. The family is method-bounded now: GET (and
        // the HEAD axum answers from it) is a read, everything else fails
        // closed, and the two writes are classified above.
        for p in [
            "/api/v1/messages/P/T/retry/", // one trailing slash
            "/api/v1/messages/P/T/RETRY",  // the broker's router is case-sensitive
            "/api/v1/messages/P/T/retrying",
            "/api/v1/messages/P/T/U/retry", // one segment too many
            "/api/v1/messages/P/T",         // the read address itself, wrong method
        ] {
            assert_eq!(classify(&Method::POST, p), RouteClass::Blocked, "POST {p}");
            assert_eq!(classify(&Method::PUT, p), RouteClass::Blocked, "PUT {p}");
        }
        // The reads the family exists for keep every method it serves.
        for p in [
            "/api/v1/messages",
            "/api/v1/messages/P/T",
            "/api/v1/messages/P/retry",
        ] {
            assert_eq!(classify(&Method::GET, p), RouteClass::Read, "GET {p}");
            assert_eq!(classify(&Method::HEAD, p), RouteClass::Read, "HEAD {p}");
        }
        // The neighbouring read prefixes are bounded the same way. One POST is
        // let through by name: the KV browser's list (§2.5).
        assert_eq!(
            classify(&Method::POST, "/api/v1/resources/kv/list"),
            RouteClass::Read
        );
    }

    /// W4's KV browser (PLAN_DASHBOARD_ACTIONS.md §2.5) is pinned here so its
    /// fall-through is a DECISION on the record rather than an omission the
    /// next reader has to re-derive. Its two routes live under
    /// `/api/v1/resources` on purpose: a console list is read-only,
    /// viewer-visible and cursor-paged over a whole namespace, which is exactly
    /// what the reads prefix already means — no plan flag, no quota
    /// interaction, where `POST /api/v1/kv` would be `Gated(Kv, Mixed)` and
    /// invisible to the Viewer the page is for. The list is a POST because its
    /// cursor IS a key, and a key in a query string is the leak §5.5 forbids:
    /// `classify` names it as the one POST under the prefix that reads.
    #[test]
    fn the_kv_browser_routes_fall_through_to_read_on_purpose() {
        assert_eq!(
            classify(&Method::POST, "/api/v1/resources/kv/list"),
            RouteClass::Read
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/resources/kv/namespaces"),
            RouteClass::Read
        );
        // ...and they are NOT the gated KV family: a different prefix, which
        // keeps its plan flag and its quota halves to itself.
        assert_eq!(
            classify(&Method::POST, "/api/v1/kv"),
            RouteClass::Gated(Feature::Kv, GatedOp::Mixed)
        );
    }

    // ---- PLAN_QUEEN_KAFKA.md C2: the batched read-from-offset ----

    /// The whole Cloud consume path of the Kafka facade is this one route, and
    /// before it had an arm it fell through to the fail-closed `/api/` default
    /// and answered 404. `Consume`, not `Read`: see the arm's comment — `Read`
    /// is `scopes.read || scopes.admin` for an api key (auth.rs), which the
    /// consume-scoped key a Kafka consumer holds does not carry, and it is open
    /// to every user role including `Viewer`.
    #[test]
    fn fetch_is_consume_and_post_only() {
        let post = Method::POST;
        assert_eq!(classify(&post, "/api/v1/fetch"), RouteClass::Consume);
        assert_ne!(classify(&post, "/api/v1/fetch"), RouteClass::Read);
        // One method on one exact path at the broker, so every other shape
        // fails closed here instead of travelling to a 405.
        for m in [Method::GET, Method::PUT, Method::DELETE, Method::PATCH] {
            let c = classify(&m, "/api/v1/fetch");
            assert_eq!(c, RouteClass::Blocked, "{m} /api/v1/fetch");
        }
        // Axum redirects no trailing slash, so the spelling the broker 404s is
        // the spelling the proxy blocks — the treatment `/api/v1/push/` gets.
        assert_eq!(classify(&post, "/api/v1/fetch/"), RouteClass::Blocked);
        // and the arm does not swallow a neighbour that does not exist yet
        assert_eq!(classify(&post, "/api/v1/fetchall"), RouteClass::Blocked);
    }

    /// The tenant feed hands out the payloads of every queue at once: the
    /// authority of a consumer, never the `Read` every user role has, and
    /// POST-only on one exact path, like the fetch. Before its arm it fell
    /// through to the fail-closed `/api/` default: no feed read reached a
    /// broker behind the proxy.
    #[test]
    fn feed_is_consume_and_post_only() {
        let post = Method::POST;
        assert_eq!(classify(&post, "/api/v1/feed"), RouteClass::Consume);
        assert_ne!(classify(&post, "/api/v1/feed"), RouteClass::Read);
        for m in [Method::GET, Method::PUT, Method::DELETE, Method::PATCH] {
            assert_eq!(
                classify(&m, "/api/v1/feed"),
                RouteClass::Blocked,
                "{m} /api/v1/feed"
            );
        }
        assert_eq!(classify(&post, "/api/v1/feed/"), RouteClass::Blocked);
        assert_eq!(classify(&post, "/api/v1/feeds"), RouteClass::Blocked);
    }

    /// The offset for a time is the fetch's other twin: offsets and append
    /// times of a tenant's queues, the authority of a consumer, POST-only on
    /// one exact path.
    #[test]
    fn fetch_offsets_is_consume_and_post_only() {
        let post = Method::POST;
        assert_eq!(
            classify(&post, "/api/v1/fetch/offsets"),
            classify(&post, "/api/v1/fetch"),
            "the offset for a time and the fetch it feeds carry one authority"
        );
        assert_eq!(
            classify(&post, "/api/v1/fetch/offsets"),
            RouteClass::Consume
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/fetch/offsets"),
            RouteClass::Blocked
        );
    }

    /// PLAN_S3_SINK.md §5.1/§8. Partition discovery is the fetch's twin and
    /// classifies identically: it hands out the partition names, offsets and
    /// watermarks of a tenant's queues, which is the authority of a consumer,
    /// and it is POST-only on one exact path.
    #[test]
    fn partitions_changed_is_consume_and_post_only() {
        let post = Method::POST;
        assert_eq!(
            classify(&post, "/api/v1/partitions/changed"),
            RouteClass::Consume
        );
        assert_eq!(
            classify(&post, "/api/v1/partitions/changed"),
            classify(&post, "/api/v1/fetch"),
            "discovery and the fetch it feeds carry one authority"
        );
        // `Read` would be the wrong authority in both directions: a
        // consume-scoped api key does not have it, and every user role does.
        assert_ne!(
            classify(&post, "/api/v1/partitions/changed"),
            RouteClass::Read
        );
        // One method on one exact path at the broker, so every other shape
        // fails closed here instead of travelling to a 405.
        for m in [Method::GET, Method::PUT, Method::DELETE, Method::PATCH] {
            assert_eq!(
                classify(&m, "/api/v1/partitions/changed"),
                RouteClass::Blocked,
                "{m} /api/v1/partitions/changed"
            );
        }
        // Axum redirects no trailing slash, so the spelling the broker 404s is
        // the spelling the proxy blocks.
        assert_eq!(
            classify(&post, "/api/v1/partitions/changed/"),
            RouteClass::Blocked
        );
        // ...and the arm does not swallow a neighbour that does not exist yet.
        for p in [
            "/api/v1/partitions",
            "/api/v1/partitions/",
            "/api/v1/partitions/changedall",
            "/api/v1/partitions/list",
        ] {
            assert_eq!(classify(&post, p), RouteClass::Blocked, "{p}");
        }
    }

    /// The §9.6 trap with one extra tooth: a sink refused DISCOVERY cannot even
    /// learn which partitions it is behind on, so it stops mirroring a queue
    /// whose backlog keeps growing — the opposite of what a storage block is
    /// for. The route must therefore never land on a class a block can refuse.
    #[test]
    fn partitions_changed_is_never_on_a_quota_blockable_class() {
        let c = classify(&Method::POST, "/api/v1/partitions/changed");
        assert_ne!(c, RouteClass::Produce);
        assert!(
            !matches!(c, RouteClass::Gated(_, _)),
            "{c:?} would put a plan gate on the discovery path"
        );
    }

    /// A fetch grows nothing and must never come back as a class a storage or
    /// monthly block can refuse: a consumer refused a READ is a consumer stuck
    /// at an offset it can never move past, with the backlog still growing.
    /// The §9.6 trap, on the read side.
    #[test]
    fn fetch_is_never_on_a_quota_blockable_class() {
        let c = classify(&Method::POST, "/api/v1/fetch");
        assert_ne!(c, RouteClass::Produce);
        let gated = matches!(c, RouteClass::Gated(_, _));
        assert!(!gated, "{c:?} would put a plan gate on the consume path");
    }

    /// The fetch long poll is `maxWaitMs` in the BODY (server's C2 handler),
    /// not `wait=true` in the query, so this predicate cannot see it: a fetch
    /// takes no parked slot and forwards on the plain
    /// `upstream_request_timeout_ms`, not the long-poll one. Pinned because
    /// that timeout (35s default) is what has to cover the server's 30s
    /// `MAX_WAIT_MS`, and because a parked-gauge decision should be made, not
    /// inherited.
    #[test]
    fn fetch_is_not_a_wait_pop() {
        let q = Some("wait=true&timeout=30000");
        assert!(!is_wait_pop("/api/v1/fetch", q));
        assert!(!is_wait_pop("/api/v1/fetch", None));
    }

    // ---- PLAN_KV_TIMERS.md §9.8 P1: the kv + timers gate ----

    #[test]
    fn kv_routes_are_gated_and_split_by_what_they_do() {
        use GatedOp::*;
        assert_eq!(
            classify(&Method::POST, "/api/v1/kv"),
            RouteClass::Gated(Feature::Kv, Mixed)
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/kv/orders/9f1/items"),
            RouteClass::Gated(Feature::Kv, Read),
            "the key is a catch-all: slashes inside it are still one key route"
        );
        assert_eq!(
            classify(&Method::PUT, "/api/v1/kv/orders/9f1"),
            RouteClass::Gated(Feature::Kv, Grow)
        );
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/kv/orders/9f1"),
            RouteClass::Gated(Feature::Kv, Open),
            "a delete is how a tenant at its cap gets back under it (§9.5)"
        );
    }

    /// §5.5: `getPrefix` lives only inside the POST batch. There is no
    /// prefix-in-a-query-string surface, so a GET on the batch path is not a
    /// shape that may ever be made to work — it fails closed at the proxy.
    #[test]
    fn kv_batch_path_is_post_only() {
        for m in [Method::GET, Method::PUT, Method::DELETE, Method::PATCH] {
            assert_eq!(
                classify(&m, "/api/v1/kv"),
                RouteClass::Blocked,
                "{m} /api/v1/kv"
            );
        }
        assert_eq!(
            classify(&Method::PATCH, "/api/v1/kv/ns/k"),
            RouteClass::Blocked
        );
    }

    /// The locks route: KV's plan flag, never the storage block, and never
    /// the class the Kafka override keys on.
    #[test]
    fn locks_are_gated_by_the_kv_plan_and_never_blocked() {
        for p in ["/api/v1/locks", "/api/v1/locks/"] {
            let class = classify(&Method::POST, p);
            assert_eq!(class, RouteClass::Gated(Feature::Kv, GatedOp::Open), "{p}");
            assert!(
                !crate::kafka_kv::is_kv_batch(class),
                "a locks call is not the KV batch whose body decides its class"
            );
        }
        // One route, one method: nothing else is served there.
        for m in [Method::GET, Method::PUT, Method::DELETE, Method::PATCH] {
            assert_eq!(classify(&m, "/api/v1/locks"), RouteClass::Blocked, "{m}");
        }
        assert_eq!(
            classify(&Method::POST, "/api/v1/locks/daily-report"),
            RouteClass::Blocked,
            "a lock is named in the body, never in the path"
        );
        assert_eq!(
            classify(&Method::POST, "/api/v1/locksmith"),
            RouteClass::Blocked
        );
    }

    /// §9.6, the whole point of the split. The cancel route must never come
    /// back as anything a quota gate can refuse.
    #[test]
    fn timer_cancel_is_never_on_the_blockable_half() {
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/timers/orders/campaign-42"),
            RouteClass::Gated(Feature::Timers, GatedOp::Open)
        );
        // Peek and list are reads.
        assert_eq!(
            classify(&Method::GET, "/api/v1/timers/orders/campaign-42"),
            RouteClass::Gated(Feature::Timers, GatedOp::Read)
        );
        assert_eq!(
            classify(&Method::GET, "/api/v1/timers/orders"),
            RouteClass::Gated(Feature::Timers, GatedOp::Read)
        );
        // and so is every queue's list at once
        assert_eq!(
            classify(&Method::GET, "/api/v1/timers"),
            RouteClass::Gated(Feature::Timers, GatedOp::Read)
        );
        // The batch carries both halves, so its class says "look at the body".
        assert_eq!(
            classify(&Method::POST, "/api/v1/timers"),
            RouteClass::Gated(Feature::Timers, GatedOp::Mixed)
        );
        assert_eq!(
            classify(&Method::PUT, "/api/v1/timers"),
            RouteClass::Blocked
        );
        assert_eq!(
            classify(&Method::DELETE, "/api/v1/timers"),
            RouteClass::Blocked
        );
    }

    /// The neighbours must not be dragged into the new families by a prefix
    /// that is one character too short.
    #[test]
    fn kv_and_timer_prefixes_do_not_swallow_neighbours() {
        assert_eq!(
            classify(&Method::POST, "/api/v1/kvstore"),
            RouteClass::Blocked
        );
        assert_eq!(
            classify(&Method::POST, "/api/v1/timersets"),
            RouteClass::Blocked
        );
        assert_eq!(
            classify(&Method::POST, "/api/v1/ephemerals"),
            RouteClass::Blocked
        );
        // and the families themselves never fall through to the open Read set
        assert_ne!(classify(&Method::GET, "/api/v1/kv/ns/k"), RouteClass::Read);
        assert_ne!(classify(&Method::GET, "/api/v1/timers/q"), RouteClass::Read);
        assert_ne!(
            classify(&Method::GET, "/api/v1/ephemeral/queues"),
            RouteClass::Read
        );
    }

    // ---- EPHEMERAL_QUEUES.md §5.1: the RAM family ----

    /// The §5.1 table, verbatim. Every row of it, and nothing else.
    #[test]
    fn ephemeral_routes_are_the_plan_table() {
        use GatedOp::*;
        for (m, p, op) in [
            (Method::POST, "/api/v1/ephemeral/push", Grow),
            (Method::GET, "/api/v1/ephemeral/pop", Open),
            (Method::POST, "/api/v1/ephemeral/ack", Open),
            (Method::POST, "/api/v1/ephemeral/configure", Open),
            (Method::POST, "/api/v1/ephemeral/reset", Open),
            (Method::DELETE, "/api/v1/ephemeral/queue/orders", Open),
            (Method::GET, "/api/v1/ephemeral/queues", Read),
            (Method::GET, "/api/v1/ephemeral/queues/orders/depth", Read),
        ] {
            assert_eq!(
                classify(&m, p),
                RouteClass::Gated(Feature::Ephemeral, op),
                "{m} {p}"
            );
        }
    }

    /// `push` is the only verb a quota may ever refuse. A `reset` or a queue
    /// `DELETE` on the blockable half would lock a tenant out of the only way
    /// to free the RAM it is over on — the §9.5 rule, on a class where the
    /// bytes are even more finite.
    #[test]
    fn only_ephemeral_push_is_on_the_blockable_half() {
        for (m, p) in [
            (Method::GET, "/api/v1/ephemeral/pop"),
            (Method::POST, "/api/v1/ephemeral/ack"),
            (Method::POST, "/api/v1/ephemeral/configure"),
            (Method::POST, "/api/v1/ephemeral/reset"),
            (Method::DELETE, "/api/v1/ephemeral/queue/orders"),
            (Method::GET, "/api/v1/ephemeral/queues"),
            (Method::GET, "/api/v1/ephemeral/queues/orders/depth"),
        ] {
            assert_ne!(
                classify(&m, p),
                RouteClass::Gated(Feature::Ephemeral, GatedOp::Grow),
                "{m} {p}"
            );
            // and no ephemeral route is Produce: it would inherit the durable
            // storage blocks wholesale, which have no referent in RAM.
            assert_ne!(classify(&m, p), RouteClass::Produce, "{m} {p}");
        }
        assert_ne!(
            classify(&Method::POST, "/api/v1/ephemeral/push"),
            RouteClass::Produce
        );
    }

    /// One method per path at the broker, so every other shape fails closed
    /// here instead of travelling to a 405 — and an unknown verb in the family
    /// is a 404, not a forwarded guess.
    #[test]
    fn ephemeral_family_is_method_exact_and_fails_closed() {
        for (m, p) in [
            (Method::GET, "/api/v1/ephemeral/push"),
            (Method::PUT, "/api/v1/ephemeral/push"),
            (Method::POST, "/api/v1/ephemeral/pop"),
            (Method::DELETE, "/api/v1/ephemeral/pop"),
            (Method::PUT, "/api/v1/ephemeral/ack"),
            (Method::GET, "/api/v1/ephemeral/reset"),
            (Method::POST, "/api/v1/ephemeral/queues"),
            (Method::DELETE, "/api/v1/ephemeral/queues"),
            (Method::GET, "/api/v1/ephemeral/queue/orders"),
            (Method::POST, "/api/v1/ephemeral/queue/orders"),
            // unknown members of the family, and the family root itself
            (Method::POST, "/api/v1/ephemeral/bogus"),
            (Method::GET, "/api/v1/ephemeral/bogus"),
            (Method::DELETE, "/api/v1/ephemeral/bogus"),
            (Method::GET, "/api/v1/ephemeral/"),
            (Method::GET, "/api/v1/ephemeral"),
            // the depth read needs its exact tail: a bare queue, or anything
            // past `depth`, is not a route the broker registers
            (Method::GET, "/api/v1/ephemeral/queues/orders"),
            (Method::GET, "/api/v1/ephemeral/queues/orders/depth/extra"),
        ] {
            assert_eq!(classify(&m, p), RouteClass::Blocked, "{m} {p}");
        }
    }

    /// Regression guard for the §9.6 trap in its original form: if anyone ever
    /// "simplifies" these to Produce, every cancel starts answering 403 while
    /// the fire keeps going. Fail here, loudly, instead of in production.
    #[test]
    fn no_kv_or_timer_route_is_classified_as_produce() {
        for (m, p) in [
            (Method::POST, "/api/v1/kv"),
            (Method::PUT, "/api/v1/kv/ns/k"),
            (Method::DELETE, "/api/v1/kv/ns/k"),
            (Method::GET, "/api/v1/kv/ns/k"),
            (Method::POST, "/api/v1/timers"),
            (Method::DELETE, "/api/v1/timers/q/k"),
            (Method::GET, "/api/v1/timers/q/k"),
            (Method::GET, "/api/v1/timers"),
        ] {
            assert_ne!(classify(&m, p), RouteClass::Produce, "{m} {p}");
        }
    }

    /// The operator subset is a CLOSED list. Anything not on it that used to
    /// be blocked must still be blocked — the whole point of the per-cell flag
    /// is that turning it on widens the surface by exactly these four paths.
    #[test]
    fn operator_subset_is_exactly_the_agreed_six() {
        for p in [
            "/api/v1/status",
            "/api/v1/analytics/system-metrics",
            "/api/v1/analytics/worker-metrics",
            "/api/v1/raft/status",
            "/api/v1/raft/members",
            "/metrics/prometheus",
        ] {
            assert_eq!(classify(&Method::GET, p), RouteClass::Operator, "{p}");
        }
        // The rest of `/api/v1/system/*` and `/api/v1/raft/*` stays blocked,
        // for every method.
        for m in [Method::GET, Method::POST] {
            assert_eq!(
                classify(&m, "/api/v1/system/shared-state"),
                RouteClass::Blocked,
                "{m}"
            );
            assert_eq!(
                classify(&m, "/api/v1/raft/liveness"),
                RouteClass::Blocked,
                "{m}"
            );
        }
    }

    #[test]
    fn cluster_and_namespace_routes_are_operator_and_method_exact() {
        for (m, p) in [
            (Method::GET, "/api/v1/cluster"),
            (Method::HEAD, "/api/v1/cluster"),
            (Method::GET, "/api/v1/cluster/history"),
            (Method::GET, "/api/v1/cluster/sub-clusters"),
            (Method::POST, "/api/v1/cluster/sub-clusters/1/retire"),
            (Method::GET, "/api/v1/cluster/moves"),
            (Method::POST, "/api/v1/cluster/moves"),
            (Method::GET, "/api/v1/cluster/moves/m-01JFAB3K9Q"),
            (Method::POST, "/api/v1/cluster/moves/m-01JFAB3K9Q/cancel"),
            (Method::POST, "/api/v1/cluster/moves/m-01JFAB3K9Q/undo"),
            (Method::POST, "/api/v1/cluster/moves/m-01JFAB3K9Q/take-back"),
            (Method::POST, "/api/v1/cluster/moves/m-01JFAB3K9Q/release"),
            (Method::GET, "/api/v1/cluster/advice"),
            (Method::POST, "/api/v1/cluster/advice/a-01JFAB7ZX2/start"),
            (Method::POST, "/api/v1/cluster/advice/a-01JFAB7ZX2/dismiss"),
            (Method::GET, "/api/v1/namespaces"),
            (Method::HEAD, "/api/v1/namespaces"),
            (Method::GET, "/api/v1/namespaces/"),
            (Method::GET, "/api/v1/namespaces/billing"),
            (Method::HEAD, "/api/v1/namespaces/billing"),
            (Method::PUT, "/api/v1/namespaces/billing"),
            (Method::PUT, "/api/v1/namespaces/billing/aliases"),
        ] {
            assert_eq!(classify(&m, p), RouteClass::Operator, "{m} {p}");
        }
        // Every other verb or path shape fails closed as Blocked.
        for (m, p) in [
            (Method::POST, "/api/v1/cluster"),
            (Method::DELETE, "/api/v1/cluster"),
            (Method::GET, "/api/v1/cluster/"),
            (Method::POST, "/api/v1/cluster/history"),
            (Method::GET, "/api/v1/cluster/sub-clusters/1"),
            (Method::GET, "/api/v1/cluster/sub-clusters/1/retire"),
            (Method::POST, "/api/v1/cluster/sub-clusters//retire"),
            (Method::POST, "/api/v1/cluster/sub-clusters/1/retire/extra"),
            (Method::DELETE, "/api/v1/cluster/moves/m-1"),
            (Method::POST, "/api/v1/cluster/moves/m-1"),
            (Method::GET, "/api/v1/cluster/moves/m-1/cancel"),
            (Method::GET, "/api/v1/cluster/moves/m-1/take-back"),
            (Method::POST, "/api/v1/cluster/moves/m-1/unknown"),
            (Method::POST, "/api/v1/cluster/moves//cancel"),
            (Method::POST, "/api/v1/cluster/advice"),
            (Method::GET, "/api/v1/cluster/advice/a-1/start"),
            (Method::POST, "/api/v1/cluster/advice/a-1/other"),
            (Method::GET, "/api/v1/cluster/unknown"),
            (Method::POST, "/api/v1/namespaces"),
            (Method::PUT, "/api/v1/namespaces"),
            (Method::PUT, "/api/v1/namespaces/"),
            (Method::DELETE, "/api/v1/namespaces/billing"),
            (Method::POST, "/api/v1/namespaces/billing"),
            (Method::GET, "/api/v1/namespaces/billing/aliases"),
            (Method::POST, "/api/v1/namespaces/billing/aliases"),
            (Method::DELETE, "/api/v1/namespaces/billing/aliases"),
            (Method::PUT, "/api/v1/namespaces//aliases"),
            (Method::PUT, "/api/v1/namespaces/billing/aliases/extra"),
            (Method::GET, "/api/v1/namespaces/billing/other"),
        ] {
            assert_eq!(classify(&m, p), RouteClass::Blocked, "{m} {p}");
        }
    }

    #[test]
    fn hard_blocked_routes_are_not_operator_openable() {
        for p in [
            "/api/v1/migration/start",
            "/api/v1/migration/status",
            "/internal/api/notify",
            "/internal/api/shared-state/stats",
            "/api/v1/stats/refresh",
            "/api/v1/pop",
            "/api/v1/pop/",
            "/metrics",
            "/status",
            // neighbour of the two allowed /system paths
            "/api/v1/system/shared-state",
        ] {
            assert_eq!(classify(&Method::GET, p), RouteClass::Blocked, "{p}");
        }
    }

    #[test]
    fn wait_pop() {
        assert!(is_wait_pop(
            "/api/v1/pop/queue/q",
            Some("wait=true&timeout=5000")
        ));
        assert!(!is_wait_pop("/api/v1/pop/queue/q", Some("timeout=5000")));
        assert!(!is_wait_pop("/api/v1/push", Some("wait=true")));
        assert_eq!(poll_timeout_ms(Some("wait=true&timeout=5000")), Some(5000));
    }

    /// The broker decodes the query, and an ephemeral pop takes three words for
    /// true: a pop that waits there takes its place here, however it is spelled.
    #[test]
    fn a_pop_that_waits_is_seen_in_every_spelling() {
        for path in ["/api/v1/pop/queue/q", "/api/v1/ephemeral/pop"] {
            for q in [
                "w%61it=true",
                "queue=q&wait=%74%72ue",
                "%77%61%69%74=true&batch=1",
                "wait=1",
                "wait=yes",
                "wait=%31",
                "wait=false&wait=true",
            ] {
                assert!(is_wait_pop(path, Some(q)), "{path}?{q}");
            }
            for q in [
                "wait=false",
                "wait=0",
                "wait",
                "w%2561it=true",
                "await=true",
            ] {
                assert!(!is_wait_pop(path, Some(q)), "{path}?{q}");
            }
        }
        for (q, ms) in [
            ("wait=true&t%69meout=%35000", Some(5000)),
            ("timeout=1&timeout=60000", Some(60_000)),
            ("wait=true", None),
            ("timeout=soon", None),
        ] {
            assert_eq!(poll_timeout_ms(Some(q)), ms, "{q}");
        }
    }

    /// The RAM pop parks exactly like the durable one, so it must take the
    /// long-poll upstream timeout and a `limits.parked_slot` — both of which
    /// gateway.rs decides from this one predicate.
    #[test]
    fn ephemeral_wait_pop_parks_too() {
        assert!(is_wait_pop(
            "/api/v1/ephemeral/pop",
            Some("queue=inbox&wait=true&timeout=20000")
        ));
        assert!(!is_wait_pop(
            "/api/v1/ephemeral/pop",
            Some("queue=inbox&batch=10")
        ));
        assert!(!is_wait_pop("/api/v1/ephemeral/pop", None));
        // a push carrying the parameter is still not a parked consumer
        assert!(!is_wait_pop("/api/v1/ephemeral/push", Some("wait=true")));
        // same query vocabulary as the durable wire, so one parser serves both
        assert_eq!(
            poll_timeout_ms(Some("queue=inbox&wait=true&timeout=20000")),
            Some(20_000)
        );
    }
}
