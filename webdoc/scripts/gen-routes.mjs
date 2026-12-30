/**
 * Generate the broker's HTTP route table from the router itself.
 *
 * Three facts per route, each derived rather than transcribed:
 *   path + method  the raft router's `.route(` chain plus the generic
 *                  adapter's arms (`brokerRoutes` in lib/source.mjs)
 *   access level   `auth::route_access_level`, mirrored below behind a
 *                  fingerprint guard
 *   tenant-scoped  whether the handler reads the tenant: the `Tenant` request
 *                  extension for a router handler, the request context for an
 *                  adapter handler. `/api/v1/system/*` is the cell's by
 *                  definition, whatever the handler takes.
 *
 * The old hand-written site drifted into documenting two routes that never
 * existed. This is the fix for that class of bug.
 */

import {
  adapterIgnoresCtx,
  assertFingerprint,
  brokerRoutes,
  cell,
  CLUSTER_ROUTES,
  emitPartial,
  fnBody,
  isCheck,
  NAMESPACE_ROUTES,
  RAFT_ADAPTER,
  RAFT_ADAPTER_DYNAMIC,
  RAFT_ROUTER,
  repoRead,
  rustFiles,
} from "./lib/source.mjs";

const AUTH = "server/src/auth.rs";

// ---------------------------------------------------------------------------
// 2. Access level — mirror of server/src/auth.rs `route_access_level`
// ---------------------------------------------------------------------------

// Bump this after re-reading the Rust when the guard trips.
// 2026-08-17: re-read for PLAN_KV_TIMERS.md §8.1. The KV and timer families were
// answering read-write on every route including the GETs, because the Rust named
// none of them and they reached the fallthrough at the bottom of the function.
// 2026-08-21: re-read for EPHEMERAL_QUEUES.md §3.9. Three new rules, mirrored
// below in the same order the Rust evaluates them: the two ephemeral STATUS
// reads are read-only and live INSIDE the GET block (the documented trap), the
// ephemeral push is write-only like the durable push, and the rest of the family
// — pop, ack, configure, reset, the queue delete — is read-write by an explicit
// arm rather than by the fallthrough.
// 2026-08-28: re-read for PLAN_QUEEN_KAFKA.md C2. One new rule, mirrored below
// in the position the Rust evaluates it: `POST /api/v1/fetch` is read-only, and
// it sits AFTER the `m === "GET"` block rather than inside it, because a batch
// fetch carries its request in a body. Without the arm it reaches the
// read-write fallthrough and the table claims a log read needs write access.
// 2026-09-04: re-read for the bulk DLQ purge. One new rule, mirrored below in
// the position the Rust evaluates it: `DELETE /api/v1/dlq` is admin, and it
// sits in the admin block ABOVE the GET block, so the `GET /api/v1/dlq` read
// stays read-only. Path-exact, not a prefix: the Rust writes `path ==`.
// 2026-09-04: re-read for PLAN_S3_SINK.md §5.1. One new rule, mirrored below in
// the position the Rust evaluates it: `POST /api/v1/partitions/changed` is
// read-only, immediately after the fetch arm it is the twin of, and outside the
// `m === "GET"` block for the same reason (the batch request is a body).
// Without the arm it reaches the read-write fallthrough and the table claims
// that listing partition names needs write access, which would make a read-only
// token useless to the sink.
// 2026-09-11: re-read for PLAN_DASHBOARD_ACTIONS.md §2.5. One new rule,
// mirrored below in the position the Rust evaluates it: `POST
// /api/v1/resources/kv/list` — the console's keyset page over a KV namespace —
// is read-only, immediately after the two arms it shares its shape with (a pure
// read whose request is a body). It is a POST because its cursor is a KEY, and a
// key in a query string is recorded by every access log between the browser and
// the broker; without the arm it reaches the read-write fallthrough and the
// published table says a read-only token cannot browse. Its GET sibling
// (`/api/v1/resources/kv/namespaces`) needs no arm: it is already inside the
// `m === "GET"` block's `/api/v1/resources/` read.
// 2026-10-02: re-read for 2.0.0-beta.6. Three new rules, mirrored below in the
// order the Rust evaluates them:
//   * `POST /api/v1/fetch/offsets` (the offset a partition's log had reached at
//     a time) is read-only, the fetch arm's twin, right after it.
//   * the tenant purge and the quota grant — `DELETE /api/v1/resources/tenant`
//     and `POST /api/v1/resources/quota` — are ADMIN (every verb), because they
//     act on the tenant the request NAMES, not the edge's. They were read-write
//     by the fallthrough, which let any read-write token wipe a tenant or the
//     embedded proxy's own system tenant; now in the admin block, path-exact.
//   * the Postgres connectors (feature `pg`): every verb but GET is admin
//     (a connector carries a database password and decides what it writes), the
//     GET reads are read-only, first in the GET block.
// 2026-10-08: re-read for locks. One new rule, mirrored below in the position
// the Rust evaluates it: everything under `/api/v1/locks` is read-write, stated
// right after the KV and timer arm instead of left to the fallthrough. The
// route is POST only, so nothing for it belongs in the `m === "GET"` block: a
// `get` operation travels in the POST body and takes the route's level.
// 2026-10-31: re-read for the console's Streams page. One new rule, in the
// position the Rust evaluates it: `GET /streams/v1/queries` (the list) is
// read-only, right after the two state reads; the POST on the same path (the
// register) keeps the family's read-write.
// 2026-11-06: re-read for the tenant feed. One new rule, in the position the
// Rust evaluates it: `POST /api/v1/feed` (every push of the tenant's queues in
// log order) is read-only, right after the fetch arm whose records it reads,
// and outside the `m === "GET"` block for the same reason (a body request).
// 2026-12-30: re-read for a broker with auth on. The cluster's own routes
// (`/api/v1/cluster`, every verb) and every write under `/api/v1/namespaces`
// are ADMIN, in the admin block after the connectors: they were read-write by
// the fallthrough, so any service's token could move another service's
// namespace. In the GET block, first: the routing map (`GET
// /api/v1/namespaces`) is `any-role`, a level of its own, because a client
// with a write-only token must read it to know where to push; one namespace's
// row is read-only.
// 2026-12-30, later: the rule reads the path with its escapes decoded, as the
// adapter does. No published path has one, so nothing changes here.
const ACCESS_FINGERPRINT = "14f2007aaf01fe16";

/** PLAN_PG_CONNECTORS.md — the connectors config surface (feature `pg`). */
function isConnectorsPath(path) {
  return path === "/api/v1/connectors" || path.startsWith("/api/v1/connectors/");
}

function accessLevel(method, path) {
  const m = method;

  if (path === "/health" || path === "/metrics" || path === "/metrics/prometheus") return "public";
  if (path === "/" || path.startsWith("/assets/") || path.startsWith("/favicon")) return "public";
  // Broker-direct dashboard identity (handlers/standalone.rs): public by
  // design — /auth/me 401s ITSELF when auth is enabled, /auth/login is the
  // page that explains auth, /auth/logout is a session no-op.
  if (path === "/auth/me" || path === "/auth/login" || path === "/auth/logout") return "public";

  if (path.startsWith("/api/v1/system/") || path.startsWith("/internal/")) return "admin";
  if (m === "DELETE" && path.startsWith("/api/v1/consumer-groups/")) return "admin";
  if (m === "DELETE" && path.startsWith("/api/v1/resources/queues/")) return "admin";
  // Bulk DLQ purge: a queue-wide delete, so admin rather than the read-write
  // a single-row purge takes. Path-exact, mirroring the Rust.
  if (m === "DELETE" && path === "/api/v1/dlq") return "admin";
  if (path === "/api/v1/stats/refresh") return "admin";
  // The tenant purge and the quota grant act on the tenant the request NAMES
  // (query or body), so they are operator verbs: admin on every verb,
  // path-exact. They were read-write by the fallthrough.
  if (path === "/api/v1/resources/tenant" || path === "/api/v1/resources/quota") return "admin";
  // The Postgres connectors: every verb but GET is admin (see the GET arm for
  // the reads).
  if (isConnectorsPath(path) && m !== "GET") return "admin";
  // The cluster itself, reads included, and every write of where a namespace
  // lives: the operator's.
  if (path === "/api/v1/cluster" || path.startsWith("/api/v1/cluster/")) return "admin";
  if (path.startsWith("/api/v1/namespaces") && m !== "GET") return "admin";

  if (m === "GET") {
    // The map clients route by: a token of any role. One namespace's row is a
    // read.
    if (path.replace(/\/+$/, "") === "/api/v1/namespaces") return "any-role";
    if (path.startsWith("/api/v1/namespaces")) return "read-only";
    // The connectors' reads (redacted; the admin arm above takes the writes).
    if (isConnectorsPath(path)) return "read-only";
    if (path === "/status") return "read-only";
    if (path.startsWith("/api/v1/status") || path.startsWith("/api/v1/analytics")) return "read-only";
    if (path.startsWith("/api/v1/resources/")) return "read-only";
    if (path.startsWith("/api/v1/messages")) return "read-only";
    if (path.startsWith("/api/v1/consumer-groups")) return "read-only";
    if (path.startsWith("/api/v1/dlq")) return "read-only";
    if (path.startsWith("/api/v1/traces")) return "read-only";
    // PLAN_KV_TIMERS.md §8.1: inside the GET block, never outside it.
    if (path.startsWith("/api/v1/kv")) return "read-only";
    if (path.startsWith("/api/v1/timers")) return "read-only";
    // EPHEMERAL_QUEUES.md §3.9: the two status reads only. The pop is a GET but
    // it mutates, so it is read-write further down.
    if (path.startsWith("/api/v1/ephemeral/queues")) return "read-only";
  }

  // PLAN_QUEEN_KAFKA.md C2: a pure read that takes no lease and moves no
  // cursor. Outside the GET block because the batch request is a body.
  if (m === "POST" && path === "/api/v1/fetch") return "read-only";

  // The tenant feed: the fetch arm's records in log order across queues.
  // Nothing leased, nothing moved; method- and path-exact.
  if (m === "POST" && path === "/api/v1/feed") return "read-only";

  // The fetch arm's other twin: the offset a partition's log had reached at a
  // time. Nothing leased, nothing moved; method- and path-exact.
  if (m === "POST" && path === "/api/v1/fetch/offsets") return "read-only";

  // The fetch arm's twin: partition discovery, nothing leased and nothing
  // moved, and it hands out strictly less than the fetch beside it.
  // Method-exact, so a future verb on the path does not inherit it.
  if (m === "POST" && path === "/api/v1/partitions/changed") return "read-only";

  // PLAN_DASHBOARD_ACTIONS.md §2.5: the console's KV page. A read whose cursor
  // is a key, hence a POST; method- and path-exact, like the two arms above it.
  if (m === "POST" && path === "/api/v1/resources/kv/list") return "read-only";

  if (path === "/streams/v1/state/get" || path === "/streams/v1/state/partitions") return "read-only";
  // The console's list of streams: a read, method- and path-exact, so the
  // register on the same path (a POST) stays read-write.
  if (m === "GET" && path === "/streams/v1/queries") return "read-only";
  if (path.startsWith("/streams/")) return "read-write";

  if (path === "/api/v1/push") return "write-only";
  // Scheduling a timer is a produce operation; cancelling one is not.
  if (m === "POST" && path === "/api/v1/timers") return "write-only";
  // An ephemeral push is a produce operation, like the durable push.
  if (m === "POST" && path === "/api/v1/ephemeral/push") return "write-only";

  if (path.startsWith("/api/v1/kv") || path.startsWith("/api/v1/timers")) return "read-write";
  // Locks: one POST route whose body takes, renews, gives back or reads a
  // permit. Read-write for the route, whatever the operations in the body.
  if (path.startsWith("/api/v1/locks")) return "read-write";
  // Pop, ack, configure, reset and the queue delete.
  if (path.startsWith("/api/v1/ephemeral")) return "read-write";

  return "read-write";
}

// ---------------------------------------------------------------------------
// 3. Tenant scoping
// ---------------------------------------------------------------------------

/** Router handlers: does the handler take the Tenant extension? */
function tenantScopedHandlers() {
  const scoped = new Set();
  const known = new Set();
  for (const { text } of rustFiles("server/src")) {
    const re = /pub(?:\([^)]*\))? async fn (\w+)\s*\(([\s\S]*?)\)\s*->/g;
    let m;
    while ((m = re.exec(text))) {
      const [, name, args] = m;
      known.add(name);
      if (/tenant::Tenant|Extension<Tenant>/.test(args)) scoped.add(name);
    }
  }
  return { scoped, known };
}

/** Adapter handlers that exist, by name (`async fn` in the phase2 files). */
function adapterHandlers() {
  const known = new Set();
  const files = [RAFT_ADAPTER, ...rustFiles("server/src/rsm/facade/real/phase2").map((f) => f.path)];
  for (const f of files) {
    for (const [, name] of repoRead(f).matchAll(/async fn (\w+)\s*\(/g)) known.add(name);
  }
  return known;
}

// ---------------------------------------------------------------------------
// 4. Grouping for presentation
// ---------------------------------------------------------------------------

const GROUPS = [
  ["Message plane", (p) => /^\/api\/v1\/(push|pop|ack|transaction|lease)/.test(p)],
  // The KV console pair is excluded here and claimed by the KV group below: it
  // lives under /api/v1/resources so the proxy classifies it as a read by
  // prefix (PLAN_DASHBOARD_ACTIONS.md §2.5), but a reader looking for the key/
  // value surface must find it with its family and not among the queues.
  ["Queues and partitions", (p) =>
    /^\/api\/v1\/(configure|resources)/.test(p) && !p.startsWith("/api/v1/resources/kv/")],
  ["Consumer groups", (p) => p.startsWith("/api/v1/consumer-groups")],
  ["Messages, DLQ and traces", (p) => /^\/api\/v1\/(messages|dlq|traces)/.test(p)],
  ["Status, metrics and analytics", (p) =>
    /^\/api\/v1\/(status|analytics|stats)/.test(p) ||
    ["/health", "/status", "/metrics", "/metrics/prometheus"].includes(p)],
  ["Streams", (p) => p.startsWith("/streams/")],
  // These eight are registered unconditionally, like every other row here: the
  // boot flags that used to gate them are gone. Without this entry they land in
  // "Ungrouped".
  ["Key/value state and timers", (p) =>
    /^\/api\/v1\/(kv|timers)(\/|$)/.test(p) || p.startsWith("/api/v1/resources/kv/")],
  // One route, registered unconditionally. A lock is a KV row, but a reader
  // looking for "lock" must find it under its own name; without this entry it
  // lands in "Ungrouped".
  ["Locks and semaphores", (p) => /^\/api\/v1\/locks(\/|$)/.test(p)],
  // EPHEMERAL_QUEUES.md §3.1. Registered unconditionally like the eight above;
  // without this entry the family lands in "Ungrouped".
  ["Ephemeral queues", (p) => /^\/api\/v1\/ephemeral(\/|$)/.test(p)],
  // Answered by the group router (`rsm/facade/groups`), in a cluster made of
  // sub-clusters; `404 no_catalog` in any other.
  ["Sub-clusters and moves", (p) => /^\/api\/v1\/cluster(\/|$)/.test(p)],
  ["Namespaces", (p) => /^\/api\/v1\/namespaces(\/|$)/.test(p)],
  ["Operator surfaces", (p) => p.startsWith("/api/v1/system")],
  ["Cluster (raft)", (p) => p.startsWith("/api/v1/raft/")],
  ["Reads by offset", (p) =>
    p === "/api/v1/fetch" || p === "/api/v1/fetch/offsets" || p === "/api/v1/partitions/changed" ||
    p === "/api/v1/feed"],
  // PLAN_PG_CONNECTORS.md — the connectors config surface (feature `pg`).
  // Without this entry the family lands in "Ungrouped".
  ["Connectors", (p) => p === "/api/v1/connectors" || p.startsWith("/api/v1/connectors/")],
  ["Dashboard identity (broker-direct)", (p) => p.startsWith("/auth/")],
];

function groupOf(path) {
  for (const [name, test] of GROUPS) if (test(path)) return name;
  return "Ungrouped";
}

// ---------------------------------------------------------------------------

function main() {
  const check = isCheck();
  const authText = repoRead(AUTH);

  assertFingerprint(
    "server/src/auth.rs :: route_access_level",
    fnBody(authText, "pub fn route_access_level"),
    ACCESS_FINGERPRINT,
  );

  // One row per method + path. A pair can be both a router route and an
  // adapter arm (`DELETE /api/v1/ephemeral/queue/:queue` is both): axum answers
  // the router route, the fallback never sees that request, and the adapter
  // arm is reached only through the embedded API. `brokerRoutes` lists the
  // router chain first, so the first occurrence is the one that answers.
  const seenPairs = new Set();
  const routes = brokerRoutes().filter((r) => {
    const key = `${r.method} ${r.path}`;
    if (seenPairs.has(key)) return false;
    seenPairs.add(key);
    return true;
  });
  if (routes.length < 40) {
    throw new Error(`only parsed ${routes.length} routes out of ${RAFT_ROUTER} and ${RAFT_ADAPTER}: the parser is broken`);
  }

  const { scoped, known } = tenantScopedHandlers();
  const adapterKnown = adapterHandlers();
  const ignoresCtx = adapterIgnoresCtx();
  const missing = routes
    .filter((r) => r.via !== "groups")
    .filter((r) => (r.via === "router" ? !known.has(r.handler) : !adapterKnown.has(r.handler)))
    .map((r) => r.handler);
  if (missing.length) {
    throw new Error(`handlers referenced by the router or the adapter but not found in server/src: ${[...new Set(missing)].join(", ")}`);
  }

  for (const r of routes) {
    r.level = accessLevel(r.method, r.path);
    const cellWide = r.path.startsWith("/api/v1/system/");
    r.tenant =
      !cellWide &&
      (r.via === "router" ? scoped.has(r.handler) : r.passesCtx && !ignoresCtx.has(r.handler));
    r.group = groupOf(r.path);
  }

  const byGroup = new Map();
  for (const r of routes) {
    if (!byGroup.has(r.group)) byGroup.set(r.group, []);
    byGroup.get(r.group).push(r);
  }

  const order = [...GROUPS.map(([n]) => n), "Ungrouped"];
  const lines = [];
  lines.push(
    `QueenMQ's broker serves **${routes.length} method + path pairs**. ` +
      `Every row below is read out of the router, the group router and the generic adapter behind it, and the ` +
      `authorization table at build time. \`any-role\` takes a token of any of the four roles, a write-only one too.`,
    "",
  );

  for (const group of order) {
    const rows = byGroup.get(group);
    if (!rows || rows.length === 0) continue;
    lines.push(`### ${group}`, "");
    lines.push("| Method | Path | Access level | Tenant-scoped |");
    lines.push("| --- | --- | --- | --- |");
    rows.sort((a, b) => a.path.localeCompare(b.path) || a.method.localeCompare(b.method));
    for (const r of rows) {
      lines.push(
        `| \`${r.method}\` | \`${cell(r.path)}\` | ${r.level} | ${r.tenant ? "yes" : "no"} |`,
      );
    }
    lines.push("");
  }

  const unscoped = routes.filter((r) => !r.tenant && r.path.startsWith("/api/v1/"));
  lines.push(
    `${routes.filter((r) => r.tenant).length} of these handlers resolve a tenant from the request; ` +
      `${unscoped.length} \`/api/v1/*\` routes do not and are therefore cell-wide reads or ` +
      `operator surfaces.`,
  );

  const res = emitPartial({
    name: "broker-routes",
    title: "broker route table",
    description: "Every HTTP route the broker registers, with its access level and whether it is tenant-scoped.",
    sources: [
      `${RAFT_ROUTER} (build_raft_router)`,
      `${RAFT_ADAPTER} (api_once)`,
      `${RAFT_ADAPTER_DYNAMIC} (api_dynamic)`,
      `${CLUSTER_ROUTES} (cluster_route)`,
      `${NAMESPACE_ROUTES} (namespaces_api)`,
      `${AUTH} (route_access_level)`,
      "server/src/handlers/*.rs (Tenant extension)",
    ],
    body: lines.join("\n"),
    check,
  });
  return res;
}

const result = main();
if (result.drifted) {
  console.error(`DRIFT: ${result.file} is behind its source`);
  process.exit(1);
}
console.log(`${result.drifted === false ? "ok" : "wrote"}  ${result.title}`);
