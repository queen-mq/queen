"""
Unit and local mock HTTP cluster tests for the ``"namespace"`` load-balancing
strategy (``queen/http/namespace_router.py``) and Admin namespace routes.

No broker required: multi-node tests spin up real local ``ThreadingHTTPServer``
instances on ephemeral ports and drive the real ``Queen`` / ``HttpClient`` over
TCP so headers, failover, abrupt disconnects, suspect backoff, and every SDK
request path are exercised end-to-end.
"""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import httpx
import pytest

from queen import (
    MAX_GROUPS,
    PID_GROUP_SHIFT,
    ROUTES_PATH,
    GroupRoute,
    NamespaceRouter,
    NamespaceRoutingConfig,
    Queen,
    RouteHint,
    RouteMap,
    RouteNode,
    group_of_lease,
    group_of_partition_id,
    namespace_of_kv,
    parse_route_map,
)
from queen.http.load_balancer import LoadBalancer
from queen.http.namespace_router import (
    GROUP_HEADER,
    GROUP_LEADER_HEADER,
    SUB_CLUSTER_HEADER,
    SUB_CLUSTER_LEADER_HEADER,
    feed_route,
    pop_route,
    push_route,
    transaction_route,
)


# ---------------------------------------------------------------------------
# Local multi-node mock HTTP cluster (mirrors Go's fakeCluster / httptest)
# ---------------------------------------------------------------------------


class FakeNode:
    def __init__(self, node_id: int, cluster: "FakeCluster") -> None:
        self.id = node_id
        self.cluster = cluster
        self.lock = threading.Lock()
        self.hits: List[Tuple[str, str, Optional[Any]]] = []
        self.answer: Optional[Callable[[BaseHTTPRequestHandler, bytes], None]] = None
        # Dead: it drops every request, the reads of the map too (they are in hits then).
        self.dead = False

        node = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                pass

            def _handle(self) -> None:
                self.close_connection = True
                length = int(self.headers.get("Content-Length", "0") or "0")
                raw = self.rfile.read(length) if length > 0 else b""
                path = urlsplit(self.path).path

                if node.dead:
                    with node.lock:
                        node.hits.append((self.command, path, None))
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return

                if self.command == "GET" and path == ROUTES_PATH:
                    cluster.record_route_read()
                    body_str = cluster.get_routes_body()
                    if body_str == "":
                        payload = b'{"error":"not found"}'
                        self.send_response(404)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(payload)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(payload)
                        return
                    payload = body_str.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(payload)
                    return

                parsed_body: Any = None
                if raw:
                    try:
                        parsed_body = json.loads(raw.decode("utf-8"))
                    except Exception:
                        parsed_body = raw

                with node.lock:
                    node.hits.append((self.command, path, parsed_body))
                    answer_fn = node.answer

                if answer_fn is not None:
                    answer_fn(self, raw)
                    return

                payload = _default_response_for(self.command, path, parsed_body)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(payload)

            do_GET = _handle
            do_POST = _handle
            do_PUT = _handle
            do_DELETE = _handle

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.addr = f"127.0.0.1:{self.port}"
        self.url = f"http://{self.addr}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def _default_response_for(method: str, path: str, body: Any) -> bytes:
    if method == "POST" and path == "/api/v1/kv":
        ops = (body or {}).get("operations") or []
        return json.dumps(
            {
                "results": [
                    {"index": i, "op": o.get("op"), "key": o.get("key"), "found": False, "applied": True, "version": 1}
                    for i, o in enumerate(ops)
                ]
            }
        ).encode("utf-8")
    if method == "POST" and path == "/api/v1/locks":
        ops = (body or {}).get("operations") or []
        out = []
        for i, o in enumerate(ops):
            kind = o.get("op")
            ns = f"queen-locks.{o['namespace']}" if o.get("namespace") else "queen-locks"
            if kind == "acquire":
                out.append(
                    {
                        "index": i,
                        "op": "acquire",
                        "name": o["name"],
                        "acquired": True,
                        "slot": 0,
                        "token": 10,
                        "owner": o.get("owner", ""),
                        "guard": {"op": "check", "ns": ns, "key": f"{o['name']}#0", "expect": 10, "required": True},
                    }
                )
            elif kind == "renew":
                out.append(
                    {
                        "index": i,
                        "op": "renew",
                        "name": o["name"],
                        "renewed": True,
                        "slot": o.get("slot", 0),
                        "token": 11,
                        "guard": {"op": "check", "ns": ns, "key": f"{o['name']}#0", "expect": 11, "required": True},
                    }
                )
            elif kind == "release":
                out.append({"index": i, "op": "release", "name": o["name"], "released": True, "slot": o.get("slot", 0)})
            else:
                out.append({"index": i, "op": "get", "name": o["name"], "held": False, "holders": []})
        return json.dumps({"results": out}).encode("utf-8")
    if method == "POST" and path == "/api/v1/timers":
        ops = (body or {}).get("operations") or []
        return json.dumps(
            {
                "results": [
                    {"ok": True, "status": "scheduled", "queue": o.get("queue"), "timerKey": o.get("timerKey")}
                    for o in ops
                ]
            }
        ).encode("utf-8")
    if method == "POST" and path == "/api/v1/transaction":
        return json.dumps({"transactionId": "tx-1", "success": True, "results": []}).encode("utf-8")
    if method == "POST" and path == "/api/v1/fetch":
        entries = (body or {}).get("entries") or []
        return json.dumps(
            {
                "entries": [
                    {
                        "queue": e["queue"],
                        "partition": e["partition"],
                        "records": [],
                        "highWatermark": 0,
                        "logStartOffset": 0,
                    }
                    for e in entries
                ]
            }
        ).encode("utf-8")
    if method == "POST" and path == "/api/v1/partitions/changed":
        entries = (body or {}).get("entries") or []
        return json.dumps(
            {
                "safeTime": "2026-12-21T00:00:00.000000Z",
                "entries": [{"queue": e["queue"], "partitions": [], "next": None} for e in entries],
            }
        ).encode("utf-8")
    if method == "POST" and path == "/api/v1/feed":
        return json.dumps(
            {"entries": [], "next": 1, "caughtUp": True, "resolvedTs": "2026-12-21T00:00:00.000000Z"}
        ).encode("utf-8")
    if method == "POST" and path == "/api/v1/push":
        items = (body or {}).get("items") or []
        return json.dumps(
            [{"status": "queued", "transactionId": it.get("transactionId", "t")} for it in items]
        ).encode("utf-8")
    if method == "GET" and path.startswith("/api/v1/pop"):
        return json.dumps({"messages": []}).encode("utf-8")
    return b"{}"


class FakeCluster:
    def __init__(self, *node_ids: int) -> None:
        self._lock = threading.Lock()
        self._routes = ""
        self.reads = 0
        self.nodes: Dict[int, FakeNode] = {nid: FakeNode(nid, self) for nid in node_ids}

    def close(self) -> None:
        for n in self.nodes.values():
            n.close()

    def addr(self, nid: int) -> str:
        return self.nodes[nid].addr

    def url(self, nid: int) -> str:
        return self.nodes[nid].url

    def record_route_read(self) -> None:
        with self._lock:
            self.reads += 1

    def get_routes_body(self) -> str:
        with self._lock:
            return self._routes

    def set_map(
        self,
        version: str,
        default_group: int,
        namespaces: Dict[str, int],
        queues: Dict[str, str],
        groups: List[Tuple[int, Optional[int], List[int]]],
        *,
        use_sub_cluster: bool = False,
    ) -> None:
        key = "subCluster" if use_sub_cluster else "group"
        payload = {
            "version": version,
            "namespaces": [{"namespace": n, key: g} for n, g in namespaces.items()],
            "queues": [{"queue": q, "namespace": n} for q, n in queues.items()],
            "groups": {"default": default_group, "tenantGroups": 1},
            "routes": [
                {
                    key: g,
                    "leader": leader,
                    "nodes": [{"id": m, "address": self.addr(m), "voter": True} for m in members],
                }
                for g, leader, members in groups
            ],
        }
        with self._lock:
            self._routes = json.dumps(payload)

    def billing_map(self, version: str = "v1", *, use_sub_cluster: bool = False) -> None:
        # Group 0: nodes 1 (leader), 2 (follower) [and 5 if present]
        # Group 1 (billing): nodes 3 (follower), 4 (leader) [and 6 if present]
        g0 = [nid for nid in (1, 2, 5) if nid in self.nodes]
        g1 = [nid for nid in (3, 4, 6) if nid in self.nodes]
        self.set_map(
            version,
            0,
            {"billing": 1},
            {"invoices": "billing"},
            [(0, 1, g0), (1, 4, g1)],
            use_sub_cluster=use_sub_cluster,
        )

    def set_answer(
        self,
        nid: int,
        fn: Optional[Callable[[BaseHTTPRequestHandler, bytes], None]],
    ) -> None:
        node = self.nodes[nid]
        with node.lock:
            node.answer = fn

    def answer_headers(
        self,
        nid: int,
        *,
        group: Optional[int] = None,
        leader: Optional[str] = None,
        use_sub_cluster_headers: bool = True,
        status: int = 200,
        body: bytes = b'[{"status":"queued","transactionId":"t"}]',
    ) -> None:
        def fn(h: BaseHTTPRequestHandler, _raw: bytes) -> None:
            h.send_response(status)
            h.send_header("Content-Type", "application/json")
            if group is not None:
                h.send_header(SUB_CLUSTER_HEADER if use_sub_cluster_headers else GROUP_HEADER, str(group))
            if leader is not None:
                h.send_header(
                    SUB_CLUSTER_LEADER_HEADER if use_sub_cluster_headers else GROUP_LEADER_HEADER,
                    leader,
                )
            h.send_header("Content-Length", str(len(body)))
            h.send_header("Connection", "close")
            h.end_headers()
            h.wfile.write(body)

        self.set_answer(nid, fn)

    def kill_connection(self, nid: int) -> None:
        def fn(h: BaseHTTPRequestHandler, _raw: bytes) -> None:
            h.close_connection = True
            try:
                h.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                h.connection.close()
            except OSError:
                pass

        self.set_answer(nid, fn)

    def took(self, nid: int) -> List[Tuple[str, str, Optional[Any]]]:
        node = self.nodes[nid]
        with node.lock:
            out = list(node.hits)
            node.hits.clear()
            return out

    def clear(self) -> None:
        for nid in self.nodes:
            self.took(nid)

    def who_took(self) -> Tuple[int, List[Tuple[str, str, Optional[Any]]]]:
        who = 0
        hits: List[Tuple[str, str, Optional[Any]]] = []
        for nid in sorted(self.nodes):
            h = self.took(nid)
            if h:
                if who != 0:
                    return 0, hits + h
                who = nid
                hits = h
        return who, hits


async def wait_for(cond: Callable[[], bool], timeout: float = 3.0, what: str = "condition") -> None:
    end = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > end:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.01)


def router_of(q: Queen) -> NamespaceRouter:
    lb = q._http_client.get_load_balancer()
    assert lb is not None and lb.namespace_router is not None
    return lb.namespace_router


async def reaches(q: Queen, queue: str, *urls: str) -> str:
    """Start ``q``'s router (it sleeps until an answer names a sub-cluster, which
    most of these nodes' answers do not) and wait until every one of ``urls``
    has answered it and gets the requests of ``queue``; without ``urls``, any node."""
    router_of(q).start()
    seen: List[str] = []

    def done() -> bool:
        routed = router_of(q).route(RouteHint(queue=queue))
        if routed is not None:
            seen.append(routed[0])
        return bool(seen) and set(urls) <= set(seen)

    await wait_for(done, what=f"{queue} routed to {urls or 'a node'}, saw {set(seen)}")
    return seen[-1]


# ---------------------------------------------------------------------------
# Pure unit tests: broker rules, lease-first precedence, 4096 groups, parsing
# ---------------------------------------------------------------------------


def test_group_of_partition_id_covers_4096_groups():
    assert PID_GROUP_SHIFT == 40
    assert MAX_GROUPS == 4096
    for pid in ("0", "1", "17", str((1 << 40) - 1), 0, 1, "x", "-1", "", True, False, str(1 << 64)):
        assert group_of_partition_id(pid) is None, f"pid={pid!r}"
    assert group_of_partition_id(str(1 << 40)) == 1
    assert group_of_partition_id(f"  {(2 << 40) + 99}  ") == 2
    assert group_of_partition_id(str((63 << 40) + 1)) == 63
    assert group_of_partition_id(str(64 << 40)) == 64
    assert group_of_partition_id(str((4095 << 40) + 12345)) == 4095
    assert group_of_partition_id((4095 << 40) + 1) == 4095
    assert group_of_partition_id(str(4096 << 40)) is None


def test_group_of_lease_covers_4_digit_tags_up_to_4095():
    assert group_of_lease("g1.abc") == 1
    assert group_of_lease("g12.x") == 12
    assert group_of_lease("g123.uuid-v7") == 123
    assert group_of_lease("g4095.0193b1c2-7f3a-7c11") == 4095
    for bad in (
        "abc",
        "g0.x",
        "g01.x",
        "g001.x",
        "g4096.x",
        "g10000.x",
        "g.x",
        "g1.",
        "gx.y",
        "G1.x",
        "g1",
        "",
        "1.x",
    ):
        assert group_of_lease(bad) is None, f"lease={bad!r}"


def test_namespace_of_kv_mirrors_broker():
    cases = {
        "billing": "billing",
        "sessions": "sessions",
        "queen-catalog": "",
        "queen-locks": "",
        "queen-cross": "",
        "queen-pg": "",
        "queen-feed": "",
        "queen-locks.billing": "billing",
        "queen-pg.billing": "billing",
        "queen-feed.billing": "billing",
        "queen-locks.": "queen-locks.",
        "queen-pg.": "queen-pg.",
        "queen-feed.": "queen-feed.",
    }
    for kv_ns, want in cases.items():
        assert namespace_of_kv(kv_ns) == want


def test_route_map_group_of_precedence_is_lease_first():
    m = RouteMap(
        version="v1",
        default_group=0,
        namespaces={"billing": 1, "analytics": 2},
        queues={"invoices": "billing"},
    )
    g1_pid = str((1 << 40) + 5)

    # 1. Lease takes precedence over partition_id and queue.
    assert m.group_of(RouteHint(lease_id="g2.l", partition_id=g1_pid, queue="invoices")) == 2
    # Critical Part 5 (1e88ed8c7): an UNTAGGED lease routes to default_group even
    # when partition_id carries another group's high bits (namespace moved back).
    assert m.group_of(RouteHint(lease_id="untagged-uuid", partition_id=g1_pid, queue="invoices")) == 0

    # 2. Partition id takes precedence over queue when lease_id is empty.
    assert m.group_of(RouteHint(partition_id=g1_pid, queue="orders")) == 1
    assert m.group_of(RouteHint(partition_id="17", queue="invoices")) == 0

    # 3. Queue lookup (name alone never implies namespace).
    assert m.group_of(RouteHint(queue="invoices")) == 1
    assert m.group_of(RouteHint(queue="billing.x")) == 0

    # 4. Namespace lookup.
    assert m.group_of(RouteHint(namespace="billing")) == 1
    assert m.group_of(RouteHint(namespace="analytics")) == 2
    assert m.group_of(RouteHint(namespace="shop")) == 0

    # 5. KV namespace lookup.
    assert m.group_of(RouteHint(kv_namespace="queen-locks.billing")) == 1
    assert m.group_of(RouteHint(kv_namespace="queen-pg.billing")) == 1
    assert m.group_of(RouteHint(kv_namespace="queen-feed.billing")) == 1
    assert m.group_of(RouteHint(kv_namespace="queen-feed")) == 0
    assert m.group_of(RouteHint(kv_namespace="queen-pg")) == 0

    # 6. Empty hint -> default_group (including non-zero default_group).
    assert m.group_of(RouteHint()) == 0
    m2 = RouteMap(version="v1", default_group=3, namespaces={"billing": 1})
    assert m2.group_of(RouteHint()) == 3
    assert m2.group_of(RouteHint(lease_id="untagged", partition_id=g1_pid)) == 3


def test_parse_route_map_validates_and_accepts_sub_cluster_alias():
    # Older broker response (no version / no routes) raises ValueError.
    for bad in (
        b'{"namespaces":[],"queues":[],"groups":{"default":0}}',
        b'{"version":"","routes":[]}',
        b'{"version":"v1","routes":null}',
        b"not json",
        b"[]",
    ):
        with pytest.raises(ValueError):
            parse_route_map(bad)

    # Accepts subCluster and prefers it over group (including subCluster=0).
    raw = json.dumps(
        {
            "version": "v9",
            "namespaces": [
                {"namespace": "billing", "subCluster": 2, "group": 99},
                {"namespace": "home", "subCluster": 0, "group": 5},
                {"namespace": "legacy", "group": 3},
            ],
            "queues": [{"queue": "invoices", "namespace": "billing"}],
            "groups": {"default": 0},
            "routes": [
                {"subCluster": 0, "group": 9, "leader": 1, "nodes": [{"id": 1, "address": "a:1", "voter": True}]},
                {"subCluster": 2, "leader": 4, "nodes": [{"id": 4, "address": "b:2", "voter": True}]},
                {"group": 3, "leader": None, "nodes": []},
            ],
        }
    )
    m = parse_route_map(raw)
    assert m.version == "v9"
    assert m.default_group == 0
    assert m.namespaces == {"billing": 2, "home": 0, "legacy": 3}
    assert m.queues == {"invoices": "billing"}
    assert set(m.groups.keys()) == {0, 2, 3}
    assert m.groups[0].leader == 1 and m.groups[0].has_leader
    assert m.groups[2].leader == 4 and m.groups[2].nodes == [RouteNode(id=4, address="b:2", voter=True)]
    assert m.groups[3].leader is None and not m.groups[3].has_leader


def test_config_defaults_are_sticky_followers_and_leader_only_forces_members_false():
    cfg = NamespaceRoutingConfig()
    assert cfg.members is True
    assert cfg.followers is True
    assert cfg.sticky is True
    assert cfg.leader_only is False
    assert cfg.refresh_millis == 60000
    assert cfg.min_refresh_gap_millis == 500

    leader_cfg = NamespaceRoutingConfig(leader_only=True)
    assert leader_cfg.members is False

    from_dict = NamespaceRoutingConfig.from_value(
        {"leaderOnly": True, "refreshMillis": 200, "minRefreshGapMillis": 25, "knownUrlsOnly": True}
    )
    assert from_dict.members is False
    assert from_dict.refresh_millis == 200
    assert from_dict.min_refresh_gap_millis == 25
    assert from_dict.known_urls_only is True


def test_router_constructed_outside_event_loop_does_not_crash():
    # Queen.__init__ is synchronous and may be called outside asyncio.run().
    q = Queen(url="http://127.0.0.1:6632", load_balancing_strategy="namespace")
    lb = q._http_client.get_load_balancer()
    assert lb is not None and lb.namespace_router is not None
    # Clean up without ever starting a task.
    asyncio.run(q.close())


def test_observe_case_insensitive_headers_prefer_sub_cluster_over_group():
    m = parse_route_map(
        {
            "version": "v1",
            "namespaces": [{"namespace": "billing", "group": 1}],
            "queues": [{"queue": "invoices", "namespace": "billing"}],
            "groups": {"default": 0},
            "routes": [
                {
                    "group": 1,
                    "leader": 4,
                    "nodes": [
                        {"id": 3, "address": "127.0.0.1:3003", "voter": True},
                        {"id": 4, "address": "127.0.0.1:3004", "voter": True},
                    ],
                }
            ],
        }
    )
    router = NamespaceRouter(["http://127.0.0.1:3003"], fetch=None, leader_only=True)
    router._state = router._derive(m)
    assert router.route(RouteHint(queue="invoices")) == ("http://127.0.0.1:3004", 1)

    # Case-insensitive X-Queen-Sub-Cluster / X-Queen-Sub-Cluster-Leader override legacy headers.
    router.observe(
        "http://127.0.0.1:3004",
        1,
        {
            "X-Queen-Sub-Cluster": "1",
            "X-Queen-Sub-Cluster-Leader": "3",
            "x-queen-group": "99",
            "x-queen-group-leader": "4",
        },
    )
    assert router.route(RouteHint(queue="invoices")) == ("http://127.0.0.1:3003", 1)
    assert router._pending_kick is True

    # Fallback to legacy x-queen-group / x-queen-group-leader when sub-cluster headers absent.
    router._pending_kick = False
    router.observe(
        "http://127.0.0.1:3003",
        1,
        {"X-Queen-Group": "1", "X-Queen-Group-Leader": "4"},
    )
    assert router.route(RouteHint(queue="invoices")) == ("http://127.0.0.1:3004", 1)
    assert router._pending_kick is True


def test_route_helpers_edge_cases():
    assert push_route([]) is None
    assert push_route([{"queue": "invoices"}]) == RouteHint(queue="invoices")
    assert pop_route("invoices", "billing") == RouteHint(queue="invoices")
    assert pop_route(None, "billing") == RouteHint(namespace="billing")
    assert pop_route(None, None) == RouteHint(namespace="")
    assert feed_route("billing", ["orders*"]) == RouteHint(namespace="billing")
    assert feed_route("", ["orders*", "invoices", "other"]) == RouteHint(queue="invoices")
    assert feed_route("", ["orders*", "q?"]) is None
    assert transaction_route([], ["g1.lease"], [], []) == RouteHint(lease_id="g1.lease")
    assert transaction_route([], [], [{"ns": "queen-feed.billing"}], []) == RouteHint(kv_namespace="queen-feed.billing")
    assert transaction_route([], [], [], [{"queue": "invoices"}]) == RouteHint(queue="invoices")


# ---------------------------------------------------------------------------
# End-to-end tests against a real local multi-node mock HTTP cluster
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_default_namespace_strategy_uses_sticky_followers_and_falls_back_through_members():
    # Group 0: leader=1, followers=2,5. Group 1 (billing): leader=4, followers=3,6.
    c = FakeCluster(1, 2, 3, 4, 5, 6)
    c.billing_map("v1", use_sub_cluster=True)
    # Omitting namespace_routing MUST default to sticky followers!
    q = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        health_retry_after_millis=600,
        retry_attempts=2,
        retry_delay_millis=1,
    )
    try:
        await reaches(q, "invoices")
        await reaches(q, "orders")
        c.clear()

        for _ in range(8):
            await q.queue("invoices").partition("p").push({"n": 1})
        who, hits = c.who_took()
        assert who in (3, 6), f"default must stick to ONE follower (3 or 6), got node {who} ({hits})"
        assert len(hits) == 8

        # Default group also sticks to one follower (2 or 5), never leader 1.
        c.clear()
        for _ in range(6):
            await q.queue("orders").partition("p").push({"n": 1})
        who0, hits0 = c.who_took()
        assert who0 in (2, 5), f"group 0 must stick to ONE follower (2 or 5), got node {who0}"
        assert len(hits0) == 6

        # Kill the chosen group-1 follower: request fails over to configured node 1,
        # and subsequent requests move to the OTHER follower of group 1!
        other_follower = 6 if who == 3 else 3
        c.kill_connection(who)
        c.clear()
        await q.queue("invoices").partition("p").push({"n": 2})
        assert len(c.took(1)) == 1, "failed routed push must fail over to configured node 1"
        await reaches(q, "invoices", c.url(other_follower))
        c.clear()
        await q.queue("invoices").partition("p").push({"n": 3})
        assert c.who_took()[0] == other_follower, "next request should route to remaining healthy follower"

        # Now kill the second follower too: all followers suspected -> falls back to
        # non-suspected member of group 1 (leader node 4)!
        c.kill_connection(other_follower)
        c.clear()
        await q.queue("invoices").partition("p").push({"n": 4})
        assert len(c.took(1)) == 1
        await reaches(q, "invoices", c.url(4))
        c.clear()
        await q.queue("invoices").partition("p").push({"n": 5})
        assert c.who_took()[0] == 4, "all followers suspected -> should fall back to group 1's leader (member)"

        # Now kill leader 4 too: all members suspected -> falls back to configured node 1!
        c.kill_connection(4)
        c.clear()
        await q.queue("invoices").partition("p").push({"n": 6})
        assert len(c.took(1)) == 1
        c.clear()
        await q.queue("invoices").partition("p").push({"n": 7})
        assert c.who_took()[0] == 1, "all members suspected -> should fall back to configured node 1"

        # Restore nodes and wait for suspect_millis (600ms) to expire -> returns to sticky follower!
        c.set_answer(who, None)
        c.set_answer(other_follower, None)
        c.set_answer(4, None)
        await asyncio.sleep(0.66)
        await reaches(q, "invoices", c.url(who))
        c.clear()
        await q.queue("invoices").partition("p").push({"n": 8})
        assert c.who_took()[0] == who
    finally:
        await q.close()
        c.close()


@pytest.mark.asyncio
async def test_leader_only_routes_all_sdk_call_sites_to_group_leader():
    c = FakeCluster(1, 2, 3, 4)
    c.billing_map("v1")
    # Single seed URL (node 2, follower of default group) discovers all 4 nodes.
    q = Queen(
        urls=[c.url(2)],
        load_balancing_strategy="namespace",
        namespace_routing=NamespaceRoutingConfig(leader_only=True, refresh_millis=60000),
        retry_attempts=2,
        retry_delay_millis=1,
    )
    try:
        await reaches(q, "invoices", c.url(4))
        await reaches(q, "orders", c.url(1))
        g1_pid = str((1 << 40) + 5)

        async def do_buffered_push() -> None:
            await q.queue("invoices").partition("p").buffer({"message_count": 1, "time_millis": 60000}).push({"n": 1})
            await q.flush_all_buffers()

        async def do_consume() -> None:
            sig = asyncio.Event()

            async def _stop_soon() -> None:
                await asyncio.sleep(0.03)
                sig.set()

            stopper = asyncio.create_task(_stop_soon())
            await q.queue("invoices").wait(False).consume(lambda _m: None, signal=sig)
            await stopper

        async def do_feed_ns() -> None:
            r = q.feed(namespace="billing")
            try:
                await r.probe()
            finally:
                await r.close()

        async def do_feed_queue() -> None:
            r = q.feed(queues=["invoices"])
            try:
                await r.probe()
            finally:
                await r.close()

        async def do_namespaced_lock() -> None:
            lk = q.lock("inv-job", ttl_seconds=30, namespace="billing", auto_renew=False)
            assert await lk.acquire() is True
            assert await lk.renew() is True
            assert await lk.release() is True

        async def do_guarded_tx() -> None:
            lk = q.lock("guard-job", ttl_seconds=30, namespace="billing", auto_renew=False)
            await lk.acquire()
            c.clear()
            await q.transaction().guard(lk).kv.put("billing", "k", 1, forever=True).commit()
            # Keep only the transaction hit for assertion, release after checking
            hits = c.took(4)
            assert any(p == "/api/v1/transaction" for _, p, _ in hits)
            await lk.release()
            # Re-record a hit on node 4 so the loop check passes cleanly
            await q.kv.get("billing", "k")

        cases = [
            ("direct push billing queue", lambda: q.queue("invoices").partition("p").push({"n": 1}), 4),
            ("direct push default queue", lambda: q.queue("orders").push({"n": 1}), 1),
            ("direct push queue named billing.x (not placed)", lambda: q.queue("billing.x").push({"n": 1}), 1),
            ("buffered push billing queue", do_buffered_push, 4),
            ("pop billing queue", lambda: q.queue("invoices").batch(1).wait(False).pop(), 4),
            ("discovery pop billing namespace", lambda: q.queue().namespace("billing").batch(1).wait(False).pop(), 4),
            ("consume billing queue", do_consume, 4),
            ("single ack group 1 lease+pid", lambda: q.ack({"transactionId": "t", "partitionId": g1_pid, "leaseId": "g1.l"}), 4),
            ("single ack untagged lease + g1 pid -> default group (lease-first!)", lambda: q.ack({"transactionId": "t", "partitionId": g1_pid, "leaseId": "untagged"}), 1),
            ("single ack default group", lambda: q.ack({"transactionId": "t", "partitionId": "17", "leaseId": "l"}), 1),
            ("batch ack group 1", lambda: q.ack([{"transactionId": "a", "partitionId": g1_pid, "leaseId": "g1.l"}, {"transactionId": "b", "partitionId": g1_pid, "leaseId": "g1.l"}]), 4),
            ("renew group 1 lease", lambda: q.renew("g1.lease"), 4),
            ("renew untagged lease", lambda: q.renew("lease"), 1),
            ("kv get billing", lambda: q.kv.get("billing", "k"), 4),
            ("kv batch queen-locks.billing", lambda: q.kv.batch([q.kv.op.get("queen-locks.billing", "k")]), 4),
            ("kv get queen-pg.billing", lambda: q.kv.get("queen-pg.billing", "ptr"), 4),
            ("kv get queen-feed.billing", lambda: q.kv.get("queen-feed.billing", "q1"), 4),
            ("kv get unplaced ns", lambda: q.kv.get("shop", "k"), 1),
            ("timers peek billing queue", lambda: q.timers.peek("invoices", "t1"), 4),
            ("timers list billing queue", lambda: q.timers.list("invoices"), 4),
            ("timers schedule billing queue", lambda: q.timers.schedule("invoices", "t1", {"a": 1}, delay_ms=1000), 4),
            ("timers cancel billing queue", lambda: q.timers.cancel("invoices", "t1"), 4),
            ("locks get_in billing", lambda: q.locks.get_in("billing", "invoice-run"), 4),
            ("locks get default", lambda: q.locks.get("daily-report"), 1),
            ("namespaced lock lifecycle", do_namespaced_lock, 4),
            ("feed probe namespace=billing", do_feed_ns, 4),
            ("feed probe literal queue=invoices", do_feed_queue, 4),
            ("offset fetch billing queue", lambda: q.queue("invoices").fetch(["p1"]), 4),
            ("changed_since billing queue", lambda: q.queue("invoices").changed_since(), 4),
            ("dlq query billing queue", lambda: q.queue("invoices").dlq().get(), 4),
            (
                "transaction ack+push in group 1",
                lambda: q.transaction()
                .ack({"transactionId": "t", "partitionId": g1_pid, "leaseId": "g1.l"})
                .queue("invoices")
                .push([{"data": {"n": 1}}])
                .commit(),
                4,
            ),
            (
                "transaction kv-only in billing",
                lambda: q.transaction().kv.put("queen-feed.billing", "q1", {"pos": 1}, forever=True).commit(),
                4,
            ),
            (
                "transaction timer-only in invoices",
                lambda: q.transaction().timer("invoices").key("k1").payload({"x": 1}).after_ms(1000).schedule().commit(),
                4,
            ),
            ("transaction guard(namespaced lock)", do_guarded_tx, 4),
        ]

        for label, call, want in cases:
            c.clear()
            await call()
            who, hits = c.who_took()
            assert who == want, f"{label}: reached node {who} ({hits}), want node {want}"

        # Admin.routes() parses the same map.
        m = await q.admin.routes()
        assert m.version == "v1"
        assert m.namespaces == {"billing": 1}
        assert m.queues == {"invoices": "billing"}
        assert m.groups[1].leader == 4 and len(m.groups[1].nodes) == 2
    finally:
        await q.close()
        c.close()


@pytest.mark.asyncio
async def test_members_followers_sticky_seed_and_known_urls_only_modes():
    c = FakeCluster(1, 2, 3, 4, 6)
    c.billing_map("v1")  # group 1: members=[3,4,6], leader=4, followers=[3,6]

    # 1. members=True, followers=False, sticky=False -> round-robin across all members (3, 4, 6)
    q_mem = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        namespace_routing={"refresh_millis": 60000, "members": True, "followers": False, "sticky": False},
    )
    try:
        await reaches(q_mem, "invoices", c.url(3), c.url(4), c.url(6))
        c.clear()
        for _ in range(9):
            await q_mem.queue("invoices").partition("p").push({"n": 1})
        assert (len(c.took(3)), len(c.took(4)), len(c.took(6))) == (3, 3, 3)
        assert len(c.took(1)) == 0 and len(c.took(2)) == 0
    finally:
        await q_mem.close()

    # 2. members=True, followers=True, sticky=False -> round-robin across followers only (3, 6)
    q_fol = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        namespace_routing={"refresh_millis": 60000, "members": True, "followers": True, "sticky": False},
    )
    try:
        await reaches(q_fol, "invoices", c.url(3), c.url(6))
        c.clear()
        for _ in range(6):
            await q_fol.queue("invoices").partition("p").push({"n": 1})
        assert (len(c.took(3)), len(c.took(6)), len(c.took(4))) == (3, 3, 0)
    finally:
        await q_fol.close()

    # 3. sticky=True with explicit seed selects deterministically
    q_s0 = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        namespace_routing={"refresh_millis": 60000, "members": True, "followers": True, "sticky": True, "seed": 0},
    )
    q_s1 = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        namespace_routing={"refresh_millis": 60000, "members": True, "followers": True, "sticky": True, "seed": 1},
    )
    try:
        await reaches(q_s0, "invoices", c.url(3))
        await reaches(q_s1, "invoices", c.url(6))
        c.clear()
        await q_s0.queue("invoices").push({"n": 1})
        assert c.who_took()[0] == 3
        await q_s1.queue("invoices").push({"n": 1})
        assert c.who_took()[0] == 6
    finally:
        await q_s0.close()
        await q_s1.close()

    # 4. known_urls_only=True ignores discovered nodes outside configured URLs
    q_known = Queen(
        urls=[c.url(1), c.url(3)],
        load_balancing_strategy="namespace",
        namespace_routing={"refresh_millis": 60000, "leader_only": True, "known_urls_only": True},
    )
    try:
        await reaches(q_known, "orders", c.url(1))
        c.clear()
        # Group 1's leader (node 4) is NOT in configured URLs -> falls back, never hits 4.
        await q_known.queue("invoices").push({"n": 1})
        assert len(c.took(4)) == 0
        # Default group's leader (node 1) IS configured -> routed to 1.
        c.clear()
        await q_known.queue("orders").push({"n": 1})
        assert c.who_took()[0] == 1
    finally:
        await q_known.close()
        c.close()


@pytest.mark.asyncio
async def test_header_observation_failover_group_mismatch_missing_leader_and_wrong_group():
    c = FakeCluster(1, 2, 3, 4)
    # Node 3 led before, so it has answered this client already.
    c.set_map("v0", 0, {"billing": 1}, {"invoices": "billing"}, [(0, 1, [1, 2]), (1, 3, [3, 4])])
    q = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        namespace_routing={"leader_only": True, "refresh_millis": 60000, "min_refresh_gap_millis": 1},
    )
    try:
        await reaches(q, "invoices", c.url(3))
        c.billing_map("v1")
        await router_of(q).refresh()
        await reaches(q, "invoices", c.url(4))
        reads = c.reads

        # 1. Failover header (x-queen-sub-cluster / x-queen-sub-cluster-leader) immediately follows node 3 + refreshes.
        c.answer_headers(4, group=1, leader="3", use_sub_cluster_headers=True)
        c.clear()
        await q.queue("invoices").push({"n": 1})
        assert c.who_took()[0] == 4
        await q.queue("invoices").push({"n": 2})
        assert c.who_took()[0] == 3
        await wait_for(lambda: c.reads > reads, what="refresh after leader failover")

        # 2. Matching headers do NOT trigger extra refreshes.
        c.answer_headers(4, group=1, leader="4", use_sub_cluster_headers=False)
        await wait_for(lambda: router_of(q).route(RouteHint(queue="invoices")) == (c.url(4), 1))
        await asyncio.sleep(0.03)
        settled = c.reads
        for _ in range(4):
            await q.queue("invoices").push({"n": 3})
        await asyncio.sleep(0.05)
        assert c.reads == settled, "matching headers must not re-read the map"

        # 3. Missing leader header triggers refresh.
        c.answer_headers(4, group=1, leader=None, use_sub_cluster_headers=False)
        await q.queue("invoices").push({"n": 4})
        await wait_for(lambda: c.reads > settled, what="refresh on missing leader header")

        # 4. Mismatched group header triggers refresh and adopts new map.
        reads2 = c.reads
        c.answer_headers(4, group=0, leader="1", use_sub_cluster_headers=True)
        c.set_map("v2", 0, {"billing": 1}, {}, [(0, 1, [1, 2]), (1, 4, [3, 4])])
        await q.queue("invoices").push({"n": 5})
        await wait_for(lambda: c.reads > reads2 and router_of(q).map.version == "v2", what="v2 after group mismatch")
        c.clear()
        await q.queue("invoices").push({"n": 6})
        assert c.who_took()[0] == 1

        # 5. wrong_group 4xx refusal triggers map refresh without retrying/failing over.
        c.billing_map("v3")
        await router_of(q).refresh()
        reads3 = c.reads
        c.answer_headers(
            4,
            status=400,
            body=b'{"error":"wrong_group: not in this raft group; group=0 placed=0","code":"wrong_group"}',
        )
        c.clear()
        with pytest.raises(httpx.HTTPStatusError) as exc:
            await q.queue("invoices").push({"n": 7})
        assert exc.value.response.status_code == 400
        assert getattr(exc.value, "code", None) == "wrong_group"
        assert c.who_took()[0] == 4, "4xx wrong_group must not fail over to another node"
        await wait_for(lambda: c.reads > reads3, what="refresh after wrong_group")
    finally:
        await q.close()
        c.close()


@pytest.mark.asyncio
async def test_periodic_refresh_and_fallback_on_older_broker():
    # Periodic refresh picks up a new leader without any client requests.
    c = FakeCluster(1, 2, 3, 4)
    c.billing_map("v1")
    q = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        namespace_routing={"leader_only": True, "refresh_millis": 30},
    )
    try:
        await reaches(q, "invoices", c.url(4))
        c.set_map("v2", 0, {"billing": 1}, {"invoices": "billing"}, [(0, 1, [1, 2]), (1, 3, [3, 4])])
        await wait_for(lambda: router_of(q).map.version == "v2", what="periodic v2 refresh")
        await reaches(q, "invoices", c.url(3))
        c.clear()
        await q.queue("invoices").push({"n": 1})
        assert c.who_took()[0] == 3
    finally:
        await q.close()
        c.close()

    # Older broker (404 on GET /api/v1/namespaces): the configured URLs, as with "affinity".
    old = FakeCluster(1, 2)
    q_old = Queen(
        urls=[old.url(1), old.url(2)],
        load_balancing_strategy="namespace",
        namespace_routing={"refresh_millis": 60000},
    )
    try:
        router_of(q_old).start()
        await wait_for(lambda: old.reads > 0, what="initial route attempt on old broker")
        assert router_of(q_old).map is None
        old.clear()
        by_namespace = LoadBalancer([old.url(1), old.url(2)], "namespace")
        by_affinity = LoadBalancer([old.url(1), old.url(2)], "affinity")
        used = set()
        for i in range(50):
            used.add(by_namespace.get_next_url(f"q{i}:*:g"))
            assert by_namespace.get_next_url(f"q{i}:*:g") == by_affinity.get_next_url(f"q{i}:*:g")
        assert len(used) == 2, "the keys spread over both nodes"
        # The client itself: every pop of one queue goes to the node its key names.
        for _ in range(6):
            await q_old.queue("invoices").batch(1).wait(False).pop()
        assert sorted([len(old.took(1)), len(old.took(2))]) == [0, 6]
    finally:
        await q_old.close()
        old.close()


@pytest.mark.asyncio
async def test_no_failover_retry_for_non_idempotent_kv_and_lock_ops():
    c = FakeCluster(1, 2, 3, 4)
    c.billing_map("v1")
    # Make node 4 return 503 so any failover would visibly hit node 1!
    c.answer_headers(4, status=503, body=b'{"error":"unavailable"}')
    q = Queen(
        urls=[c.url(1)],
        load_balancing_strategy="namespace",
        namespace_routing={"leader_only": True, "refresh_millis": 60000, "suspect_millis": 1},
        retry_attempts=3,
        retry_delay_millis=1,
        enable_failover=True,
    )
    try:
        async def on_node_4() -> None:
            await asyncio.sleep(0.01)
            await reaches(q, "invoices", c.url(4))

        # Non-idempotent KV ops: MUST NOT fail over to node 1 on 503.
        for call in (
            lambda: q.kv.put_if_absent("billing", "k", 1, forever=True),
            lambda: q.kv.incr("billing", "cnt", delta=1, forever=True),
            lambda: q.kv.delete("billing", "k"),
            lambda: q.kv.put("billing", "k", 1, forever=True, expect=1),
        ):
            await on_node_4()
            c.clear()
            with pytest.raises(Exception):
                await call()
            assert len(c.took(4)) == 1
            assert len(c.took(1)) == 0, "non-idempotent KV op must not fail over"

        # Non-idempotent lock ops (release, renew, owner-less acquire): MUST NOT fail over.
        for call in (
            lambda: q.locks.release("inv", token=5, namespace="billing"),
            lambda: q.locks.renew("inv", token=5, ttl_seconds=10, namespace="billing"),
            lambda: q.locks.acquire("inv", ttl_seconds=10, namespace="billing"),
        ):
            await on_node_4()
            c.clear()
            with pytest.raises(Exception):
                await call()
            assert len(c.took(4)) == 1
            assert len(c.took(1)) == 0, "non-idempotent lock op must not fail over"

        # Idempotent ops (kv.get, kv.put without expect, locks.get, locks.acquire WITH owner) DO fail over!
        for call in (
            lambda: q.kv.get("billing", "k"),
            lambda: q.kv.put("billing", "k", 1, forever=True),
            lambda: q.locks.get_in("billing", "inv"),
            lambda: q.locks.acquire("inv", ttl_seconds=10, owner="w1", namespace="billing"),
        ):
            await on_node_4()
            c.clear()
            await call()
            assert len(c.took(4)) == 1
            assert len(c.took(1)) == 1, "idempotent op should fail over to configured node 1"
    finally:
        await q.close()
        c.close()


@pytest.mark.asyncio
async def test_admin_namespace_methods_wire_contract():
    c = FakeCluster(1)
    c.billing_map("v42", use_sub_cluster=True)

    captured: List[Tuple[str, str, Any]] = []

    def handler(h: BaseHTTPRequestHandler, raw: bytes) -> None:
        body = json.loads(raw.decode("utf-8")) if raw else None
        captured.append((h.command, h.path, body))
        if h.command == "PUT" and h.path == "/api/v1/namespaces/billing":
            resp = json.dumps({"namespace": "billing", "group": 1, "declared": True}).encode()
        elif h.command == "GET" and h.path == "/api/v1/namespaces/billing":
            resp = json.dumps({"namespace": "billing", "group": 1, "subCluster": 1, "declared": True}).encode()
        elif h.command == "PUT" and h.path == "/api/v1/namespaces/billing/aliases":
            resp = json.dumps({"namespace": "billing", "aliases": body}).encode()
        else:
            resp = b"{}"
        h.send_response(200)
        h.send_header("Content-Type", "application/json")
        h.send_header("Content-Length", str(len(resp)))
        h.end_headers()
        h.wfile.write(resp)

    c.set_answer(1, handler)
    q = Queen(url=c.url(1))
    try:
        placed = await q.admin.place_namespace("billing", 1)
        assert placed == {"namespace": "billing", "group": 1, "declared": True}

        got = await q.admin.get_namespace("billing")
        assert got["declared"] is True and got["group"] == 1

        aliases = await q.admin.set_namespace_aliases("billing", kv=["sessions"], locks=["daily-report"])
        assert aliases["aliases"] == {"kv": ["sessions"], "locks": ["daily-report"]}

        rmap = await q.admin.routes()
        assert isinstance(rmap, RouteMap)
        assert rmap.version == "v42"
        assert rmap.namespaces == {"billing": 1}

        assert captured == [
            ("PUT", "/api/v1/namespaces/billing", {"group": 1}),
            ("GET", "/api/v1/namespaces/billing", None),
            ("PUT", "/api/v1/namespaces/billing/aliases", {"kv": ["sessions"], "locks": ["daily-report"]}),
        ]
    finally:
        await q.close()
        c.close()


# ---------------------------------------------------------------------------
# As the default strategy: nodes this client cannot reach, clusters without
# sub-clusters
# ---------------------------------------------------------------------------


def map_naming(version: str, *addresses: str) -> str:
    """A map whose one group, the default, has its nodes at these addresses; the first one leads."""
    nodes = [{"id": i + 1, "address": a, "voter": True} for i, a in enumerate(addresses)]
    return json.dumps(
        {
            "version": version,
            "namespaces": [],
            "queues": [],
            "groups": {"default": 0},
            "routes": [{"group": 0, "leader": 1, "nodes": nodes}],
        }
    )


@pytest.mark.asyncio
async def test_a_request_never_waits_for_an_address_that_does_not_answer():
    c = FakeCluster(1)
    # They accept connections and never answer: a request there waits for its timeout.
    silent = [socket.create_server(("127.0.0.1", 0)) for _ in range(2)]
    c._routes = map_naming("v1", *(f"127.0.0.1:{s.getsockname()[1]}" for s in silent))
    q = Queen(url=c.url(1), load_balancing_strategy="namespace", namespace_routing={"suspect_millis": 20})
    try:
        router_of(q).start()
        await wait_for(lambda: router_of(q).map is not None)
        c.clear()
        for i in range(20):
            start = time.monotonic()
            await asyncio.wait_for(q.queue("invoices").push({"n": i}), timeout=2)
            assert time.monotonic() - start < 1, f"push {i} waited"
            await asyncio.sleep(0.005)
        assert len(c.took(1)) == 20, "the configured node took them all"
        for s in silent:
            s.setblocking(False)
        tried = 0
        for s in silent:
            try:
                s.accept()[0].close()
                tried += 1
            except BlockingIOError:
                pass
        assert tried > 0, "the addresses were tried, in the background"
    finally:
        await q.close()
        c.close()
        for s in silent:
            s.close()


@pytest.mark.asyncio
async def test_another_cluster_at_an_address_of_the_map_gets_no_request():
    mine, other = FakeCluster(1), FakeCluster(9)
    mine._routes = map_naming("mine", other.addr(9))
    other._routes = map_naming("other", other.addr(9))
    q = Queen(url=mine.url(1), load_balancing_strategy="namespace", namespace_routing={"suspect_millis": 10})
    try:
        router_of(q).start()
        await wait_for(lambda: router_of(q).map is not None)
        for i in range(10):
            await q.queue("invoices").push({"n": i})
            await asyncio.sleep(0.01)
        assert other.reads > 0, "it was asked for its map"
        assert other.took(9) == [], "and got no request"
        assert len(mine.took(1)) == 10
    finally:
        await q.close()
        mine.close()
        other.close()


@pytest.mark.asyncio
async def test_a_node_that_failed_is_asked_before_it_gets_a_request():
    c = FakeCluster(1, 2)
    c._routes = map_naming("v1", c.addr(2))
    q = Queen(
        url=c.url(1),
        load_balancing_strategy="namespace",
        namespace_routing={"suspect_millis": 10, "min_refresh_gap_millis": 60000},
        retry_delay_millis=1,
    )
    try:
        await reaches(q, "invoices", c.url(2))
        c.clear()
        c.nodes[2].dead = True
        for i in range(10):
            await q.queue("invoices").push({"n": i})
            await asyncio.sleep(0.015)
        paths = [path for _, path, _ in c.took(2)]
        assert paths.count("/api/v1/push") == 1, "only the request that found it dead"
        assert 0 < paths.count(ROUTES_PATH) < 10, "and the router's questions, less and less often"
        assert len(c.took(1)) == 10
    finally:
        await q.close()
        c.close()


@pytest.mark.asyncio
async def test_the_default_sends_nothing_of_its_own_until_an_answer_names_a_sub_cluster():
    c = FakeCluster(1, 2)
    c._routes = map_naming("v1", c.addr(2))
    q = Queen(url=c.url(1))
    try:
        for i in range(3):
            await q.queue("invoices").push({"n": i})
        await asyncio.sleep(0.05)
        assert c.reads == 0, "no read of the map"
        assert len(c.took(1)) == 3

        c.answer_headers(1, group=0, leader="1")
        await q.queue("invoices").push({"n": 4})
        await wait_for(lambda: router_of(q).route(RouteHint(queue="invoices")) == (c.url(2), 0), what="node 2")
        c.clear()
        await q.queue("invoices").push({"n": 5})
        assert c.who_took()[0] == 2
    finally:
        await q.close()
        c.close()


@pytest.mark.asyncio
async def test_a_single_configured_node_gets_the_attempts_it_always_had():
    c = FakeCluster(1)
    calls = 0

    def third_time_lucky(h: BaseHTTPRequestHandler, _raw: bytes) -> None:
        nonlocal calls
        calls += 1
        body = b'{"error":"no leader"}' if calls < 3 else b'[{"status":"queued","transactionId":"t"}]'
        h.send_response(503 if calls < 3 else 200)
        h.send_header("Content-Type", "application/json")
        h.send_header("Content-Length", str(len(body)))
        h.end_headers()
        h.wfile.write(body)

    try:
        # The last one: the node is also the one the map routes to.
        for config, routed in (({}, False), ({"load_balancing_strategy": "affinity"}, False), ({}, True)):
            q = Queen(url=c.url(1), retry_delay_millis=5, **config)
            try:
                if routed:
                    c._routes = map_naming("v1", c.addr(1))
                    await reaches(q, "invoices", c.url(1))
                calls = 0
                c.set_answer(1, third_time_lucky)
                await q.queue("invoices").push({"n": 1})
                assert calls == 3, f"{config}, routed={routed}"
            finally:
                await q.close()
    finally:
        c.close()
