"""
Unit tests for namespace-scoped FeedReader (``POST /api/v1/feed``),
``position_namespace_of``, namespace validation, ``query_queue_name``,
``FeedRunner`` (position / ``#layout`` / ``#about`` / snapshots / locks in
``queen-feed.<ns>`` & ``queen-locks.<ns>``), and ``Stream.view(..., namespace=...)``.
"""

from __future__ import annotations

import hashlib
import json

import pytest

from queen.feed.feed import FeedReader
from queen.http.namespace_router import RouteHint
from queen.streams import POSITION_NAMESPACE, Stream, position_namespace_of, query_queue_name
from queen.streams.runtime.feed.query import require_namespace
from queen.streams.runtime.feed.state import shard_of

from .fake_broker import FakeBroker, Refused, fake_queen, fast, quiet, until


class _CaptureHttp:
    def __init__(self, answer=None):
        self.calls = []
        self._answer = answer or {
            "entries": [],
            "next": 1,
            "caughtUp": True,
            "resolvedTs": "2026-12-21T00:00:00.000000Z",
        }

    async def post(self, path, body=None, timeout=None, *args, **kwargs):
        self.calls.append({"path": path, "body": json.loads(json.dumps(body)), "kwargs": dict(kwargs)})
        return self._answer

    async def close(self):
        pass


# ---------------------------------------------------------------------------
# FeedReader namespace wire & route hint
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_feed_reader_includes_namespace_only_when_non_empty_and_sets_route():
    http = _CaptureHttp()
    scoped = FeedReader(http, lambda _u: http, "http", queues=["orders*"], namespace="billing", from_="earliest")
    assert scoped.namespace == "billing"
    await scoped.probe()
    await scoped.read(wait_millis=0)

    assert http.calls[0]["body"] == {
        "from": "now",
        "maxWaitMs": 0,
        "maxRecords": 1,
        "namespace": "billing",
        "queues": ["orders*"],
    }
    assert http.calls[0]["kwargs"].get("route") == RouteHint(namespace="billing")
    assert http.calls[1]["body"]["namespace"] == "billing"
    assert http.calls[1]["body"]["queues"] == ["orders*"]
    assert http.calls[1]["kwargs"].get("route") == RouteHint(namespace="billing")

    # Without namespace (or empty string), "namespace" is NOT sent in read() or probe().
    http2 = _CaptureHttp()
    plain = FeedReader(http2, lambda _u: http2, "http", queues=["orders*", "invoices"], namespace="", from_="earliest")
    assert plain.namespace == ""
    await plain.probe()
    await plain.read(wait_millis=0)

    assert "namespace" not in http2.calls[0]["body"]
    assert "namespace" not in http2.calls[1]["body"]
    # Route falls back to first literal non-glob queue ("invoices").
    assert http2.calls[0]["kwargs"].get("route") == RouteHint(queue="invoices")
    assert http2.calls[1]["kwargs"].get("route") == RouteHint(queue="invoices")

    # All-glob queues and no namespace -> no route kwarg.
    http3 = _CaptureHttp()
    globs = FeedReader(http3, lambda _u: http3, "http", queues=["orders*", "q?"])
    await globs.probe()
    assert "route" not in http3.calls[0]["kwargs"]


@pytest.mark.asyncio
async def test_probe_asks_about_the_queues_the_reader_reads():
    async def probed(**options):
        http = _CaptureHttp()
        await FeedReader(http, lambda _u: http, "http", **options).probe()
        return http.calls[0]["body"]

    nothing = {"from": "now", "maxWaitMs": 0, "maxRecords": 1}
    assert await probed(queues=["orders", "inv*"]) == {**nothing, "queues": ["orders", "inv*"]}
    assert await probed(queues=["invoices"], namespace="billing") == {
        **nothing,
        "queues": ["invoices"],
        "namespace": "billing",
    }
    # A namespace alone: its queues live together, and the call says which.
    assert await probed(namespace="billing") == {**nothing, "namespace": "billing"}
    # Neither: every queue, by a pattern.
    assert await probed() == {**nothing, "queues": ["*"]}


@pytest.mark.asyncio
async def test_run_fails_at_its_start_when_the_queues_live_in_two_sub_clusters():
    b = FakeBroker()
    q = fake_queen(b)
    b.push({"queue": "orders", "partition": "c1", "data": {"n": 1}})

    # As the broker: refused when a pattern, or no queue at all, selects one
    # that lives elsewhere. A call that asks for a position alone is not.
    async def refuse(path, body):
        if path != "/api/v1/feed" or body.get("namespace"):
            return
        queues = body.get("queues")
        if queues is None and body["from"] == "now" and body["maxWaitMs"] == 0:
            return
        if queues is None or any(c in name for name in queues for c in "*?"):
            err = Refused("queue invoices of namespace billing lives in another sub-cluster", 400)
            err.code = "cross_namespace"
            raise err

    q.http.post_hook = refuse

    async def started(**source):
        stream = Stream.from_feed(q, from_="earliest", **source).to(q.queue("out"))
        return await stream.run(query_id="q1", **quiet(**fast()))

    for source in ({}, {"queues": ["inv*"]}, {"queues": ["orders", "inv*"]}):
        runner = None
        try:
            with pytest.raises(Refused) as refused:
                runner = await started(**source)
        finally:
            if runner is not None:
                await runner.stop()
        assert (refused.value.status, refused.value.code) == (400, "cross_namespace")
    # It stopped before it took a lock or wrote anything.
    assert b.locks == {} and b.txns == []

    runner = await started(queues=["orders"])
    try:
        await until(lambda: len(b.messages("out")) == 1, 3000, "a stream over one sub-cluster")
    finally:
        await runner.stop()


# ---------------------------------------------------------------------------
# position_namespace_of, validation, query_queue_name
# ---------------------------------------------------------------------------


def test_position_namespace_of_and_validation():
    assert POSITION_NAMESPACE == "queen-feed"
    assert position_namespace_of() == "queen-feed"
    assert position_namespace_of("") == "queen-feed"
    assert position_namespace_of(None) == "queen-feed"
    assert position_namespace_of("billing") == "queen-feed.billing"

    for ok in ("", None, "billing", "a", "0", "shop.eu-1", "x_y", "a" * 52):
        assert require_namespace(ok) == (ok or "")

    for bad in (
        "a" * 53,
        "Billing",
        "-a",
        ".a",
        "_a",
        "a b",
        "a/b",
        "a\n",
        "queen-",
        "queen-feed",
        "queen-locks",
        "queen-x",
        123,
    ):
        with pytest.raises(ValueError, match="namespace"):
            require_namespace(bad)


def test_query_queue_name_hashes_position_namespace_and_query_id():
    def expected(ns: str, qid: str, idx: int) -> str:
        pos_ns = f"queen-feed.{ns}" if ns else "queen-feed"
        h = hashlib.sha256(f"{pos_ns}\n{qid}".encode("utf-8")).hexdigest()[:16]
        return f"queen-feed-q.{h}.{idx}"

    assert query_queue_name("reply-time", 0) == expected("", "reply-time", 0)
    assert query_queue_name("reply-time", 0, "") == expected("", "reply-time", 0)
    assert query_queue_name("reply-time", 2, "billing") == expected("billing", "reply-time", 2)
    assert query_queue_name("reply-time", 0, "billing") != query_queue_name("reply-time", 0, "")
    assert query_queue_name("reply-time", 0, "billing") != query_queue_name("reply-time", 0, "other")


# ---------------------------------------------------------------------------
# FeedRunner & Stream.view in a named namespace
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_feed_runner_rejects_mismatched_and_invalid_namespaces():
    b = FakeBroker()
    q = fake_queen(b, ephemeral=True)

    s_mismatch = Stream.from_feed(q, queues=["orders"], namespace="billing").to(q.queue("orders-out"))
    with pytest.raises(ValueError, match="disagree"):
        await s_mismatch.run(query_id="q-mismatch", namespace="other")

    s_reserved = Stream.from_feed(q, queues=["orders"], namespace="queen-feed").to(q.queue("orders-out"))
    with pytest.raises(ValueError, match="queen-"):
        await s_reserved.run(query_id="q-bad")

    s_invalid = Stream.from_feed(q, queues=["orders"]).to(q.queue("orders-out"))
    with pytest.raises(ValueError, match="namespace"):
        await s_invalid.run(query_id="q-bad2", namespace="Upper")

    with pytest.raises(ValueError, match="queen-"):
        Stream.view(q, "q1", namespace="queen-locks")


@pytest.mark.asyncio
async def test_feed_runner_and_view_in_named_namespace_isolate_kv_locks_and_reads():
    b = FakeBroker()
    q = fake_queen(b, "billing", ephemeral=True)

    stream = (
        Stream.from_feed(q, queues=["orders"], namespace="billing", from_="earliest")
        .map(lambda m: m["data"])
        .to(q.queue("orders-out"))
    )
    runner = await stream.run(query_id="billing-stream", **fast(now=lambda: b.now_ms))
    assert runner.namespace == "billing"

    b.push({"queue": "orders", "partition": "p1", "data": {"v": 1}})
    b.push({"queue": "orders", "partition": "p1", "data": {"v": 2}})
    await until(lambda: len(b.messages("orders-out")) == 2, 5000, "two outputs pushed")

    # Live view scoped to "billing" queries the isolated query queue.
    view = Stream.view(q, "billing-stream", namespace="billing", timeout_millis=2000)
    assert view.namespace == "billing"
    status = await view.status()
    assert len(status) == 1 and status[0]["role"] == "active"

    # Active runner lock lives in queen-locks.billing, NEVER bare queen-locks.
    assert b.lock_in("billing", "queen-feed/billing-stream") is not None
    assert b.lock_in("", "queen-feed/billing-stream") is None

    await runner.stop()

    # Position and #about live in queen-feed.billing; bare queen-feed stays empty.
    pos = b.kv_value("queen-feed.billing", "billing-stream")
    assert pos is not None and pos["queryId"] == "billing-stream"
    about = b.kv_value("queen-feed.billing", "billing-stream#about")
    assert about is not None and about.get("namespace") == "billing"
    assert b.kv_keys("queen-feed", "") == []

    # Every feed read (including probe) carried namespace="billing".
    assert b.feed_reads and all(r.get("namespace") == "billing" for r in b.feed_reads)

    # Every transaction guard checked queen-locks.billing, every #layout check
    # checked queen-feed.billing, and NO KV op touched bare queen-feed / queen-locks.
    saw_guard = False
    saw_layout = False
    for tx in b.txns:
        for op in tx["kv"]:
            ns = op.get("ns")
            assert ns not in ("queen-feed", "queen-locks"), f"unexpected bare KV ns in tx: {op}"
            if op["op"] == "check" and op["key"] == "queen-feed/billing-stream":
                assert ns == "queen-locks.billing"
                saw_guard = True
            if op["op"] == "check" and op["key"] == "billing-stream#layout":
                assert ns == "queen-feed.billing"
                saw_layout = True
    assert saw_guard and saw_layout


@pytest.mark.asyncio
async def test_sharded_stateful_feed_runner_with_run_namespace_uses_prefixed_layout_snapshots_and_view():
    b = FakeBroker()
    q = fake_queen(b, "analytics", ephemeral=True)

    stream = (
        Stream.from_feed(q, queues=["events"], from_="earliest")
        .window_tumbling(seconds=60)
        .reduce(lambda acc, v: acc + v["n"], 0)
        .name("totals")
        .to(q.queue("totals-out"))
    )
    # Namespace passed on run() (and omitted on from_feed) also scopes everything.
    group = await stream.run(
        query_id="sharded-ns",
        namespace="analytics",
        shards=2,
        snapshot_every_millis=0,
        **fast(now=lambda: b.now_ms, serve_wait_millis=100),
    )

    p0 = next(f"p-{i}" for i in range(50) if shard_of(f"p-{i}", 2) == 0)
    p1 = next(f"p-{i}" for i in range(50) if shard_of(f"p-{i}", 2) == 1)
    b.push({"queue": "events", "partition": p0, "data": {"n": 3}})
    b.push({"queue": "events", "partition": p1, "data": {"n": 7}})
    await until(
        lambda: all(m["entriesRead"] >= 1 and m["stateKeys"] >= 1 for m in group.metrics()["perShard"]),
        5000,
        "both shards read and updated state",
    )

    # View reads #layout from queen-feed.analytics (2 shards!) without explicit shards=.
    view = Stream.view(q, "sharded-ns", namespace="analytics", timeout_millis=2000)
    statuses = await view.status()
    assert len(statuses) == 2
    listed = await view.list("totals")
    assert listed["answered"] == 2
    assert len(listed["items"]) == 2
    got = await view.get("totals", p0)
    assert got["found"] is True and got["shard"] == 0
    assert got["value"]["windows"][0]["value"] == 3
    got1 = await view.get("totals", p1)
    assert got1["found"] is True and got1["shard"] == 1
    assert got1["value"]["windows"][0]["value"] == 7

    # Shard locks live under queen-locks.analytics.
    assert b.lock_in("analytics", "queen-feed/sharded-ns/shard-0-of-2") is not None
    assert b.lock_in("analytics", "queen-feed/sharded-ns/shard-1-of-2") is not None
    assert b.lock_in("", "queen-feed/sharded-ns/shard-0-of-2") is None

    await group.stop()

    # #layout, shard positions, #about, and snapshot chunks are ALL under queen-feed.analytics.
    analytics_keys = b.kv_keys("queen-feed.analytics", "")
    assert "sharded-ns#layout" in analytics_keys
    assert "sharded-ns#about" in analytics_keys
    assert "sharded-ns#shard0of2" in analytics_keys
    assert "sharded-ns#shard1of2" in analytics_keys
    assert any("#snap#" in k for k in analytics_keys), f"expected snapshot chunks in {analytics_keys}"
    assert b.kv_keys("queen-feed", "") == []
    assert b.kv_value("queen-feed.analytics", "sharded-ns#about")["namespace"] == "analytics"
