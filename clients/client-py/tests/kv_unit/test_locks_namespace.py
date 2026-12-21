"""
Wire tests for namespace-scoped locks (``queen-locks.<ns>``), ``LOCK_NAMESPACE``,
``lock_kv_namespace``, ``LockOp``, ``Locks.get_in``, and ``Lock.namespace``.
"""

from __future__ import annotations

import pytest

from queen import LOCK_NAMESPACE, LockOp, Queen, lock_kv_namespace

from .plan_server import PlanServer


def _guard(ns: str, name: str, token: int, slot: int = 0):
    return {"op": "check", "ns": ns, "key": f"{name}#{slot}", "expect": token, "required": True}


def _results(element):
    return {"status": 200, "json": {"results": [element]}}


def _make(*plan, default=None):
    server = PlanServer(*plan, default=default)
    client = Queen(url="http://plan.local", transport=server, retry_attempts=1)
    return client, server


def test_lock_kv_namespace_constants_and_helper():
    assert LOCK_NAMESPACE == "queen-locks"
    assert lock_kv_namespace() == "queen-locks"
    assert lock_kv_namespace("") == "queen-locks"
    assert lock_kv_namespace(None) == "queen-locks"
    assert lock_kv_namespace("billing") == "queen-locks.billing"


def test_lock_op_omits_empty_namespace_and_supports_with_namespace():
    acq = LockOp.acquire("job", ttl_seconds=30, owner="w")
    assert dict(acq) == {"op": "acquire", "name": "job", "ttlSeconds": 30, "owner": "w"}
    assert "namespace" not in acq

    scoped = acq.with_namespace("billing")
    assert dict(scoped) == {
        "op": "acquire",
        "name": "job",
        "ttlSeconds": 30,
        "owner": "w",
        "namespace": "billing",
    }
    # Original op is untouched (immutable copy semantics).
    assert "namespace" not in acq

    cleared = scoped.with_namespace("")
    assert "namespace" not in cleared

    sem = LockOp.acquire("gpu", ttl_seconds=60).with_owner("w2").with_limit(4).with_namespace("ml")
    assert dict(sem) == {
        "op": "acquire",
        "name": "gpu",
        "ttlSeconds": 60,
        "owner": "w2",
        "limit": 4,
        "namespace": "ml",
    }

    rn = LockOp.renew("gpu", token=5, ttl_seconds=60).with_slot(2).with_namespace("ml")
    assert dict(rn) == {
        "op": "renew",
        "name": "gpu",
        "token": 5,
        "ttlSeconds": 60,
        "slot": 2,
        "namespace": "ml",
    }

    rel = LockOp.release("gpu", token=6, slot=2, namespace="ml")
    assert dict(rel) == {"op": "release", "name": "gpu", "token": 6, "slot": 2, "namespace": "ml"}

    get_default = LockOp.get("job", namespace="")
    assert dict(get_default) == {"op": "get", "name": "job"}
    assert dict(LockOp.get("job", namespace="billing")) == {
        "op": "get",
        "name": "job",
        "namespace": "billing",
    }


@pytest.mark.asyncio
async def test_namespaced_lock_sends_namespace_on_all_ops_and_guards_prefixed_kv():
    g10 = _guard("queen-locks.billing", "invoice", 10)
    g11 = _guard("queen-locks.billing", "invoice", 11)
    client, server = _make(
        _results({"index": 0, "op": "acquire", "name": "invoice", "acquired": True, "slot": 0, "token": 10, "owner": "w", "guard": g10}),
        _results({"index": 0, "op": "renew", "name": "invoice", "renewed": True, "slot": 0, "token": 11, "guard": g11}),
        {"status": 200, "json": {"transactionId": "t", "success": True, "results": []}},
        _results({"index": 0, "op": "get", "name": "invoice", "held": True, "holders": [{"slot": 0, "owner": "w", "token": 11}]}),
        _results({"index": 0, "op": "get", "name": "invoice", "held": True, "holders": [{"slot": 0, "owner": "w", "token": 11}]}),
        _results({"index": 0, "op": "release", "name": "invoice", "released": True, "slot": 0}),
    )
    try:
        lock = client.lock("invoice", ttl_seconds=30, owner="w", namespace="billing", auto_renew=False)
        assert lock.namespace == "billing"
        assert client.lock("plain", ttl_seconds=30, auto_renew=False).namespace == ""

        assert await lock.acquire() is True
        assert await lock.renew() is True
        res = await client.transaction().guard(lock).kv.put("billing", "k", 1, forever=True).commit()
        assert res

        got_in = await client.locks.get_in("billing", "invoice")
        assert got_in and got_in["held"] is True

        got_kw = await client.locks.get("invoice", namespace="billing")
        assert got_kw and got_kw["held"] is True

        assert await lock.release() is True

        assert len(server.requests) == 6
        assert server.requests[0].body == {
            "operations": [{"op": "acquire", "name": "invoice", "ttlSeconds": 30, "owner": "w", "namespace": "billing"}]
        }
        assert server.requests[1].body == {
            "operations": [{"op": "renew", "name": "invoice", "token": 10, "ttlSeconds": 30, "slot": 0, "owner": "w", "namespace": "billing"}]
        }
        assert server.requests[2].body["kv"] == [
            g11,
            {"op": "put", "ns": "billing", "key": "k", "value": 1, "forever": True},
        ]
        assert server.requests[3].body == {"operations": [{"op": "get", "name": "invoice", "namespace": "billing"}]}
        assert server.requests[4].body == {"operations": [{"op": "get", "name": "invoice", "namespace": "billing"}]}
        assert server.requests[5].body == {
            "operations": [{"op": "release", "name": "invoice", "token": 11, "slot": 0, "namespace": "billing"}]
        }
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_namespaced_semaphore_and_batch_with_lock_ops():
    g5 = _guard("queen-locks.ml", "gpu", 5, slot=2)
    client, server = _make(
        _results({"index": 0, "op": "acquire", "name": "gpu", "acquired": True, "slot": 2, "token": 5, "owner": "o", "guard": g5}),
        _results({"index": 0, "op": "release", "name": "gpu", "released": True, "slot": 2}),
        {
            "status": 200,
            "json": {
                "results": [
                    {"index": 0, "op": "get", "name": "a", "held": False, "holders": []},
                    {"index": 1, "op": "get", "name": "b", "held": False, "holders": []},
                ]
            },
        },
    )
    try:
        sem = client.semaphore("gpu", 4, ttl_seconds=60, owner="o", namespace="ml", auto_renew=False)
        assert sem.namespace == "ml"
        assert await sem.acquire() is True
        assert await sem.release() is True

        assert server.requests[0].body["operations"][0] == {
            "op": "acquire",
            "name": "gpu",
            "ttlSeconds": 60,
            "owner": "o",
            "limit": 4,
            "namespace": "ml",
        }
        assert server.requests[1].body["operations"][0] == {
            "op": "release",
            "name": "gpu",
            "token": 5,
            "slot": 2,
            "namespace": "ml",
        }

        await client.locks.batch(
            [
                LockOp.get("a").with_namespace("ml"),
                {"op": "get", "name": "b", "namespace": ""},  # empty namespace stripped
            ]
        )
        assert server.requests[2].body["operations"] == [
            {"op": "get", "name": "a", "namespace": "ml"},
            {"op": "get", "name": "b"},
        ]
    finally:
        await client.close()
