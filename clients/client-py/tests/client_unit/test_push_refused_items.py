"""
A push answers 201 with a status per item, and an item the broker refused is an
error for the caller (queen/builders/push_builder.py).

The defect: only the status ``failed`` of a 1.x broker was read as a refusal. A
2.x broker says ``error``, so push() returned as if every message was stored.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List

import httpx
import pytest

from queen import PushRejectedError, Queen


def client(statuses: List[Dict[str, Any]], **options: Any) -> Queen:
    def handler(request: httpx.Request) -> httpx.Response:
        assert len(json.loads(request.content)["items"]) == len(statuses)
        return httpx.Response(201, json=statuses)

    return Queen(
        url="http://plan.local",
        transport=httpx.MockTransport(handler),
        retry_attempts=1,
        **options,
    )


HELD = {"status": "error", "error": "a partition it writes is in a step across namespaces"}


async def test_a_refused_item_raises_with_the_whole_answer():
    answer = [{"status": "queued"}, HELD, {"status": "duplicate"}]
    queen = client(answer)
    try:
        with pytest.raises(PushRejectedError) as raised:
            await queen.queue("q").push([{"data": n} for n in range(3)])
    finally:
        await queen.close()
    assert str(raised.value) == HELD["error"]
    assert [i["payload"] for i in raised.value.failed] == [1], "only this one is to be sent again"
    assert raised.value.results == answer


@pytest.mark.parametrize(
    ("result", "why"),
    [
        ({"status": "failed", "error": "a 1.x broker's"}, "a 1.x broker's"),
        ({"status": "error"}, 'push rejected by the broker (item status: "error")'),
        ({"status": "new"}, 'push rejected by the broker (item status: "new")'),
        ({}, "push rejected by the broker (item status: missing)"),
    ],
)
async def test_every_status_that_is_not_a_stored_one_is_a_refusal(result, why):
    queen = client([result, result])
    try:
        with pytest.raises(PushRejectedError) as raised:
            await queen.queue("q").push([{"data": 1}, {"data": 2}])
    finally:
        await queen.close()
    assert str(raised.value) == f"2 of 2 pushed items rejected: {why}"


async def test_the_callbacks_get_their_own_items():
    queen = client([{"status": "queued"}, HELD, {"status": "duplicate"}, {"status": "buffered"}])
    told: Dict[str, Any] = {}

    async def success(items):
        told["success"] = [i["payload"] for i in items]

    async def error(items, why):
        told["error"] = ([(i["payload"], i["error"]) for i in items], str(why))

    async def duplicate(items, why):
        told["duplicate"] = [i["payload"] for i in items]

    try:
        push = queen.queue("q").push([{"data": n} for n in range(4)])
        await push.on_success(success).on_error(error).on_duplicate(duplicate)
    finally:
        await queen.close()
    assert told == {
        "success": [0, 3],
        "error": ([(1, HELD["error"])], HELD["error"]),
        "duplicate": [2],
    }


async def test_the_client_hands_the_hook_what_a_buffer_drops():
    lost: List[Any] = []
    queen = client([HELD], on_buffer_error=lambda items, why: lost.extend(items))
    try:
        options = {"message_count": 10, "time_millis": 60000, "retry_delay_millis": 1}
        await queen.queue("q").buffer(options).push([{"data": 1}])
        await queen.flush_all_buffers()
        assert [i["payload"] for i in lost] == [1]
        assert queen.get_buffer_stats()["droppedMessages"] == 1
    finally:
        await queen.close()
