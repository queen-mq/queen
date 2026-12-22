"""
What the broker refuses inside a POST it answered goes back to the front of the
buffer, and after five attempts it is dropped loudly
(queen/buffer/buffer_manager.py::_drain).

The defect: the drain read only whether the POST raised. A push answers 201 with
a status per item, so a refused item left the buffer and nobody was told.
"""

from __future__ import annotations

from typing import Any, Dict, List

import pytest

from queen.buffer.buffer_manager import MAX_REFUSED_ATTEMPTS, BufferManager
from queen.errors import QueenError

from .fake_sink import FakeSink, item

ADDRESS = "test-buffer/Default"
OPTIONS = {"message_count": 3, "time_millis": 60000, "max_size": 12, "retry_delay_millis": 1}


class RefusingSink(FakeSink):
    """Refuses each payload the number of times ``refusals`` says, the way a
    2.x broker does: 201, and ``error`` for the item"""

    def __init__(self, refusals: Dict[Any, int], status: str = "error"):
        super().__init__()
        self._refusals = dict(refusals)
        self._status = status
        self.stored: List[Any] = []

    async def post(self, path: str, body: Dict[str, Any], *, route: Any = None) -> Any:
        await super().post(path, body, route=route)
        answer = []
        for sent in body["items"]:
            left = self._refusals.get(sent["payload"], 0)
            if left > 0:
                self._refusals[sent["payload"]] = left - 1
                answer.append({"status": self._status, "error": "its partition is held"})
            else:
                self.stored.append(sent["payload"])
                answer.append({"status": "queued"})
        return answer


@pytest.mark.parametrize("status", ["error", "failed", "something-new"])
async def test_a_refused_item_goes_back_to_the_front_until_it_lands(status):
    sink = RefusingSink({1: 2, 2: 1}, status)
    dropped: List[Any] = []
    manager = BufferManager(sink, on_error=lambda items, error: dropped.append(items))
    for i in range(6):
        await manager.add_message(ADDRESS, item(i), OPTIONS)

    await manager.flush_all_buffers()

    assert sink.attempt_payloads(0) == [0, 1, 2]
    assert sink.attempt_payloads(1) == [1, 2, 3], "the refused ones first, in order"
    assert sorted(sink.stored) == list(range(6)), "each message stored, once"
    assert dropped == []
    assert manager.get_stats()["totalBufferedMessages"] == 0
    assert manager._attempts == {}, "nothing kept for messages that are gone"


async def test_an_item_the_broker_keeps_refusing_is_dropped_and_reported():
    sink = RefusingSink({1: 1000})
    told: List[Any] = []

    async def on_error(items: List[Dict[str, Any]], error: Exception) -> None:
        told.append(([i["payload"] for i in items], error))

    manager = BufferManager(sink, on_error=on_error)
    for i in range(3):
        await manager.add_message(ADDRESS, item(i), OPTIONS)

    await manager.flush_all_buffers()

    assert sink.stored == [0, 2]
    offered = [p for n in range(len(sink.attempts)) for p in sink.attempt_payloads(n)]
    assert offered.count(1) == MAX_REFUSED_ATTEMPTS
    ((payloads, error),) = told
    assert payloads == [1]
    assert isinstance(error, QueenError)
    assert "its partition is held" in str(error) and ADDRESS in str(error)
    stats = manager.get_stats()
    assert (stats["droppedMessages"], stats["totalBufferedMessages"]) == (1, 0)
    assert manager._attempts == {}


async def test_without_a_hook_the_loss_is_said_on_stderr(capsys):
    sink = RefusingSink({0: 1000})
    manager = BufferManager(sink)
    await manager.add_message(ADDRESS, item(0), OPTIONS)

    await manager.flush_all_buffers()

    said = capsys.readouterr().err
    assert "1 buffered message(s) for test-buffer/Default refused by the broker 5 times" in said
    assert "its partition is held" in said


async def test_a_hook_that_raises_does_not_stop_the_drain():
    sink = RefusingSink({0: 1000})

    def on_error(items: List[Dict[str, Any]], error: Exception) -> None:
        raise RuntimeError("the hook's own")

    manager = BufferManager(sink, on_error=on_error)
    for i in range(5):
        await manager.add_message(ADDRESS, item(i), OPTIONS)

    await manager.flush_all_buffers()

    assert sorted(sink.stored) == [1, 2, 3, 4]
