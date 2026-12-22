"""
What the broker's answer to a push says about each item.

A push answers 201 with one result per item, in input order, and an item can be
refused inside it. The statuses that mean the broker HAS the message are
``queued`` (stored), ``buffered`` (a 1.x broker wrote it to its failover file
and replays it itself) and ``duplicate`` (it was stored before). Every other one
is a refusal: ``error`` from a 2.x broker, ``failed`` from a 1.x one, and a
status this client does not know, which it cannot report as stored. Until
2026-12-22 only ``failed`` was read as one, so what a 2.x broker refused
vanished without a word.
"""

import json
from typing import Any, Dict, List, Optional, Tuple

ACCEPTED = frozenset({"queued", "buffered"})
DUPLICATE = "duplicate"


def refusal_of(result: Any) -> Optional[str]:
    """Why the broker did not take the item of this result; None when it has it."""
    status = result.get("status") if isinstance(result, dict) else None
    if status in ACCEPTED or status == DUPLICATE:
        return None
    error = result.get("error") if isinstance(result, dict) else None
    if isinstance(error, str) and error:
        return error
    said = "missing" if status is None else json.dumps(status)
    return f"push rejected by the broker (item status: {said})"


def refused_items(
    sent: List[Dict[str, Any]], answer: Any
) -> List[Tuple[Dict[str, Any], str]]:
    """The items of a sent batch the broker refused, in order, each with why.

    An item with no result counts as stored, as it always did. An answer that
    is not a list says nothing of single items: the POST succeeded.
    """
    if not isinstance(answer, list):
        return []
    refused = []
    for item, result in zip(sent, answer):
        why = refusal_of(result) if isinstance(result, dict) and "status" in result else None
        if why is not None:
            refused.append((item, why))
    return refused
