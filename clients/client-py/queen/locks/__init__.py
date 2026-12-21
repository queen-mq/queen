"""Locks and semaphores, as leases with a fencing token (``POST /api/v1/locks``)."""

from .locks import (
    LOCK_NAMESPACE,
    Lock,
    LockOp,
    LockResult,
    Locks,
    lock_kv_namespace,
    lock_ttl_seconds,
)

__all__ = [
    "LOCK_NAMESPACE",
    "Lock",
    "LockOp",
    "LockResult",
    "Locks",
    "lock_kv_namespace",
    "lock_ttl_seconds",
]
