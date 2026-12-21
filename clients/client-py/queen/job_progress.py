"""Job progress shared by Queen workers and application servers."""
from datetime import datetime, timezone
from uuid import UUID

from .http.namespace_router import RouteHint


def key(job_id):
    if not isinstance(job_id, str) or str(UUID(job_id)) != job_id.lower():
        raise ValueError("Job progress requires a UUID")
    return "progress/v1/" + job_id.lower()


def count(n):
    return type(n) is int and 0 <= n <= 2**53 - 1


async def get_progress(http, job_id, namespace):
    prefix = key(job_id)
    page = await http.post(
        "/api/v1/resources/kv/list",
        {"namespace": namespace, "prefix": prefix, "limit": 1},
        route=RouteHint(kv_namespace=namespace),
    )
    rows = page["rows"]
    if not isinstance(rows, list):
        raise ValueError("Invalid KV list response")
    return rows[0]["value"] if rows and rows[0]["key"] == prefix else None


async def report_progress(kv, job_id, update, namespace):
    job_key = key(job_id)
    status, attempt, queue = update["status"], update["attempt"], update["queue"]
    generation = update.get("generation", 0)
    name = update.get("class", queue)
    processed, total, phase = (update.get(field) for field in ("processed", "total", "phase"))
    if (status not in ("queued", "running", "retrying", "completed", "failed")
            or not count(attempt) or (status == "queued") != (attempt == 0) or not count(generation)
            or not isinstance(queue, str) or not queue or not isinstance(name, str)
            or (processed is not None and not count(processed))
            or (total is not None and (not count(total) or total < (processed or 0)))
            or (phase is not None and not isinstance(phase, str))):
        raise ValueError("Invalid job progress")
    snapshot = {"status": status, "attempt": attempt, "queue": queue, "generation": generation,
                "class": name, "processed": processed, "total": total, "phase": phase,
                "updated_at": datetime.now(timezone.utc).isoformat()}
    expect = 0
    closing = status not in ("queued", "running")
    for _ in range(16 if closing else 4):
        row = await kv.put(namespace, job_key, snapshot, ttl_seconds=86400, expect=expect)
        if row["applied"]:
            return True
        old = row.get("value")
        if not isinstance(old, dict) or not count(old.get("generation")) or not count(old.get("attempt")) or not row.get("version"):
            raise RuntimeError("Cannot update job progress: " + str(row.get("reason")))
        previous = (old["generation"], old["attempt"])
        if (generation, attempt) < previous or ((generation, attempt) == previous and old["status"] != "running"):
            return False
        if (generation, attempt) == previous:
            snapshot["processed"] = processed if processed is not None else old.get("processed")
            snapshot["total"] = total if total is not None else old.get("total")
            snapshot["phase"] = phase or old.get("phase")
            if ((processed is not None and old.get("processed") is not None and processed < old["processed"])
                    or (snapshot["total"] is not None and (snapshot["processed"] or 0) > snapshot["total"])):
                if not closing:
                    return False
                snapshot.update({field: old.get(field) for field in ("processed", "total", "phase")})
        expect = row["version"]
    raise RuntimeError("Concurrent job progress updates")
