"""
Admin API for Queen - Administrative and observability endpoints
These APIs are typically used by dashboards and admin tools, not regular applications
"""

from typing import Any, Dict, Iterable, List, Optional
from urllib.parse import quote, urlencode

from ..feed.feed import where_value
from ..http.namespace_router import ROUTES_PATH, RouteMap, parse_route_map
from ..utils import logger


class Admin:
    """Admin API for Queen - Administrative and observability operations"""

    def __init__(self, http_client: Any) -> None:
        self._http_client = http_client

    # ===========================
    # Resources API
    # ===========================

    async def get_overview(self) -> Dict[str, Any]:
        """
        Get system overview with queue counts, message stats, etc.

        Returns:
            Overview data
        """
        logger.log("Admin.get_overview", {})
        return await self._http_client.get("/api/v1/resources/overview")

    async def get_namespaces(self) -> Dict[str, Any]:
        """
        Get all namespaces

        Returns:
            List of namespaces
        """
        logger.log("Admin.get_namespaces", {})
        return await self._http_client.get("/api/v1/resources/namespaces")

    # ===========================
    # Namespace Placement & Routing API (PLAN_NAMESPACES.md)
    # ===========================

    async def place_namespace(self, ns: str, group: int) -> Dict[str, Any]:
        """Place namespace ``ns`` in raft group / sub-cluster ``group``
        (``PUT /api/v1/namespaces/<ns>``, ``{"group": group}``)."""
        logger.log("Admin.place_namespace", {"ns": ns, "group": group})
        path = f"/api/v1/namespaces/{quote(ns, safe='')}"
        return await self._http_client.put(path, {"group": group})

    async def get_namespace(self, ns: str) -> Dict[str, Any]:
        """Read one namespace's placement (``GET /api/v1/namespaces/<ns>``)."""
        logger.log("Admin.get_namespace", {"ns": ns})
        path = f"/api/v1/namespaces/{quote(ns, safe='')}"
        return await self._http_client.get(path)

    async def routes(self) -> RouteMap:
        """Read the broker's routing map (``GET /api/v1/namespaces``) as a
        :class:`RouteMap`. Raises ``ValueError`` against an older broker
        without ``version`` and ``routes``."""
        logger.log("Admin.routes", {})
        raw = await self._http_client.get(ROUTES_PATH)
        return parse_route_map(raw)

    async def set_namespace_aliases(
        self,
        ns: str,
        kv: Optional[Iterable[str]] = None,
        locks: Optional[Iterable[str]] = None,
    ) -> Dict[str, Any]:
        """Declare KV namespaces and/or lock names aliased to namespace ``ns``
        (``PUT /api/v1/namespaces/<ns>/aliases``)."""
        body: Dict[str, Any] = {}
        if kv is not None:
            body["kv"] = list(kv)
        if locks is not None:
            body["locks"] = list(locks)
        if not body:
            body = {"kv": [], "locks": []}
        logger.log("Admin.set_namespace_aliases", {"ns": ns, "body": body})
        path = f"/api/v1/namespaces/{quote(ns, safe='')}/aliases"
        return await self._http_client.put(path, body)

    async def get_tasks(self) -> Dict[str, Any]:
        """
        Get all tasks

        Returns:
            List of tasks
        """
        logger.log("Admin.get_tasks", {})
        return await self._http_client.get("/api/v1/resources/tasks")

    # ===========================
    # Queues API
    # ===========================

    async def list_queues(self, **params: Any) -> Dict[str, Any]:
        """
        List all queues

        Args:
            **params: Query parameters (limit, offset, search, etc.)

        Returns:
            List of queues
        """
        logger.log("Admin.list_queues", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/resources/queues{query_string}")

    async def get_queue(self, name: str) -> Dict[str, Any]:
        """
        Get queue details

        Args:
            name: Queue name

        Returns:
            Queue details
        """
        logger.log("Admin.get_queue", {"name": name})
        return await self._http_client.get(f"/api/v1/resources/queues/{quote(name)}")

    async def get_queue_depth(self, name: str, group: Optional[str] = None) -> Dict[str, Any]:
        """
        Per-partition backlog for a queue - the cheap sibling of get_queue:
        watermark arithmetic only, no segments, no timestamps.

        Shape: {queue, group, pending, partitionsPending, conflation,
        effectivePending, partitions: [{partition, pending}]}.

        The last three arrive with broker >= 1.1.0 (PLAN_CONFLATION §5.3) and
        exist because one number stops being enough once a group conflates:

            pending           log depth - positions left to retire
            partitionsPending partitions that owe work (pending > 0)
            conflation        this group's stored delivery policy
            effectivePending  WORK depth - handler invocations remaining;
                              partitionsPending when the group conflates,
                              pending when it does not

        Read them together or the reading is wrong: a conflating queue at
        pending 4 000 000 / effectivePending 12 is healthy, while the same two
        numbers on a non-conflating group are an incident.

        Args:
            name: Queue name
            group: Consumer group; None = queue-level pending under the same
                worst-cursor precedence the dashboard publishes, a named group
                = that group's own backlog per partition. `conflation` is a
                per-group policy, so it reads false when no group is named.

        Returns:
            Depth report. Requires broker >= 1.0.4 - an older broker answers
            404 no_such_route, so fall back to get_queue there. A broker
            between 1.0.4 and 1.1.0 answers without the three fields above.
        """
        logger.log("Admin.get_queue_depth", {"name": name, "group": group})
        query_string = f"?group={quote(group)}" if group else ""
        return await self._http_client.get(
            f"/api/v1/resources/queues/{quote(name)}/depth{query_string}"
        )

    async def clear_queue(self, name: str, partition: Optional[str] = None) -> Dict[str, Any]:
        """
        Deprecated: the 2.x broker cannot clear a queue, so this always raises.

        It sent DELETE /api/v1/queues/:name/clear, a route the 2.x broker does
        not have: every call failed with a 404 `no_such_route`. It now raises
        NotImplementedError before any request. To skip a consumer group's
        backlog, seek the group to the end with seek_consumer_group(); to drop
        the queue together with its messages and configuration, call
        queen.queue(name).delete().

        Raises:
            NotImplementedError: always
        """
        raise NotImplementedError(
            "Queen 2.x has no route that clears a queue. To skip a consumer group's backlog, "
            "seek it to the end: await queen.admin.seek_consumer_group(group, queue, "
            "{'toEnd': True}). To drop the queue with its messages and configuration: "
            "await queen.queue(name).delete()."
        )

    async def get_partitions(self, **params: Any) -> Dict[str, Any]:
        """
        Get all partitions

        Args:
            **params: Query parameters (queue, limit, etc.)

        Returns:
            List of partitions
        """
        logger.log("Admin.get_partitions", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/resources/partitions{query_string}")

    # ===========================
    # Messages API
    # ===========================

    async def list_messages(self, **params: Any) -> Dict[str, Any]:
        """
        List messages with filters

        Args:
            **params: Query parameters (queue, partition, status, limit, offset, etc.)

        Returns:
            List of messages
        """
        logger.log("Admin.list_messages", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/messages{query_string}")

    async def get_message(self, partition_id: str, transaction_id: str) -> Dict[str, Any]:
        """
        Get a specific message

        Args:
            partition_id: Partition ID
            transaction_id: Transaction ID

        Returns:
            Message details
        """
        logger.log("Admin.get_message", {"partition_id": partition_id, "transaction_id": transaction_id})
        return await self._http_client.get(f"/api/v1/messages/{partition_id}/{transaction_id}")

    async def delete_message(self, partition_id: str, transaction_id: str) -> Dict[str, Any]:
        """
        Delete a specific message

        Args:
            partition_id: Partition ID
            transaction_id: Transaction ID

        Returns:
            Result
        """
        logger.log("Admin.delete_message", {"partition_id": partition_id, "transaction_id": transaction_id})
        return await self._http_client.delete(f"/api/v1/messages/{partition_id}/{transaction_id}")

    async def retry_message(self, partition_id: str, transaction_id: str) -> Dict[str, Any]:
        """
        Retry a failed message

        Args:
            partition_id: Partition ID
            transaction_id: Transaction ID

        Returns:
            Result
        """
        logger.log("Admin.retry_message", {"partition_id": partition_id, "transaction_id": transaction_id})
        return await self._http_client.post(f"/api/v1/messages/{partition_id}/{transaction_id}/retry", {})

    async def move_message_to_dlq(self, partition_id: str, transaction_id: str) -> Dict[str, Any]:
        """
        Deprecated: the 2.x broker has no route that dead-letters a message by
        its address, so this always raises.

        It posted to /api/v1/messages/:partitionId/:transactionId/dlq, which a
        2.x broker answers 404 `no_such_route`. A dead letter is filed only by
        an ack with the `dlq` status, on a message the consumer group holds a
        live lease for, which an address alone cannot name. It now raises
        NotImplementedError before any request.

        Raises:
            NotImplementedError: always
        """
        raise NotImplementedError(
            "Queen 2.x has no route that moves a message to the DLQ by its address. Pop the "
            "message for its consumer group and call await queen.ack(message, 'dlq', "
            "{'group': group}) while you hold its lease."
        )

    # ===========================
    # Traces API
    # ===========================

    async def get_traces_by_name(self, trace_name: str, **params: Any) -> Dict[str, Any]:
        """
        Get traces by name

        Args:
            trace_name: Trace name to search for
            **params: Query parameters (limit, offset, from, to, etc.)

        Returns:
            List of traces
        """
        logger.log("Admin.get_traces_by_name", {"trace_name": trace_name, "params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/traces/by-name/{quote(trace_name)}{query_string}")

    async def get_trace_names(self, **params: Any) -> Dict[str, Any]:
        """
        Get available trace names

        Args:
            **params: Query parameters (limit, search, etc.)

        Returns:
            List of trace names
        """
        logger.log("Admin.get_trace_names", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/traces/names{query_string}")

    async def get_traces_for_message(self, partition_id: str, transaction_id: str) -> Dict[str, Any]:
        """
        Get traces for a specific message

        Args:
            partition_id: Partition ID
            transaction_id: Transaction ID

        Returns:
            List of traces
        """
        logger.log("Admin.get_traces_for_message", {"partition_id": partition_id, "transaction_id": transaction_id})
        return await self._http_client.get(f"/api/v1/traces/{partition_id}/{transaction_id}")

    # ===========================
    # Analytics/Status API
    # ===========================

    async def get_status(self, **params: Any) -> Dict[str, Any]:
        """
        Get system status

        Args:
            **params: Query parameters

        Returns:
            System status
        """
        logger.log("Admin.get_status", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/status{query_string}")

    async def get_queue_stats(self, **params: Any) -> Dict[str, Any]:
        """
        Get queue statistics

        Args:
            **params: Query parameters (limit, offset, etc.)

        Returns:
            Queue statistics
        """
        logger.log("Admin.get_queue_stats", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/status/queues{query_string}")

    async def get_queue_detail(self, name: str, **params: Any) -> Dict[str, Any]:
        """
        Get detailed statistics for a specific queue

        Args:
            name: Queue name
            **params: Query parameters

        Returns:
            Detailed queue statistics
        """
        logger.log("Admin.get_queue_detail", {"name": name, "params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/status/queues/{quote(name)}{query_string}")

    async def get_analytics(self, **params: Any) -> Dict[str, Any]:
        """
        Get analytics data

        Args:
            **params: Query parameters (from, to, interval, etc.)

        Returns:
            Analytics data
        """
        logger.log("Admin.get_analytics", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/status/analytics{query_string}")

    # ===========================
    # Consumer Groups API
    # ===========================

    async def list_consumer_groups(self) -> Dict[str, Any]:
        """
        List all consumer groups

        Returns:
            List of consumer groups
        """
        logger.log("Admin.list_consumer_groups", {})
        return await self._http_client.get("/api/v1/consumer-groups")

    async def refresh_consumer_stats(self) -> Dict[str, Any]:
        """
        Refresh consumer group statistics

        Returns:
            Result
        """
        logger.log("Admin.refresh_consumer_stats", {})
        return await self._http_client.post("/api/v1/stats/refresh", {})

    async def get_consumer_group(self, name: str) -> Dict[str, Any]:
        """
        Get consumer group details

        Args:
            name: Consumer group name

        Returns:
            Consumer group details
        """
        logger.log("Admin.get_consumer_group", {"name": name})
        return await self._http_client.get(f"/api/v1/consumer-groups/{quote(name)}")

    async def get_lagging_consumers(self, min_lag_seconds: int = 60) -> Dict[str, Any]:
        """
        Get lagging consumer groups

        Args:
            min_lag_seconds: Minimum lag in seconds to be considered lagging

        Returns:
            List of lagging consumer groups
        """
        logger.log("Admin.get_lagging_consumers", {"min_lag_seconds": min_lag_seconds})
        return await self._http_client.get(f"/api/v1/consumer-groups/lagging?minLagSeconds={min_lag_seconds}")

    async def delete_consumer_group_for_queue(
        self, consumer_group: str, queue_name: str, delete_metadata: bool = True
    ) -> Dict[str, Any]:
        """
        Delete a consumer group for a specific queue

        Args:
            consumer_group: Consumer group name
            queue_name: Queue name
            delete_metadata: Whether to delete subscription metadata

        Returns:
            Result
        """
        logger.log(
            "Admin.delete_consumer_group_for_queue",
            {"consumer_group": consumer_group, "queue_name": queue_name, "delete_metadata": delete_metadata},
        )
        url = f"/api/v1/consumer-groups/{quote(consumer_group)}/queues/{quote(queue_name)}?deleteMetadata={str(delete_metadata).lower()}"
        return await self._http_client.delete(url)

    async def seek_consumer_group(
        self, consumer_group: str, queue_name: str, options: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Seek consumer group offset for a queue

        Args:
            consumer_group: Consumer group name
            queue_name: Queue name
            options: Seek options (timestamp, position, etc.)

        Returns:
            Result
        """
        logger.log(
            "Admin.seek_consumer_group",
            {"consumer_group": consumer_group, "queue_name": queue_name, "options": options},
        )
        url = f"/api/v1/consumer-groups/{quote(consumer_group)}/queues/{quote(queue_name)}/seek"
        return await self._http_client.post(url, options or {})

    async def update_consumer_group_where(
        self, consumer_group: str, queue_name: str, where: Any
    ) -> Dict[str, Any]:
        """
        Change the where of a filtered group (PLAN_ROUTING.md §4): it applies
        from the next push. Its workers then send the new where on their pops
        (another one is refused, 400 ``where_mismatch``).

        Args:
            consumer_group: Consumer group name
            queue_name: The queue the group filters
            where: One string (``"data.kind in ('a', 'b')"``) or conditions,
                as QueueBuilder.where() takes them

        Returns:
            Result. The broker answers 404 (raised) when the group does not
            filter that queue: its first pop with a where makes it filter.
        """
        body = {"queue": queue_name, "where": where_value(where)}
        logger.log(
            "Admin.update_consumer_group_where",
            {"consumer_group": consumer_group, "queue_name": queue_name},
        )
        url = f"/api/v1/consumer-groups/{quote(consumer_group)}/subscription"
        return await self._http_client.post(url, body)

    # ===========================
    # System API
    # ===========================

    async def health(self) -> Dict[str, Any]:
        """
        Health check

        Returns:
            Health status
        """
        logger.log("Admin.health", {})
        return await self._http_client.get("/health")

    async def metrics(self) -> str:
        """
        Get Prometheus metrics

        Returns:
            Raw metrics text
        """
        logger.log("Admin.metrics", {})
        return await self._http_client.get("/metrics")

    async def get_system_metrics(self, **params: Any) -> Dict[str, Any]:
        """
        Get system metrics (CPU, memory, connections, etc.)

        Args:
            **params: Query parameters (from, to, etc.)

        Returns:
            System metrics
        """
        logger.log("Admin.get_system_metrics", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/analytics/system-metrics{query_string}")

    async def get_worker_metrics(self, **params: Any) -> Dict[str, Any]:
        """
        Get worker metrics

        Args:
            **params: Query parameters

        Returns:
            Worker metrics
        """
        logger.log("Admin.get_worker_metrics", {"params": params})
        query_string = self._build_query_string(params)
        return await self._http_client.get(f"/api/v1/analytics/worker-metrics{query_string}")

    # ===========================
    # Helper Methods
    # ===========================

    def _build_query_string(self, params: Dict[str, Any]) -> str:
        """Build query string from parameters"""
        filtered = {k: v for k, v in params.items() if v is not None}
        if not filtered:
            return ""
        return "?" + urlencode(filtered)

