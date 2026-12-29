"""
QueenMQ Client - Version 2
Clean, fluent API with smart defaults
"""

import asyncio
import signal
import sys
from typing import Any, Callable, Dict, List, Optional, Union
from urllib.parse import quote

from . import job_progress
from .admin.admin import Admin
from .buffer.buffer_manager import BufferManager
from .builders.queue_builder import QueueBuilder
from .builders.transaction_builder import TransactionBuilder
from .ephemeral.ephemeral import Ephemeral
from .feed.feed import FeedReader
from .http.http_client import HttpClient
from .http.load_balancer import LoadBalancer
from .http.namespace_router import NamespaceRoutingConfig, RouteHint
from .kv.kv import KV
from .locks.locks import Lock, Locks
from .timers.timers import TimerBuilder, Timers
from .tokens.tokens import Tokens
from .utils import logger
from .utils.autopilot import pop_autopilot_disabled_by_env
from .utils.defaults import CLIENT_DEFAULTS
from .utils.token_source import BearerToken, as_token_source
from .utils.validation import validate_url, validate_urls


# How long close() keeps retrying a push batch the broker will not take before
# it gives up, reports how many messages were never sent, and lets the process
# exit. The drain retries forever by design -- dropping a batch is the loss this
# buffer was rewritten to remove -- but a SIGTERM grace period is finite, so the
# shutdown path is the one place that must put a bound on it. 30s matches the
# default request timeout and the usual Kubernetes grace period.
CLOSE_FLUSH_TIMEOUT_SECONDS = 30.0


def _parse_renew_result(result: Any, lease_id: str) -> Dict[str, Any]:
    """
    One lease's renewal outcome, read from the broker's body.

    POST /api/v1/lease/:leaseId/extend answers HTTP 200 whether or not anything
    was renewed, so `success` in the body is the only signal:
      2.x brokers: {leaseId, success, renewed, newExpiresAt, expiresAt, lease_expires_at}
    success false means the lease is gone (expired, released by an ack or nack,
    or never existed): nothing was extended, and the messages it covered can
    already be on their way to another consumer. Mirrors parseRenewResult in the
    JS client.
    """
    item = result[0] if isinstance(result, list) and result else result
    if not isinstance(item, dict):
        return {
            "leaseId": lease_id,
            "success": False,
            "newExpiresAt": None,
            "error": "Unexpected lease renewal response",
        }
    new_expires_at = (
        item.get("newExpiresAt") or item.get("expiresAt") or item.get("lease_expires_at")
    )
    success = (
        item["success"] if isinstance(item.get("success"), bool) else new_expires_at is not None
    )
    outcome: Dict[str, Any] = {
        "leaseId": lease_id,
        "success": success,
        "newExpiresAt": new_expires_at,
    }
    renewed = item.get("renewed")
    if isinstance(renewed, int) and not isinstance(renewed, bool):
        outcome["renewed"] = renewed
    if not success:
        error = item.get("error")
        outcome["error"] = (
            error
            if isinstance(error, str) and error
            else "Lease not renewed: it expired, was released by an ack or nack, or does not exist"
        )
    return outcome


class Queen:
    """QueenMQ Client - Version 2"""

    def __init__(
        self,
        config: Union[str, List[str], Dict[str, Any], None] = None,
        *,
        urls: Optional[List[str]] = None,
        url: Optional[str] = None,
        timeout_millis: Optional[int] = None,
        retry_attempts: Optional[int] = None,
        retry_delay_millis: Optional[int] = None,
        load_balancing_strategy: Optional[str] = None,
        affinity_hash_ring: Optional[int] = None,
        enable_failover: Optional[bool] = None,
        health_retry_after_millis: Optional[int] = None,
        namespace_routing: Optional[Union[NamespaceRoutingConfig, Dict[str, Any]]] = None,
        bearer_token: Optional[BearerToken] = None,
        headers: Optional[Dict[str, str]] = None,
        retry_429: Optional[Dict[str, Any]] = None,
        transport: Optional[Any] = None,
        binary_push: Optional[bool] = None,
        push_compression: Optional[bool] = None,
        framed_pop: Optional[bool] = None,
        on_buffer_error: Optional[Callable[[List[Dict[str, Any]], Exception], Any]] = None,
    ):
        """
        Initialize Queen client

        Args:
            config: Single URL, list of URLs, or config dict
            urls: List of server URLs (keyword-only)
            url: Single server URL (keyword-only)
            timeout_millis: Request timeout in milliseconds
            retry_attempts: Number of retry attempts
            retry_delay_millis: Initial retry delay (exponential backoff)
            load_balancing_strategy: 'namespace' (default), 'affinity',
                'round-robin', or 'session'. 'namespace' sends each request to
                a node of the sub-cluster that holds its namespace; a cluster
                without sub-clusters gets them exactly as with 'affinity'
            affinity_hash_ring: Virtual nodes per server for affinity
            enable_failover: Enable automatic failover
            health_retry_after_millis: Retry unhealthy backends after N ms
            bearer_token: The credential: a fixed string (an API key, a
                token), or a function that fetches a token -- plain or a
                coroutine function, typically asking the application's backend
                for a client token. The function is called before the first
                request, again shortly before a client token expires, and
                after a 401, when that request is sent once more. One call at
                a time, shared by every request of this client. A TokenSource
                (queen/utils/token_source.py) shares one with a stream's run().
            headers: Custom headers to include in every request
            retry_429: Backoff policy for HTTP 429 (rate limited) responses
                from a queen_proxy deployment, e.g.
                {"max_attempts": 10, "base_ms": 500, "cap_ms": 30000}. See
                queen.types.Retry429Config. Omit for the defaults (bounded
                10 attempts for push/admin calls; unbounded backoff for a
                long-poll pop).
            transport: Optional httpx transport override (e.g.
                httpx.MockTransport) for tests -- no broker/network
                required.
            binary_push: Send a push as the binary push body instead of JSON
                (queen/http/push_binary.py). It needs a broker that accepts
                that body; off by default. Items with a trace id stay JSON.
            push_compression: With binary_push: frame the messages as the
                broker stores them and zstd-compress each partition's batch
                once, here; the broker keeps those bytes as they are. The
                client then mints the message ids. A transaction that pushes
                sends its pushes the same way, and the rest of the bundle as
                JSON in front of them. Needs zstd (Python 3.14, or the
                ``zstd`` extra).
            framed_pop: Ask the broker for a pop's messages as the stored
                records (frames=true) and unpack them here
                (queen/http/pop_frames.py). A broker that does not know the
                parameter answers JSON, which is read as always; off by
                default. Needs zstd (Python 3.14, or the ``zstd`` extra).
            on_buffer_error: Called with the buffered messages the broker
                refused five times, which are dropped then, and why; plain or a
                coroutine function. Without it they are reported on stderr.
        """
        logger.log(
            "Queen.constructor",
            {
                "config": (
                    {**config, "urls": len(config.get("urls", []))}
                    if isinstance(config, dict)
                    else {"type": type(config).__name__}
                )
            },
        )

        # Normalize config
        self._config = self._normalize_config(
            config,
            urls=urls,
            url=url,
            timeout_millis=timeout_millis,
            retry_attempts=retry_attempts,
            retry_delay_millis=retry_delay_millis,
            load_balancing_strategy=load_balancing_strategy,
            affinity_hash_ring=affinity_hash_ring,
            enable_failover=enable_failover,
            health_retry_after_millis=health_retry_after_millis,
            namespace_routing=namespace_routing,
            bearer_token=bearer_token,
            retry_429=retry_429,
            transport=transport,
            headers=headers,
            binary_push=binary_push,
            push_compression=push_compression,
            framed_pop=framed_pop,
            on_buffer_error=on_buffer_error,
        )

        # Pop autopilot: on unless the environment rolls it back. Read ONCE here
        # rather than on every pop -- it is a deployment-level rollback, and
        # re-reading it per request would let a running process change wire
        # shape halfway through. A per-call .autopilot(...) still outranks it.
        self.autopilot_off = pop_autopilot_disabled_by_env()

        # The credential, shared by every HTTP client this instance makes (the
        # main one and the per-node ones of the feed): a token function is
        # called once per refresh, not once per node.
        self._token_source = as_token_source(self._config.get("bearer_token"))

        # Create HTTP client
        self._http_client = self._create_http_client()

        # Create buffer manager
        self._buffer_manager = BufferManager(
            self._http_client, on_error=self._config.get("on_buffer_error")
        )

        # Admin API (lazily initialized)
        self._admin: Optional[Admin] = None

        # Client tokens API (lazily initialized, same discipline as Admin)
        self._tokens: Optional[Tokens] = None

        # KV and timer surfaces (lazily initialized, same discipline as Admin)
        self._kv: Optional[KV] = None
        self._locks: Optional[Locks] = None
        self._timers: Optional[Timers] = None
        self._ephemeral: Optional[Ephemeral] = None

        # Setup graceful shutdown
        self._shutdown_handlers: List[Any] = []
        self._setup_graceful_shutdown()

        logger.log("Queen.constructor", {"status": "initialized", "urls": len(self._config["urls"])})

    def _normalize_config(
        self,
        config: Union[str, List[str], Dict[str, Any], None],
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Normalize configuration"""
        normalized = {**CLIENT_DEFAULTS}

        # Handle different input formats; every form falls through to the
        # shared kwargs merge below (kwargs override the positional config).
        if isinstance(config, str):
            # Single URL string
            normalized["urls"] = [validate_url(config)]
        elif isinstance(config, list):
            # Array of URLs
            normalized["urls"] = validate_urls(config)
        elif isinstance(config, dict):
            # Object config
            normalized.update(config)

        # Override with keyword arguments
        for key, value in kwargs.items():
            if value is not None:
                normalized[key] = value

        if normalized.get("namespace_routing") is None and "namespaceRouting" in normalized:
            normalized["namespace_routing"] = normalized["namespaceRouting"]

        # Ensure URLs are validated
        if "urls" in normalized:
            normalized["urls"] = validate_urls(normalized["urls"])
        elif "url" in normalized:
            normalized["urls"] = [validate_url(normalized["url"])]
        else:
            raise ValueError("Must provide urls or url in configuration")

        return normalized

    def _create_http_client(self) -> HttpClient:
        """Create HTTP client with optional load balancer"""
        urls = self._config["urls"]
        timeout_millis = self._config["timeout_millis"]
        retry_attempts = self._config["retry_attempts"]
        retry_delay_millis = self._config["retry_delay_millis"]
        load_balancing_strategy = self._config["load_balancing_strategy"]
        affinity_hash_ring = self._config["affinity_hash_ring"]
        health_retry_after_millis = self._config["health_retry_after_millis"]
        enable_failover = self._config["enable_failover"]
        bearer_token = self._token_source
        custom_headers = self._config.get("headers") or {}
        retry_429 = self._config.get("retry_429")
        transport = self._config.get("transport")
        wire_forms = {
            "binary_push": bool(self._config.get("binary_push")),
            "push_compression": bool(self._config.get("push_compression")),
            "framed_pop": bool(self._config.get("framed_pop")),
        }

        if len(urls) == 1 and load_balancing_strategy != "namespace":
            # Single server
            return HttpClient(
                base_url=urls[0],
                timeout_millis=timeout_millis,
                retry_attempts=retry_attempts,
                retry_delay_millis=retry_delay_millis,
                bearer_token=bearer_token,
                headers=custom_headers,
                retry_429=retry_429,
                transport=transport,
                **wire_forms,
            )

        # Multiple servers with load balancing, or namespace routing (which
        # discovers cluster nodes from GET /api/v1/namespaces even from one seed URL)
        load_balancer = LoadBalancer(
            urls,
            load_balancing_strategy,
            affinity_hash_ring=affinity_hash_ring,
            health_retry_after_millis=health_retry_after_millis,
        )
        return HttpClient(
            load_balancer=load_balancer,
            timeout_millis=timeout_millis,
            retry_attempts=retry_attempts,
            retry_delay_millis=retry_delay_millis,
            enable_failover=enable_failover,
            bearer_token=bearer_token,
            headers=custom_headers,
            retry_429=retry_429,
            transport=transport,
            namespace_routing=self._config.get("namespace_routing"),
            health_retry_after_millis=health_retry_after_millis,
            **wire_forms,
        )

    def _setup_graceful_shutdown(self) -> None:
        """Setup signal handlers for graceful shutdown"""
        signal_count = 0

        def shutdown_handler(signum: int, frame: Any) -> None:
            nonlocal signal_count
            signal_count += 1
            signal_name = signal.Signals(signum).name
            print(f"\nReceived {signal_name}, shutting down gracefully...")

            if signal_count > 1:
                print("Received multiple shutdown signals, exiting immediately")
                sys.exit(1)

            # Schedule coroutine in event loop
            try:
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    asyncio.create_task(self._async_shutdown())
                else:
                    loop.run_until_complete(self.close())
                    sys.exit(0)
            except Exception as e:
                print(f"Error during shutdown: {e}")
                sys.exit(1)

        # Register signal handlers
        signal.signal(signal.SIGINT, shutdown_handler)
        signal.signal(signal.SIGTERM, shutdown_handler)

        # Store handlers for cleanup
        self._shutdown_handlers = [
            lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
            lambda: signal.signal(signal.SIGTERM, signal.SIG_DFL),
        ]

    async def _async_shutdown(self) -> None:
        """Async shutdown helper"""
        try:
            await self.close()
            sys.exit(0)
        except Exception as e:
            print(f"Error during shutdown: {e}")
            sys.exit(1)

    # ===========================
    # Queue Builder Entry Point
    # ===========================

    def queue(self, name: Optional[str] = None) -> QueueBuilder:
        """
        Get a queue builder for fluent API

        Args:
            name: Queue name

        Returns:
            QueueBuilder instance
        """
        return QueueBuilder(self, self._http_client, self._buffer_manager, name)

    # ===========================
    # Admin API Entry Point
    # ===========================

    @property
    def admin(self) -> Admin:
        """
        Get the Admin API for administrative and observability operations

        Returns:
            Admin API instance (lazily initialized, singleton)
        """
        if self._admin is None:
            self._admin = Admin(self._http_client)
        return self._admin

    # ===========================
    # Client tokens
    # ===========================

    @property
    def tokens(self) -> Tokens:
        """
        Client tokens: a credential for one entity (a device, a browser user),
        minted from a scoped key (queen/tokens/tokens.py).

            minted = await client.tokens.mint("dev-8f3a", ttl_seconds=3600)

        Returns:
            Tokens API instance (lazily initialized, singleton)
        """
        if self._tokens is None:
            self._tokens = Tokens(self._http_client)
        return self._tokens

    # ===========================
    # KV and Timer API Entry Points
    # ===========================

    async def get_progress(self, job_id: str, namespace: str = "queen-metrics") -> Optional[Dict[str, Any]]:
        """Fetch the latest snapshot, or None when absent or expired."""
        return await job_progress.get_progress(self._http_client, job_id, namespace)

    async def report_progress(self, job_id: str, update: Dict[str, Any], namespace: str = "queen-metrics") -> bool:
        """Publish an absolute snapshot. False means a newer attempt or outcome won."""
        return await job_progress.report_progress(self.kv, job_id, update, namespace)

    @property
    def kv(self) -> KV:
        """
        Transactional key/value state (PLAN_KV_TIMERS.md §5).

        Read the note in ``queen/kv/kv.py`` once: read-modify-write across two
        calls is safe ONLY when the key derives from the partition key.
        Otherwise use ``incr`` or ``expect``.

        Returns:
            KV API instance (lazily initialized, singleton)
        """
        if self._kv is None:
            self._kv = KV(self._http_client)
        return self._kv

    @property
    def locks(self) -> Locks:
        """
        The four lock operations as the broker speaks them -- ``acquire``,
        ``renew``, ``release``, ``get``, and ``batch`` for several locks in one
        call -- with no state kept: you carry the token. ``lock()`` is what
        most code wants; this is for ``get`` (who holds it?) and for a caller
        with its own loop.

        Returns:
            Locks API instance (lazily initialized, singleton)
        """
        if self._locks is None:
            self._locks = Locks(self._http_client)
        return self._locks

    def lock(self, name: str, **options: Any) -> Lock:
        """
        A lock: one holder at a time, held as a lease, with a fencing token.

            lock = client.lock("daily-report", ttl_seconds=30)
            if not await lock.acquire():
                return                      # somebody else has it
            try:
                await client.transaction().guard(lock).queue("reports").push([...]).commit()
            finally:
                await lock.release()

        Creating the handle sends nothing. While the permit is held the handle
        renews it in the background and sets ``lock.lost`` if it is lost.

        It is a lease, not a mutex: it expires, and a holder that outlived it
        keeps running. ``.guard(lock)`` on a transaction is what makes the WORK
        exclusive; read the note in ``queen/locks/locks.py`` once.

        Args:
            name: no '#', no control characters, at most 256 bytes
            options: a lifetime is mandatory (``ttl_seconds=`` or ``ttl=``);
                also ``owner``, ``auto_renew``, ``renew_every``, ``wait``

        Returns:
            Lock handle
        """
        if options.get("limit", 1) != 1:
            raise ValueError("a lock has one permit -- client.semaphore(name, limit, ...) is the one with more")
        return Lock(self.locks, name, **options)

    def semaphore(self, name: str, limit: int, **options: Any) -> Lock:
        """
        A semaphore: at most ``limit`` holders at a time. One handle is ONE
        permit; make a handle per holder.

        Everything a lock's handle does, this one does (it is the same class: a
        lock is the semaphore of one). Every holder of one name passes the same
        limit -- it is the caller's and is stored nowhere, so while a limit is
        being changed the larger one rules.

        Returns:
            Lock handle holding one permit once acquired
        """
        return Lock(self.locks, name, limit=limit, **options)

    @property
    def timers(self) -> Timers:
        """
        Scheduled messages (PLAN_KV_TIMERS.md §4).

        ``deliverAt`` is "not before", never "exactly at".

        Returns:
            Timers API instance (lazily initialized, singleton)
        """
        if self._timers is None:
            self._timers = Timers(self._http_client)
        return self._timers

    @property
    def ephemeral(self) -> Ephemeral:
        """
        RAM-class queues (EPHEMERAL_QUEUES.md §1, §3.1).

        Read the note in ``queen/ephemeral/ephemeral.py`` once: the contents
        survive NOTHING -- treat a failover like a Redis restart -- while a
        declared configuration is durable and comes back empty. Consumption
        semantics come from the pop's ``group``, exactly as on the durable
        engine; there is no queue-level mode.

        Requires a broker (and proxy) at 1.1 or later: an older one answers 404
        on the whole family, which this surface maps to one ``EphemeralError``
        with code ``ephemeral_unsupported``.

        Returns:
            Ephemeral API instance (lazily initialized, singleton)
        """
        if self._ephemeral is None:
            self._ephemeral = Ephemeral(self._http_client, self._buffer_manager)
        return self._ephemeral

    def timer(self, queue: str) -> TimerBuilder:
        """
        Fluent timer builder for a destination queue, mirroring ``queue()``.

        Args:
            queue: Destination queue the timer will be delivered to

        Returns:
            TimerBuilder, terminated by schedule()/reschedule()/cancel()
        """
        return self.timers.timer(queue)

    # ===========================
    # Transaction API
    # ===========================

    # ===========================
    # Tenant feed
    # ===========================

    def feed(self, options: Optional[Dict[str, Any]] = None, **kwargs: Any) -> FeedReader:
        """Every push to the tenant's queues, in log order (``POST /api/v1/feed``)::

            async for e in client.feed(queues=["orders*"], from_="earliest", follow=False):
                ...

        See queen/feed/feed.py for the options. Followers serve it; a leader's
        421 sends the reader to the followers it names.
        """
        urls = self._config.get("urls") or [""]
        scheme = "https" if (urls[0] or "").startswith("https://") else "http"
        return FeedReader(self._http_client, self._node_client, scheme, options, **kwargs)

    def _node_client(self, base_url: str) -> HttpClient:
        """A client to one node, with this client's credentials and timeouts."""
        return HttpClient(
            base_url=validate_url(base_url),
            timeout_millis=self._config["timeout_millis"],
            retry_attempts=self._config["retry_attempts"],
            retry_delay_millis=self._config["retry_delay_millis"],
            bearer_token=self._token_source,
            headers=self._config.get("headers") or {},
            retry_429=self._config.get("retry_429"),
            transport=self._config.get("transport"),
        )

    def transaction(self) -> TransactionBuilder:
        """
        Start a new transaction builder

        Returns:
            TransactionBuilder instance
        """
        return TransactionBuilder(self._http_client)

    # ===========================
    # Direct ACK API
    # ===========================

    async def ack(
        self,
        message: Union[Any, List[Any]],
        status: Union[bool, str] = True,
        context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Acknowledge one or more messages

        Args:
            message: Single message or list of messages
            status: True for success, False for retry, or status string
            context: Optional context (e.g., {'group': 'consumer-group'})

        Returns:
            Acknowledgment response. success is False when the broker refused
            the acknowledgment, or any of a list (each item's verdict is in
            "results"): the broker answers 200 either way.
        """
        is_batch = isinstance(message, list)
        ctx = context or {}
        logger.log("Queen.ack", {"is_batch": is_batch, "count": len(message) if is_batch else 1, "status": status, "context": ctx})

        # Handle batch acknowledgment
        if isinstance(message, list):
            if not message:
                return {"processed": 0, "results": []}

            # Check if messages have individual status
            has_individual_status = any(
                isinstance(msg, dict) and ("_status" in msg or "_error" in msg) for msg in message
            )

            acknowledgments = []

            if has_individual_status:
                # Each message has its own status
                for msg in message:
                    transaction_id = msg if isinstance(msg, str) else (msg.get("transactionId") or msg.get("id"))
                    partition_id = msg.get("partitionId") if isinstance(msg, dict) else None
                    lease_id = msg.get("leaseId") if isinstance(msg, dict) else None

                    if not transaction_id:
                        raise ValueError("Message must have transactionId or id property")

                    # CRITICAL: partitionId is now MANDATORY
                    if not partition_id:
                        raise ValueError(
                            "Message must have partitionId property to ensure message uniqueness"
                        )

                    msg_status = msg.get("_status", status)
                    status_str = "completed" if msg_status is True else ("failed" if msg_status is False else msg_status)

                    ack = {
                        "transactionId": transaction_id,
                        "partitionId": partition_id,
                        "status": status_str,
                        "error": msg.get("_error") or ctx.get("error"),
                    }

                    if lease_id:
                        ack["leaseId"] = lease_id

                    acknowledgments.append(ack)
            else:
                # Same status for all messages
                status_str = "completed" if status is True else ("failed" if status is False else status)

                for msg in message:
                    transaction_id = msg if isinstance(msg, str) else (msg.get("transactionId") or msg.get("id"))
                    partition_id = msg.get("partitionId") if isinstance(msg, dict) else None
                    lease_id = msg.get("leaseId") if isinstance(msg, dict) else None

                    if not transaction_id:
                        raise ValueError("Message must have transactionId or id property")

                    # CRITICAL: partitionId is now MANDATORY
                    if not partition_id:
                        raise ValueError(
                            "Message must have partitionId property to ensure message uniqueness"
                        )

                    ack = {
                        "transactionId": transaction_id,
                        "partitionId": partition_id,
                        "status": status_str,
                        "error": ctx.get("error"),
                    }

                    if lease_id:
                        ack["leaseId"] = lease_id

                    acknowledgments.append(ack)

            # Call batch ack endpoint
            try:
                first_ack = acknowledgments[0]
                ack_route = RouteHint(
                    lease_id=first_ack.get("leaseId") or "",
                    partition_id=first_ack.get("partitionId") or "",
                )
                result = await self._http_client.post(
                    "/api/v1/ack/batch",
                    {"acknowledgments": acknowledgments, "consumerGroup": ctx.get("group")},
                    route=ack_route,
                )

                # Server returns an array of results for batch ack
                # Check if any result has an error
                if isinstance(result, dict) and result.get("error"):
                    logger.error("Queen.ack", {"type": "batch", "error": result["error"]})
                    return {"success": False, "error": result["error"]}

                # The broker answers 200 with one item per acknowledgment, and
                # a refused item (an invalid or expired lease, say) carries
                # success: false and its error. The per-item flag is the only
                # signal that the broker took the ack.
                if isinstance(result, list):
                    failed = [
                        item
                        for item in result
                        if not isinstance(item, dict)
                        or item.get("success") is False
                        or item.get("error")
                    ]
                    if failed:
                        first = failed[0]
                        first_error = (
                            first.get("error") if isinstance(first, dict) else None
                        ) or "Acknowledgment rejected by server"
                        error = (
                            first_error
                            if len(failed) == 1
                            else f"{len(failed)} of {len(result)} acknowledgments rejected: "
                            f"{first_error}"
                        )
                        logger.error(
                            "Queen.ack",
                            {
                                "type": "batch",
                                "error": error,
                                "failed": len(failed),
                                "count": len(result),
                            },
                        )
                        return {"success": False, "error": error, "results": result}

                logger.log("Queen.ack", {"type": "batch", "success": True, "count": len(acknowledgments)})
                # Return the array of results
                return {"success": True, "results": result} if result else {"success": True}
            except Exception as error:
                logger.error("Queen.ack", {"type": "batch", "error": str(error)})
                return {"success": False, "error": str(error)}

        # Handle single message acknowledgment
        transaction_id = message if isinstance(message, str) else (message.get("transactionId") or message.get("id"))
        partition_id = message.get("partitionId") if isinstance(message, dict) else None
        lease_id = message.get("leaseId") if isinstance(message, dict) else None

        if not transaction_id:
            return {"success": False, "error": "Message must have transactionId or id property"}

        # CRITICAL: partitionId is now MANDATORY
        if not partition_id:
            return {
                "success": False,
                "error": "Message must have partitionId property to ensure message uniqueness",
            }

        status_str = "completed" if status is True else ("failed" if status is False else status)

        body = {
            "transactionId": transaction_id,
            "partitionId": partition_id,
            "status": status_str,
            "error": ctx.get("error"),
            "consumerGroup": ctx.get("group"),
        }

        if lease_id:
            body["leaseId"] = lease_id

        try:
            ack_route = RouteHint(
                lease_id=lease_id or "",
                partition_id=partition_id or "",
            )
            result = await self._http_client.post("/api/v1/ack", body, route=ack_route)

            # Server returns an array with single element for single ACK
            if isinstance(result, list):
                if result and len(result) > 0:
                    first_result = result[0]
                    if first_result.get("success"):
                        logger.log("Queen.ack", {"type": "single", "transaction_id": transaction_id, "success": True})
                        return {"success": True, **first_result}
                    else:
                        error = first_result.get("error", "ACK failed")
                        logger.error("Queen.ack", {"type": "single", "transaction_id": transaction_id, "error": error})
                        return {"success": False, "error": error}
                return {"success": True}
            
            # Handle dict response (error case)
            if isinstance(result, dict) and result.get("error"):
                logger.error("Queen.ack", {"type": "single", "transaction_id": transaction_id, "error": result["error"]})
                return {"success": False, "error": result["error"]}

            logger.log("Queen.ack", {"type": "single", "transaction_id": transaction_id, "success": True})
            return {"success": True, **result} if result else {"success": True}
        except Exception as error:
            logger.error("Queen.ack", {"type": "single", "transaction_id": transaction_id, "error": str(error)})
            return {"success": False, "error": str(error)}

    # ===========================
    # Lease Renewal API
    # ===========================

    async def renew(self, message_or_lease_id: Union[str, Any, List[Any]]) -> Union[Dict[str, Any], List[Dict[str, Any]]]:
        """
        Renew lease for one or more messages

        Args:
            message_or_lease_id: Lease ID, message, or list of messages

        Returns:
            One result per distinct lease, {leaseId, success, newExpiresAt,
            renewed, error}, or a list of them when given a list. success is
            False when the broker extended nothing: the lease expired, was
            released by an ack or nack, or does not exist.
        """
        lease_ids: List[str] = []

        if isinstance(message_or_lease_id, str):
            lease_ids = [message_or_lease_id]
        elif isinstance(message_or_lease_id, list):
            lease_ids = [
                item if isinstance(item, str) else item.get("leaseId")
                for item in message_or_lease_id
                if isinstance(item, str) or item.get("leaseId")
            ]
        elif isinstance(message_or_lease_id, dict):
            lease_id = message_or_lease_id.get("leaseId")
            if lease_id:
                lease_ids = [lease_id]

        # Dedupe: with v4 multi-partition pop, all messages in one batch share
        # the same leaseId (one renew call extends the lease of every claimed
        # partition). dict.fromkeys preserves insertion order.
        lease_ids = list(dict.fromkeys(lease_ids))

        if not lease_ids:
            logger.warn("Queen.renew", "No valid lease IDs found for renewal")
            return {"success": False, "error": "No valid lease IDs found for renewal"}

        logger.log("Queen.renew", {"count": len(lease_ids)})

        results = []
        for lease_id in lease_ids:
            try:
                result = await self._http_client.post(
                    f"/api/v1/lease/{lease_id}/extend",
                    {},
                    route=RouteHint(lease_id=lease_id),
                )
                outcome = _parse_renew_result(result, lease_id)
                results.append(outcome)
                if outcome["success"]:
                    logger.log(
                        "Queen.renew",
                        {"lease_id": lease_id, "success": True, "renewed": outcome.get("renewed")},
                    )
                else:
                    logger.error("Queen.renew", {"lease_id": lease_id, "error": outcome["error"]})
            except Exception as error:
                results.append({"leaseId": lease_id, "success": False, "error": str(error)})
                logger.error("Queen.renew", {"lease_id": lease_id, "error": str(error)})

        logger.log("Queen.renew", {"total": len(results), "successful": sum(1 for r in results if r["success"])})
        return results if isinstance(message_or_lease_id, list) else results[0]

    # ===========================
    # Buffer Management API
    # ===========================

    async def flush_all_buffers(self) -> None:
        """Flush all buffered messages"""
        logger.log("Queen.flushAllBuffers", "Starting flush of all buffers")
        await self._buffer_manager.flush_all_buffers()
        logger.log("Queen.flushAllBuffers", "Completed")

    def get_buffer_stats(self) -> Dict[str, Any]:
        """
        Get buffer statistics

        Returns:
            Buffer stats
        """
        stats = self._buffer_manager.get_stats()
        logger.log("Queen.getBufferStats", stats)
        return stats

    # ===========================
    # Consumer Group Management
    # ===========================

    async def delete_consumer_group(self, consumer_group: str, delete_metadata: bool = True) -> Dict[str, Any]:
        """
        Delete a consumer group and optionally its subscription metadata

        Args:
            consumer_group: Consumer group name
            delete_metadata: Whether to delete subscription metadata (default: True)

        Returns:
            Server response
        """
        logger.log("Queen.deleteConsumerGroup", {"consumer_group": consumer_group, "delete_metadata": delete_metadata})

        url = f"/api/v1/consumer-groups/{quote(consumer_group)}?deleteMetadata={str(delete_metadata).lower()}"
        response = await self._http_client.delete(url)

        logger.log("Queen.deleteConsumerGroup", {"success": True, "consumer_group": consumer_group})
        return response or {"success": True}

    async def update_consumer_group_timestamp(
        self, consumer_group: str, timestamp: str
    ) -> Dict[str, Any]:
        """
        Update subscription timestamp for a consumer group

        Args:
            consumer_group: Consumer group name
            timestamp: New subscription timestamp (ISO 8601)

        Returns:
            Server response
        """
        logger.log("Queen.updateConsumerGroupTimestamp", {"consumer_group": consumer_group, "timestamp": timestamp})

        url = f"/api/v1/consumer-groups/{quote(consumer_group)}/subscription"
        response = await self._http_client.post(url, {"subscriptionTimestamp": timestamp})

        logger.log("Queen.updateConsumerGroupTimestamp", {"success": True, "consumer_group": consumer_group})
        return response or {"success": True}


    # ===========================
    # Graceful Shutdown
    # ===========================

    async def close(self) -> None:
        """Gracefully shutdown the client"""
        logger.log("Queen.close", "Starting shutdown")
        print("Closing Queen client...")

        # Flush all buffers, under a deadline. The drain retries a failed batch
        # for as long as it is alive rather than dropping it, so an unreachable
        # broker would otherwise keep this coroutine here forever; the timeout
        # cancels the drains (each one re-queues its in-flight batch on the way
        # out) and the count below says what never made it.
        try:
            await asyncio.wait_for(
                self._buffer_manager.flush_all_buffers(), CLOSE_FLUSH_TIMEOUT_SECONDS
            )
            logger.log("Queen.close", "All buffers flushed")
            print("All buffers flushed")
        except asyncio.TimeoutError:
            unsent = self._buffer_manager.get_stats()["totalBufferedMessages"]
            logger.error(
                "Queen.close",
                {
                    "phase": "buffer-flush",
                    "status": "timed-out",
                    "timeout_seconds": CLOSE_FLUSH_TIMEOUT_SECONDS,
                    "unsent_messages": unsent,
                },
            )
            print(f"Gave up flushing buffers after {CLOSE_FLUSH_TIMEOUT_SECONDS}s: {unsent} message(s) not sent")
        except Exception as error:
            logger.error("Queen.close", {"error": str(error), "phase": "buffer-flush"})
            print(f"Error flushing buffers: {error}")

        # Cleanup buffer manager. Awaited: stopping a buffer has to wake the
        # producers parked on its backpressure bound, and that wake needs the
        # event loop (asyncio.Condition.notify_all is only callable while
        # holding the condition's lock). Skipping the await would leave a
        # blocked push hanging forever on a client that is already closed.
        await self._buffer_manager.cleanup()

        # Give back the locks this client's handles still hold, so the next
        # holder does not wait out their lifetime. Best effort: one that cannot
        # be released expires by itself.
        if self._locks is not None:
            try:
                released = await self._locks.release_all()
                if released:
                    logger.log("Queen.close", {"locks_released": released})
            except Exception as error:  # noqa: BLE001
                logger.warn("Queen.close", {"error": str(error), "phase": "lock-release"})

        # Close HTTP client
        await self._http_client.close()

        # Remove shutdown handlers
        for cleanup in self._shutdown_handlers:
            cleanup()
        self._shutdown_handlers = []

        logger.log("Queen.close", "Client closed successfully")
        print("Queen client closed")

    # ===========================
    # Context Manager Support
    # ===========================

    async def __aenter__(self) -> "Queen":
        """Support async context manager"""
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Cleanup on context exit"""
        await self.close()

