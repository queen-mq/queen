"""
HTTP client with retry, load balancing, and failover support
"""

import asyncio
import math
import random
from typing import Any, Callable, Dict, Mapping, Optional, Tuple, Union
import httpx

from ..errors import TokenSourceError
from ..utils import logger
from ..utils.token_source import BearerToken, as_token_source
from . import zstd
from .load_balancer import LoadBalancer
from .namespace_router import (
    ROUTES_PATH,
    WRONG_GROUP_CODE,
    NamespaceRouter,
    NamespaceRoutingConfig,
    RouteHint,
)
from .pop_frames import decode_pop_frames, is_pop_frames
from .push_binary import (
    PUSH_BINARY_CONTENT_TYPE,
    binary_push_body,
    restore_result_order,
    transaction_frames,
)

# A request body: JSON to encode, or bytes sent as they are (the binary push body).
_Body = Optional[Union[Dict[str, Any], bytes]]


# How long a node has to answer the router's question whether it is reachable.
_PROBE_TIMEOUT_MILLIS = 5000


class HttpClient:
    """HTTP client with retry, load balancing, and failover support"""

    def __init__(
        self,
        *,
        base_url: Optional[str] = None,
        load_balancer: Optional[LoadBalancer] = None,
        timeout_millis: int = 30000,
        retry_attempts: int = 3,
        retry_delay_millis: int = 1000,
        enable_failover: bool = True,
        bearer_token: Optional[BearerToken] = None,
        headers: Optional[Dict[str, str]] = None,
        retry_429: Optional[Dict[str, Any]] = None,
        transport: Optional[httpx.BaseTransport] = None,
        binary_push: bool = False,
        push_compression: bool = False,
        framed_pop: bool = False,
        namespace_routing: Optional[Union[NamespaceRoutingConfig, Mapping[str, Any]]] = None,
        health_retry_after_millis: int = 5000,
    ):
        """
        Initialize HTTP client

        Args:
            base_url: Base URL for single server
            load_balancer: LoadBalancer instance for multiple servers
            timeout_millis: Request timeout in milliseconds
            retry_attempts: Number of retry attempts
            retry_delay_millis: Initial retry delay (exponential backoff)
            enable_failover: Enable automatic failover
            bearer_token: The credential: a fixed string, or a function
                (plain or coroutine) that fetches a token, called again before
                a client token expires and after a 401
                (queen/utils/token_source.py). A TokenSource given here is
                shared: the Queen client hands one to every client it makes.
            headers: Custom headers to include in every request
            retry_429: Backoff policy for HTTP 429 (rate limited) responses,
                separate from retry_attempts/retry_delay_millis above. See
                queen.types.Retry429Config for the shape and defaults.
                max_attempts defaults to 10 for ordinary requests; a
                long-poll pop (retry_kind="pop") retries unboundedly unless
                max_attempts is set here, in which case it applies to both.
                PLAN_QUEEN_PROXY_CLOUD.md §4/§9 (client 429 backoff, B4).
            transport: Optional httpx transport override (e.g.
                httpx.MockTransport) for tests -- no broker/network required.
                None uses httpx's normal transport.
            binary_push: A push to /api/v1/push goes out as the binary push
                body (push_binary.py) instead of JSON. It needs a broker that
                accepts that body. Items with a trace id stay JSON.
            push_compression: With binary_push: the messages are framed as the
                broker stores them and each partition's batch is
                zstd-compressed once, here; the broker keeps those bytes as
                they are. The client then mints the message ids. A
                transaction that pushes sends its pushes the same way (the
                binary transaction body), and the rest of the bundle as JSON
                in front of them.
            framed_pop: Pops ask the broker for the messages as the stored
                records (frames=true) and unpack them here (pop_frames.py). A
                broker that does not know the parameter answers JSON, which is
                read as always.
        """
        self._base_url = base_url
        self._load_balancer = load_balancer
        self._timeout_millis = timeout_millis
        self._retry_attempts = retry_attempts
        self._retry_delay_millis = retry_delay_millis
        self._enable_failover = enable_failover
        # Asked for on every attempt, not baked into the default headers: a
        # function's token changes while the client lives.
        self._token_source = as_token_source(bearer_token)
        # A custom Authorization header outranks bearer_token, as it always
        # has. Next to a token function it would be two answers to one
        # question, and the function's tokens would never be sent.
        self._auth_in_headers = any(name.lower() == "authorization" for name in (headers or {}))
        if self._auth_in_headers and self._token_source.refreshable:
            raise ValueError(
                "bearer_token is a token function and headers set Authorization too: set one"
            )
        self._retry_429: Dict[str, Any] = dict(retry_429) if retry_429 else {}
        self._binary_push = binary_push is True
        self._push_compression = push_compression is True
        self._framed_pop = framed_pop is True
        if self._framed_pop or (self._binary_push and self._push_compression):
            # Both need zstd: say so now, not at the first compressed record.
            zstd.require()

        # Create httpx.AsyncClient (persistent connection pool)
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_millis / 1000.0),
            limits=httpx.Limits(max_keepalive_connections=10, max_connections=100),
            headers=dict(headers) if headers else {},
            transport=transport,
        )

        # Wire NamespaceRouter when load balancing strategy is "namespace"
        if (
            self._load_balancer is not None
            and self._load_balancer.get_strategy() == "namespace"
            and self._load_balancer.namespace_router is None
        ):
            nr_cfg = NamespaceRoutingConfig.from_value(namespace_routing)
            suspect_ms = (
                nr_cfg.suspect_millis
                if (nr_cfg.suspect_millis is not None and nr_cfg.suspect_millis > 0)
                else health_retry_after_millis
            )
            router = NamespaceRouter(
                urls=self._load_balancer.get_all_urls(),
                fetch=self._fetch_routes,
                probe=self._fetch_routes_from,
                config=nr_cfg,
                suspect_millis=suspect_ms,
            )
            # It starts by itself, at the first answer that names a sub-cluster.
            self._load_balancer.set_namespace_router(router)

        logger.log(
            "HttpClient.constructor",
            {
                "has_load_balancer": load_balancer is not None,
                "base_url": base_url or "load-balanced",
                "timeout_millis": timeout_millis,
                "retry_attempts": retry_attempts,
                "enable_failover": enable_failover,
                "has_auth": self._token_source.configured or self._auth_in_headers,
                "custom_headers": len(headers) if headers else 0,
                "retry_429": self._retry_429,
            },
        )

    async def _fetch_routes(self) -> Any:
        """Read the broker's routing map from any configured node (no route hint)."""
        return await self._request_with_failover("GET", ROUTES_PATH, None, None, None, None)

    async def _fetch_routes_from(self, base_url: str) -> Any:
        """Read the routing map from the node at ``base_url``, once: the
        router's question whether this client reaches it."""
        token = await self._token_source.get()
        return await self._execute_request(
            base_url + ROUTES_PATH, "GET", None, _PROBE_TIMEOUT_MILLIS, token, quiet=True
        )

    def _retry429_policy_for(self, retry_kind: Optional[str]) -> Tuple[Optional[int], int, int]:
        """Resolve the effective 429 retry policy for a request kind.

        - "pop": long-poll pop (wait=True). Unbounded attempts (None) by
          default -- the long-poll loop is meant to keep waiting through
          transient rate limiting -- unless retry_429["max_attempts"] was
          explicitly configured.
        - anything else (push, admin calls, non-waiting pop, ...): bounded,
          defaults to 10 attempts.

        base_ms/cap_ms always default to 500/30000 and apply to both kinds.
        Returns (max_attempts_or_None, base_ms, cap_ms).
        """
        cfg = self._retry_429 or {}
        base_ms = cfg.get("base_ms", 500)
        cap_ms = cfg.get("cap_ms", 30000)
        configured_max = cfg.get("max_attempts")
        if configured_max is not None:
            max_attempts = configured_max
        else:
            max_attempts = None if retry_kind == "pop" else 10
        return max_attempts, base_ms, cap_ms

    @staticmethod
    def _compute_retry429_delay(
        attempt_index: int,
        retry_after_seconds: Optional[float],
        base_ms: int,
        cap_ms: int,
    ) -> float:
        """Delay (seconds, for asyncio.sleep) before the next 429 retry.

        Honors Retry-After (seconds) when the server sent one, with +-20%
        jitter to avoid a synchronized thundering herd; otherwise falls back
        to exponential backoff (base_ms * 2^attempt, capped at cap_ms), also
        jittered +-20%.
        """
        if retry_after_seconds is not None and retry_after_seconds >= 0:
            delay_ms = retry_after_seconds * 1000.0
        else:
            delay_ms = min(cap_ms, base_ms * (2 ** attempt_index))
        jitter_multiplier = 1 + random.uniform(-0.2, 0.2)
        return max(0.0, (delay_ms * jitter_multiplier) / 1000.0)

    async def _execute_with_retry429(
        self,
        url: str,
        method: str,
        body: _Body,
        request_timeout_millis: Optional[int],
        retry_kind: Optional[str],
        observe: Optional[Callable[[Mapping[str, str]], None]] = None,
    ) -> Any:
        """Run a single logical request against one URL, transparently
        retrying HTTP 429 responses with backoff until the policy for
        `retry_kind` is exhausted (or never, for an unbounded pop policy).
        Any other exception is raised straight through -- 429 is the only
        status this layer treats as retryable; 5xx/network retry and
        cross-backend failover are the caller's job. With a token function a
        401 is also sent again, once, with a new token: see below.
        """
        max_attempts, base_ms, cap_ms = self._retry429_policy_for(retry_kind)
        tries = 0
        refreshed = False
        while True:
            tries += 1
            token = await self._token_source.get()
            try:
                return await self._execute_request(
                    url, method, body, request_timeout_millis, token, observe
                )
            except httpx.HTTPStatusError as error:
                # A token the broker no longer takes (expired, or its key
                # changed): with a token function, one new token and the
                # request once more. It counts as no attempt; a second 401 is
                # the caller's.
                if (
                    error.response.status_code == 401
                    and self._token_source.refreshable
                    and not refreshed
                ):
                    refreshed = True
                    tries -= 1
                    logger.warn(
                        "HttpClient.refreshToken",
                        {"method": method, "url": url, "code": getattr(error, "code", None)},
                    )
                    await self._token_source.get(failed=token)
                    continue
                if error.response.status_code != 429:
                    raise

                if max_attempts is not None and tries >= max_attempts:
                    logger.error(
                        "HttpClient.retry429",
                        {
                            "method": method,
                            "url": url,
                            "error": "max 429 attempts exhausted",
                            "attempts": tries,
                            "code": getattr(error, "code", None),
                        },
                    )
                    raise

                delay = self._compute_retry429_delay(
                    tries - 1, getattr(error, "retry_after_seconds", None), base_ms, cap_ms
                )
                logger.warn(
                    "HttpClient.retry429",
                    {
                        "method": method,
                        "url": url,
                        "attempt": tries,
                        "retry_kind": retry_kind or "default",
                        "next_delay_s": delay,
                        "retry_after_seconds": getattr(error, "retry_after_seconds", None),
                        "code": getattr(error, "code", None),
                    },
                )
                await asyncio.sleep(delay)

    async def get(
        self,
        path: str,
        request_timeout_millis: Optional[int] = None,
        affinity_key: Optional[str] = None,
        *,
        retry_kind: Optional[str] = None,
        route: Optional[RouteHint] = None,
        no_failover_retry: bool = False,
    ) -> Any:
        """GET request.

        retry_kind: pass "pop" for long-poll (wait=True) pop requests to get
        the unbounded-with-backoff 429 policy; omit for everything else
        (push, admin calls, non-waiting pop), which get the bounded default
        (10 attempts).
        """
        if self._framed_pop and path.startswith("/api/v1/pop"):
            path += ("&" if "?" in path else "?") + "frames=true"
        return await self._request_with_failover(
            "GET",
            path,
            None,
            request_timeout_millis,
            affinity_key,
            retry_kind,
            route=route,
            no_failover_retry=no_failover_retry,
        )

    async def post(
        self,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        request_timeout_millis: Optional[int] = None,
        affinity_key: Optional[str] = None,
        *,
        retry_kind: Optional[str] = None,
        route: Optional[RouteHint] = None,
        no_failover_retry: bool = False,
    ) -> Any:
        """POST request"""
        wire: _Body = body
        if self._binary_push and path == "/api/v1/push" and isinstance(body, dict):
            items = body.get("items")
            if isinstance(items, list):
                # Encoded once, before any retry: every attempt sends the same
                # bytes (with push_compression, the same message ids). None =
                # an item the binary body does not carry, and the push stays
                # JSON.
                wire = binary_push_body(items, self._push_compression) or body
        if self._binary_push and self._push_compression and path == "/api/v1/transaction":
            # The pushes of a bundle as frames built and compressed here, the
            # rest of it as the JSON head in front of them. None = no push, or
            # one the binary body does not carry: the bundle stays JSON.
            framed = transaction_frames(body)
            if framed is not None:
                answer = await self._request_with_failover(
                    "POST",
                    path,
                    framed[0],
                    request_timeout_millis,
                    affinity_key,
                    retry_kind,
                    route=route,
                    no_failover_retry=no_failover_retry,
                )
                # The broker answers the head's operations before the pushes:
                # the caller gets the results in the order of its own
                # operations.
                restore_result_order(answer, framed[1])
                return answer
        return await self._request_with_failover(
            "POST",
            path,
            wire,
            request_timeout_millis,
            affinity_key,
            retry_kind,
            route=route,
            no_failover_retry=no_failover_retry,
        )

    async def put(
        self,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        request_timeout_millis: Optional[int] = None,
        affinity_key: Optional[str] = None,
        *,
        retry_kind: Optional[str] = None,
        route: Optional[RouteHint] = None,
        no_failover_retry: bool = False,
    ) -> Any:
        """PUT request"""
        return await self._request_with_failover(
            "PUT",
            path,
            body,
            request_timeout_millis,
            affinity_key,
            retry_kind,
            route=route,
            no_failover_retry=no_failover_retry,
        )

    async def delete(
        self,
        path: str,
        request_timeout_millis: Optional[int] = None,
        affinity_key: Optional[str] = None,
        *,
        retry_kind: Optional[str] = None,
        route: Optional[RouteHint] = None,
        no_failover_retry: bool = False,
    ) -> Any:
        """DELETE request"""
        return await self._request_with_failover(
            "DELETE",
            path,
            None,
            request_timeout_millis,
            affinity_key,
            retry_kind,
            route=route,
            no_failover_retry=no_failover_retry,
        )

    async def _execute_request(
        self,
        url: str,
        method: str,
        body: _Body,
        request_timeout_millis: Optional[int],
        token: Optional[str] = None,
        observe: Optional[Callable[[Mapping[str, str]], None]] = None,
        quiet: bool = False,
    ) -> Any:
        """Execute single HTTP request, with `token` as its bearer credential"""
        log_failure = logger.log if quiet else logger.error
        effective_timeout = request_timeout_millis or self._timeout_millis
        logger.log(
            "HttpClient.request",
            {"method": method, "url": url, "has_body": body is not None, "timeout": effective_timeout},
        )

        try:
            # Set timeout for this specific request
            timeout = httpx.Timeout(effective_timeout / 1000.0)

            # Prepare request
            kwargs: Dict[str, Any] = {
                "method": method,
                "url": url,
                "timeout": timeout,
            }

            request_headers: Dict[str, str] = {}
            if token and not self._auth_in_headers:
                request_headers["Authorization"] = f"Bearer {token}"
            if isinstance(body, bytes):
                # Already encoded (the binary push body): sent as it is.
                kwargs["content"] = body
                request_headers["Content-Type"] = PUSH_BINARY_CONTENT_TYPE
            elif body:
                kwargs["json"] = body
            if request_headers:
                kwargs["headers"] = request_headers

            response = await self._client.request(**kwargs)
            if observe is not None:
                observe(response.headers)
            elif self._load_balancer is not None:
                self._load_balancer.wake_router(response.headers)

            logger.log("HttpClient.response", {"method": method, "url": url, "status": response.status_code})

            # Handle 204 No Content
            if response.status_code == 204:
                return None

            # Handle errors
            if not response.is_success:
                error_msg = f"HTTP {response.status_code}: {response.reason_phrase}"
                code: Optional[str] = None
                parsed_body: Optional[Dict[str, Any]] = None
                try:
                    text = response.text
                    if text:
                        body_data = response.json()
                        error_msg = body_data.get("error", error_msg)
                        code = body_data.get("code")
                        if isinstance(body_data, dict):
                            parsed_body = body_data
                except Exception:
                    pass

                log_failure(
                    "HttpClient.request",
                    {"method": method, "url": url, "status": response.status_code, "error": error_msg, "code": code},
                )
                error = httpx.HTTPStatusError(error_msg, request=response.request, response=response)
                # Proxy error contract: 429 {"error", "code": "rate_limited" |
                # "quota_exceeded"} with Retry-After (seconds); 403 {"error",
                # "code": "cluster_suspended" | "storage_quota_exceeded" |
                # "feature_gated" | "forbidden"}. These attributes are always
                # set (code may be None) so callers can branch without
                # string-matching the message.
                error.code = code  # type: ignore[attr-defined]
                # The status, and the whole answer for a caller that reads more
                # than the code: a feed read refused by a leader (421
                # feed_on_leader) names the followers to ask.
                error.status = response.status_code  # type: ignore[attr-defined]
                error.body = parsed_body  # type: ignore[attr-defined]
                # Retry-After is read on every error, not only a 429: the
                # broker also sends it (1 s) with each 503 it means to be
                # retried (no leader, a leader change, an elapsed deadline),
                # and consume() waits that long before its next pop. None when
                # absent or not a finite number of seconds.
                error.retry_after_seconds = None  # type: ignore[attr-defined]
                retry_after = response.headers.get("retry-after")
                if retry_after is not None:
                    try:
                        seconds = float(retry_after)
                        if math.isfinite(seconds):
                            error.retry_after_seconds = seconds  # type: ignore[attr-defined]
                    except (TypeError, ValueError):
                        pass
                raise error

            # Parse successful response
            # A pop that asked for frames: its first bytes say which answer
            # came back, whatever a proxy made of the Content-Type on the way.
            # The framed one is unpacked into the dict the JSON answer parses
            # to, so its readers do not tell the two apart; a JSON one (a
            # broker that does not know the parameter) is read as always.
            if self._framed_pop and is_pop_frames(response.content):
                return decode_pop_frames(response.content)

            content_type = response.headers.get("content-type", "")
            content_length = response.headers.get("content-length", "")

            if (
                not content_type
                or "application/json" not in content_type
                or content_length == "0"
            ):
                text = response.text
                if not text:
                    return None
                try:
                    return response.json()
                except Exception:
                    return None

            return response.json()

        except httpx.TimeoutException as e:
            log_failure(
                "HttpClient.request",
                {"method": method, "url": url, "error": "timeout", "timeout": effective_timeout},
            )
            raise
        except Exception as e:
            log_failure("HttpClient.request", {"method": method, "url": url, "error": str(e)})
            raise

    def _handle_routed_error(self, base_url: str, error: Exception) -> None:
        if self._load_balancer is None:
            return
        if isinstance(error, httpx.HTTPStatusError):
            status = error.response.status_code
            if 400 <= status < 500:
                if getattr(error, "code", None) == WRONG_GROUP_CODE:
                    self._load_balancer.route_failed(base_url, wrong_group=True)
            else:
                self._load_balancer.route_failed(base_url, wrong_group=False)
        else:
            self._load_balancer.route_failed(base_url, wrong_group=False)

    async def _request_once(
        self,
        method: str,
        path: str,
        body: _Body,
        request_timeout_millis: Optional[int],
        affinity_key: Optional[str],
        retry_kind: Optional[str] = None,
        route: Optional[RouteHint] = None,
    ) -> Any:
        """Execute a non-idempotent request exactly once against one backend
        (no outer 5xx/network retry or cross-backend failover)."""
        base_url = ""
        is_routed = False
        observe: Optional[Callable[[Mapping[str, str]], None]] = None
        if self._load_balancer is not None and route is not None:
            routed = self._load_balancer.route_url(route)
            if routed is not None:
                base_url, group = routed
                is_routed = True
                lb = self._load_balancer
                observe = lambda hdrs, b=base_url, g=group: lb.observe_route(b, g, hdrs)
        if not is_routed:
            base_url = self._get_url(affinity_key)
        try:
            result = await self._execute_with_retry429(
                base_url + path, method, body, request_timeout_millis, retry_kind, observe
            )
            if self._load_balancer is not None:
                self._load_balancer.mark_healthy(base_url)
            return result
        except TokenSourceError:
            raise
        except Exception as error:
            if is_routed:
                self._handle_routed_error(base_url, error)
            if self._load_balancer is not None:
                if isinstance(error, httpx.HTTPStatusError):
                    if error.response.status_code >= 500:
                        self._load_balancer.mark_unhealthy(base_url)
                elif isinstance(error, (httpx.NetworkError, httpx.TimeoutException)):
                    self._load_balancer.mark_unhealthy(base_url)
            raise

    async def _request_with_retry(
        self,
        method: str,
        path: str,
        body: _Body,
        request_timeout_millis: Optional[int],
        retry_kind: Optional[str] = None,
        *,
        affinity_key: Optional[str] = None,
        route: Optional[RouteHint] = None,
        first_error: Optional[Exception] = None,
    ) -> Any:
        """Execute request with retry logic. ``first_error``: the first attempt
        was made already, and failed with it."""
        last_error: Optional[Exception] = first_error

        for attempt in range(0 if first_error is None else 1, self._retry_attempts):
            if attempt > 0:
                delay = (self._retry_delay_millis / 1000.0) * (2 ** (attempt - 1))
                logger.warn(
                    "HttpClient.retry",
                    {
                        "method": method,
                        "path": path,
                        "attempt": attempt,
                        "delay": delay,
                        "error": str(last_error),
                    },
                )
                await asyncio.sleep(delay)
            base_url = ""
            is_routed = False
            observe: Optional[Callable[[Mapping[str, str]], None]] = None
            if attempt == 0 and self._load_balancer is not None and route is not None:
                routed = self._load_balancer.route_url(route)
                if routed is not None:
                    base_url, group = routed
                    is_routed = True
                    lb = self._load_balancer
                    observe = lambda hdrs, b=base_url, g=group: lb.observe_route(b, g, hdrs)
            if not is_routed:
                base_url = self._get_url(affinity_key)

            try:
                return await self._execute_with_retry429(
                    base_url + path, method, body, request_timeout_millis, retry_kind, observe
                )
            except TokenSourceError:
                # The token function failed and nothing was sent: another
                # attempt would only call it again.
                raise
            except Exception as error:
                last_error = error
                if is_routed:
                    self._handle_routed_error(base_url, error)

                # Don't retry on client errors (4xx)
                if isinstance(error, httpx.HTTPStatusError):
                    status = error.response.status_code
                    if 400 <= status < 500:
                        raise error

        logger.error(
            "HttpClient.retry",
            {"method": method, "path": path, "error": "Max retries exceeded", "attempts": self._retry_attempts},
        )
        if last_error:
            raise last_error
        raise Exception("Max retries exceeded")

    async def _request_with_failover(
        self,
        method: str,
        path: str,
        body: _Body,
        request_timeout_millis: Optional[int],
        affinity_key: Optional[str],
        retry_kind: Optional[str] = None,
        *,
        route: Optional[RouteHint] = None,
        no_failover_retry: bool = False,
    ) -> Any:
        """Execute request with failover logic"""
        if no_failover_retry:
            return await self._request_once(
                method, path, body, request_timeout_millis, affinity_key, retry_kind, route
            )

        if not self._load_balancer or not self._enable_failover:
            return await self._request_with_retry(
                method,
                path,
                body,
                request_timeout_millis,
                retry_kind,
                affinity_key=affinity_key,
                route=route,
            )

        urls = self._load_balancer.get_all_urls()
        attempted_urls = set()
        last_error: Optional[Exception] = None

        logger.log(
            "HttpClient.failover",
            {"method": method, "path": path, "total_servers": len(urls), "affinity_key": affinity_key},
        )

        # Under strategy="namespace", the first attempt of a routed request
        # goes to the node chosen by NamespaceRouter. Retries (if it fails
        # with 5xx or a transport error) fall through to configured URLs.
        if route is not None:
            routed = self._load_balancer.route_url(route)
            if routed is not None:
                base_url, group = routed
                attempted_urls.add(base_url)
                lb = self._load_balancer
                try:
                    result = await self._execute_with_retry429(
                        base_url + path,
                        method,
                        body,
                        request_timeout_millis,
                        retry_kind,
                        observe=lambda hdrs, b=base_url, g=group: lb.observe_route(b, g, hdrs),
                    )
                    self._load_balancer.mark_healthy(base_url)
                    return result
                except TokenSourceError:
                    raise
                except Exception as error:
                    last_error = error
                    self._handle_routed_error(base_url, error)
                    if isinstance(error, httpx.HTTPStatusError):
                        status = error.response.status_code
                        if status >= 500:
                            self._load_balancer.mark_unhealthy(base_url)
                    elif isinstance(error, (httpx.NetworkError, httpx.TimeoutException)):
                        self._load_balancer.mark_unhealthy(base_url)

                    logger.warn(
                        "HttpClient.failover",
                        {"url": base_url, "method": method, "path": path, "error": str(error)},
                    )
                    print(f"Request failed for {base_url}: {method} {path} - {error}")

                    if isinstance(error, httpx.HTTPStatusError):
                        status = error.response.status_code
                        if 400 <= status < 500:
                            raise error

        if len(urls) == 1:
            # One configured node, so no other to go to: it gets the attempts
            # and the waits a client of one node has always made.
            return await self._request_with_retry(
                method,
                path,
                body,
                request_timeout_millis,
                retry_kind,
                affinity_key=affinity_key,
                first_error=last_error if urls[0] in attempted_urls else None,
            )

        for _ in range(len(urls)):
            # Pass affinity key to load balancer for consistent routing
            url = self._load_balancer.get_next_url(affinity_key)

            if url in attempted_urls:
                continue

            attempted_urls.add(url)

            try:
                # 429s are retried in place (same backend, backoff-paced)
                # inside _execute_with_retry429 -- they are not a
                # backend-health signal, so they must not trigger failover
                # to a different server.
                result = await self._execute_with_retry429(
                    url + path, method, body, request_timeout_millis, retry_kind
                )

                # Mark backend as healthy on success
                self._load_balancer.mark_healthy(url)

                return result
            except TokenSourceError:
                # Nothing was sent: no backend failed, and none would do better.
                raise
            except Exception as error:
                last_error = error

                # Mark backend as unhealthy on failure (5xx or network errors)
                if isinstance(error, httpx.HTTPStatusError):
                    status = error.response.status_code
                    if status >= 500:
                        self._load_balancer.mark_unhealthy(url)
                elif isinstance(error, (httpx.NetworkError, httpx.TimeoutException)):
                    self._load_balancer.mark_unhealthy(url)

                logger.warn(
                    "HttpClient.failover", {"url": url, "method": method, "path": path, "error": str(error)}
                )
                print(f"Request failed for {url}: {method} {path} - {error}")

                # Don't retry on client errors (4xx)
                if isinstance(error, httpx.HTTPStatusError):
                    status = error.response.status_code
                    if 400 <= status < 500:
                        raise error

                # Continue to next server for server errors or network issues

        logger.error(
            "HttpClient.failover",
            {"method": method, "path": path, "error": "All servers failed", "attempted": len(attempted_urls)},
        )
        if last_error:
            raise last_error
        raise Exception("All servers failed")

    def _get_url(self, affinity_key: Optional[str] = None) -> str:
        """Get URL from load balancer or base URL"""
        if self._load_balancer:
            return self._load_balancer.get_next_url(affinity_key)
        return self._base_url or ""

    def get_load_balancer(self) -> Optional[LoadBalancer]:
        """Get load balancer instance"""
        return self._load_balancer

    async def close(self) -> None:
        """Close HTTP client and connection pool"""
        if self._load_balancer is not None:
            router = self._load_balancer.namespace_router
            if router is not None:
                await router.close()
        await self._client.aclose()

