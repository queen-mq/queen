"""
Routing by namespace (PLAN_NAMESPACES.md, "Clients that route by namespace").

A cluster with several raft groups (sub-clusters) keeps each namespace in one
group, and any node takes any request, forwarding it to the group that holds
its objects. A client that knows where everything lives sends each request
straight to a member (or the leader) of its namespace's group instead.

The broker publishes that map at ``GET /api/v1/namespaces``. Every answer the
router serves also carries headers naming the sub-cluster/group that served it
(``x-queen-sub-cluster`` / ``x-queen-group``) and its leader
(``x-queen-sub-cluster-leader`` / ``x-queen-group-leader``), so the client
notices a stale map or a failover on the answers themselves.

The rules match ``server/src/namespaces.rs``:
  * a lease id carries its group (``g<g>.<tail>`` for 1 <= g < 4096); untagged
    leases belong to the tenant's default group;
  * a partition id carries its group (group g >= 1 numbers its partitions from
    ``g << 40``); ids below the range belong to the tenant's default group;
  * a queue is in a namespace only when configured into one (listed in the
    map); every other queue is in the default namespace, in the default group,
    whatever its name;
  * a KV namespace is the namespace of the same name, except the broker's own
    (``queen-catalog``, ``queen-locks``, ``queen-cross``, ``queen-pg``,
    ``queen-feed`` -> default; ``queen-locks.<ns>``, ``queen-pg.<ns>``,
    ``queen-feed.<ns>`` -> ``<ns>``).

Lease precedence comes BEFORE partition id (broker Part 5 / ``1e88ed8c7``):
after a namespace moves back to the default group, its partitions still carry
their original group's high bits while its new leases are untagged and must
route to the default group.
"""

from __future__ import annotations

import asyncio
import json
import secrets
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple, Union
from urllib.parse import urlsplit

from ..utils import logger

ROUTES_PATH = "/api/v1/namespaces"
GROUP_HEADER = "x-queen-group"
GROUP_LEADER_HEADER = "x-queen-group-leader"
SUB_CLUSTER_HEADER = "x-queen-sub-cluster"
SUB_CLUSTER_LEADER_HEADER = "x-queen-sub-cluster-leader"
WRONG_GROUP_CODE = "wrong_group"

PID_GROUP_SHIFT = 40
MAX_GROUPS = 4096

_DEFAULT_KV_NAMESPACES = frozenset(
    ("queen-catalog", "queen-locks", "queen-cross", "queen-pg", "queen-feed")
)
_PREFIXED_KV_NAMESPACES = ("queen-locks.", "queen-pg.", "queen-feed.")


@dataclass
class RouteHint:
    """What a request names that the broker routes it by.

    Precedence (lease first):
      1. ``lease_id``
      2. ``partition_id``
      3. ``queue``
      4. ``namespace``
      5. ``kv_namespace``
      6. empty -> tenant's default group
    """

    partition_id: str = ""
    lease_id: str = ""
    queue: str = ""
    namespace: str = ""
    kv_namespace: str = ""

    def __post_init__(self) -> None:
        if self.partition_id is None:
            self.partition_id = ""
        elif not isinstance(self.partition_id, str):
            self.partition_id = str(self.partition_id)
        if self.lease_id is None:
            self.lease_id = ""
        if self.queue is None:
            self.queue = ""
        if self.namespace is None:
            self.namespace = ""
        if self.kv_namespace is None:
            self.kv_namespace = ""


@dataclass
class RouteNode:
    """One node of a raft group: its id, client address, and voter flag."""

    id: int
    address: str
    voter: bool = False


@dataclass
class GroupRoute:
    """One raft group's place in the routing map."""

    group: int
    leader: Optional[int] = None
    nodes: List[RouteNode] = field(default_factory=list)

    @property
    def has_leader(self) -> bool:
        return self.leader is not None


@dataclass
class RouteMap:
    """The broker's routing map for the client's tenant (``GET /api/v1/namespaces``)."""

    version: str
    default_group: int = 0
    namespaces: Dict[str, int] = field(default_factory=dict)
    queues: Dict[str, str] = field(default_factory=dict)
    groups: Dict[int, GroupRoute] = field(default_factory=dict)

    def group_of_namespace(self, ns: str) -> int:
        if ns and ns in self.namespaces:
            return self.namespaces[ns]
        return self.default_group

    def group_of(self, hint: RouteHint) -> int:
        """The raft group a request with ``hint`` goes to (lease first)."""
        if hint.lease_id:
            g = group_of_lease(hint.lease_id)
            return g if g is not None else self.default_group
        if hint.partition_id:
            g = group_of_partition_id(hint.partition_id)
            return g if g is not None else self.default_group
        if hint.queue:
            return self.group_of_namespace(self.queues.get(hint.queue, ""))
        if hint.namespace:
            return self.group_of_namespace(hint.namespace)
        if hint.kv_namespace:
            return self.group_of_namespace(namespace_of_kv(hint.kv_namespace))
        return self.default_group


def group_of_lease(lease: str) -> Optional[int]:
    """The group a lease id's tag (``g<g>.<tail>``) names, or ``None`` for an
    untagged/invalid lease (the tenant's default group's)."""
    if not isinstance(lease, str) or not lease.startswith("g"):
        return None
    rest = lease[1:]
    dot = rest.find(".")
    if dot <= 0:
        return None
    digits = rest[:dot]
    tail = rest[dot + 1 :]
    if (
        len(digits) > 4
        or digits[0] == "0"
        or not digits.isascii()
        or not digits.isdigit()
        or not tail
    ):
        return None
    g = int(digits)
    if g < 1 or g >= MAX_GROUPS:
        return None
    return g


def group_of_partition_id(pid: Union[str, int]) -> Optional[int]:
    """The group a decimal unsigned partition id names, or ``None`` for an id
    below every group's range (the tenant's default group's)."""
    if isinstance(pid, bool):
        return None
    if isinstance(pid, int):
        if pid < 0 or pid >= (1 << 64):
            return None
        n = pid
    elif isinstance(pid, str):
        s = pid.strip()
        if not s or not s.isascii() or not s.isdigit():
            return None
        n = int(s)
        if n >= (1 << 64):
            return None
    else:
        return None
    g = n >> PID_GROUP_SHIFT
    if g < 1 or g >= MAX_GROUPS:
        return None
    return g


def namespace_of_kv(kv_ns: str) -> str:
    """The Queen namespace a KV namespace belongs to (``""`` for default)."""
    if kv_ns in _DEFAULT_KV_NAMESPACES:
        return ""
    for prefix in _PREFIXED_KV_NAMESPACES:
        if kv_ns.startswith(prefix) and len(kv_ns) > len(prefix):
            return kv_ns[len(prefix) :]
    return kv_ns


def _read_group_field(item: Mapping[str, Any], where: str) -> int:
    val = item.get("subCluster")
    if val is None:
        val = item.get("group", 0)
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"routing map: invalid group/subCluster in {where}: {val!r}")
    return val


def parse_route_map(body: Union[bytes, bytearray, str, Mapping[str, Any]]) -> RouteMap:
    """Parse ``GET /api/v1/namespaces`` into a :class:`RouteMap`.

    Raises :class:`ValueError` on malformed JSON or an older broker response
    without a non-empty ``version`` string and a ``routes`` list.
    Accepts ``"subCluster"`` as an alias for ``"group"`` on ``namespaces[]``
    and ``routes[]`` (preferring ``"subCluster"`` when present).
    """
    if isinstance(body, (bytes, bytearray)):
        try:
            data = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as err:
            raise ValueError(f"routing map: {err}") from err
    elif isinstance(body, str):
        try:
            data = json.loads(body)
        except json.JSONDecodeError as err:
            raise ValueError(f"routing map: {err}") from err
    elif isinstance(body, Mapping):
        data = body
    else:
        raise ValueError(f"routing map: expected JSON object, got {type(body).__name__}")

    if not isinstance(data, Mapping):
        raise ValueError("routing map: expected JSON object")

    version = data.get("version")
    routes_raw = data.get("routes")
    if not isinstance(version, str) or not version or not isinstance(routes_raw, list):
        raise ValueError(
            "routing map: no version or no routes (a broker without the routing call)"
        )

    groups_info = data.get("groups")
    default_group = 0
    if isinstance(groups_info, Mapping):
        raw_default = groups_info.get("default", 0)
        if isinstance(raw_default, bool) or not isinstance(raw_default, int):
            raise ValueError(f"routing map: invalid groups.default: {raw_default!r}")
        default_group = raw_default

    namespaces: Dict[str, int] = {}
    for entry in data.get("namespaces") or []:
        if not isinstance(entry, Mapping):
            continue
        ns_name = entry.get("namespace")
        if isinstance(ns_name, str):
            namespaces[ns_name] = _read_group_field(entry, "namespaces")

    queues: Dict[str, str] = {}
    for entry in data.get("queues") or []:
        if not isinstance(entry, Mapping):
            continue
        q_name = entry.get("queue")
        ns_name = entry.get("namespace")
        if isinstance(q_name, str) and isinstance(ns_name, str):
            queues[q_name] = ns_name

    groups: Dict[int, GroupRoute] = {}
    for r in routes_raw:
        if not isinstance(r, Mapping):
            continue
        g = _read_group_field(r, "routes")
        raw_leader = r.get("leader")
        leader: Optional[int]
        if raw_leader is None:
            leader = None
        elif isinstance(raw_leader, bool) or not isinstance(raw_leader, int):
            raise ValueError(f"routing map: invalid leader in routes: {raw_leader!r}")
        else:
            leader = raw_leader
        nodes: List[RouteNode] = []
        for n in r.get("nodes") or []:
            if not isinstance(n, Mapping):
                continue
            raw_id = n.get("id")
            if isinstance(raw_id, bool) or not isinstance(raw_id, int):
                raise ValueError(f"routing map: invalid node id: {raw_id!r}")
            nodes.append(
                RouteNode(
                    id=raw_id,
                    address=str(n.get("address") or ""),
                    voter=bool(n.get("voter", False)),
                )
            )
        groups[g] = GroupRoute(group=g, leader=leader, nodes=nodes)

    return RouteMap(
        version=version,
        default_group=default_group,
        namespaces=namespaces,
        queues=queues,
        groups=groups,
    )


_CONFIG_KEY_MAP = {
    "refreshMillis": "refresh_millis",
    "minRefreshGapMillis": "min_refresh_gap_millis",
    "suspectMillis": "suspect_millis",
    "knownUrlsOnly": "known_urls_only",
    "knownURLsOnly": "known_urls_only",
    "leaderOnly": "leader_only",
}


@dataclass
class NamespaceRoutingConfig:
    """Configuration for ``load_balancing_strategy="namespace"``.

    Defaults to **sticky followers** (``members=True, followers=True,
    sticky=True``): each client sticks to one follower per group so leaders
    keep their CPU for raft replication while requests avoid cross-group hops.
    Set ``leader_only=True`` (or ``members=False``) to route directly to each
    group's leader.
    """

    refresh_millis: int = 60000
    min_refresh_gap_millis: int = 500
    suspect_millis: Optional[int] = None
    members: bool = True
    followers: bool = True
    sticky: bool = True
    seed: Optional[int] = None
    known_urls_only: bool = False
    leader_only: bool = False

    def __post_init__(self) -> None:
        if self.leader_only:
            self.members = False

    @classmethod
    def from_value(
        cls, value: Optional[Union["NamespaceRoutingConfig", Mapping[str, Any]]]
    ) -> "NamespaceRoutingConfig":
        if value is None:
            return cls()
        if isinstance(value, cls):
            return cls(
                refresh_millis=value.refresh_millis,
                min_refresh_gap_millis=value.min_refresh_gap_millis,
                suspect_millis=value.suspect_millis,
                members=value.members,
                followers=value.followers,
                sticky=value.sticky,
                seed=value.seed,
                known_urls_only=value.known_urls_only,
                leader_only=value.leader_only,
            )
        if isinstance(value, Mapping):
            kwargs: Dict[str, Any] = {}
            for k, v in value.items():
                if v is None and k != "seed":
                    continue
                mapped = _CONFIG_KEY_MAP.get(k, k)
                kwargs[mapped] = v
            return cls(**kwargs)
        raise TypeError(
            f"namespace_routing must be a NamespaceRoutingConfig or dict, got {type(value).__name__}"
        )


@dataclass
class _RouteState:
    m: RouteMap
    node_url: Dict[int, Dict[int, str]]
    leader: Dict[int, int]
    members: Dict[int, List[str]]
    followers: Dict[int, List[str]]


# A map read that failed is tried again this soon.
_READ_AGAIN_SECONDS = 5.0
# An address that never answers is asked again at least this often.
_MAX_ASK_AGAIN_SECONDS = 60.0


def _get_header(headers: Optional[Mapping[str, str]], *names: str) -> str:
    if not headers:
        return ""
    lowered: Optional[Dict[str, str]] = None
    for name in names:
        val = headers.get(name)
        if val is None:
            if lowered is None:
                lowered = {k.lower(): v for k, v in headers.items()}
            val = lowered.get(name.lower())
        if val is not None:
            s = str(val).strip()
            if s:
                return s
    return ""


class NamespaceRouter:
    """Routes requests by namespace using the broker's routing map.

    The router sleeps until an answer names the sub-cluster that served it
    (:meth:`wake`). A cluster without sub-clusters, or a proxy, never does: the
    client then sends no request of its own. :meth:`start` starts it by hand,
    :meth:`close` stops it.

    The map names each node by the address the cluster uses inside, which a
    client outside its network may not reach. No request ever waits for such an
    address: with ``probe`` it is asked in the background, and used once it has
    answered. Until then requests go to the configured URLs.
    """

    def __init__(
        self,
        urls: Sequence[str],
        fetch: Optional[Callable[[], Awaitable[Any]]],
        config: Optional[Union[NamespaceRoutingConfig, Mapping[str, Any]]] = None,
        *,
        probe: Optional[Callable[[str], Awaitable[Any]]] = None,
        refresh_millis: Optional[int] = None,
        min_refresh_gap_millis: Optional[int] = None,
        suspect_millis: Optional[int] = None,
        members: Optional[bool] = None,
        followers: Optional[bool] = None,
        sticky: Optional[bool] = None,
        seed: Optional[int] = None,
        known_urls_only: Optional[bool] = None,
        leader_only: Optional[bool] = None,
    ) -> None:
        cfg = NamespaceRoutingConfig.from_value(config)
        if refresh_millis is not None:
            cfg.refresh_millis = refresh_millis
        if min_refresh_gap_millis is not None:
            cfg.min_refresh_gap_millis = min_refresh_gap_millis
        if suspect_millis is not None:
            cfg.suspect_millis = suspect_millis
        if members is not None:
            cfg.members = members
        if followers is not None:
            cfg.followers = followers
        if sticky is not None:
            cfg.sticky = sticky
        if seed is not None:
            cfg.seed = seed
        if known_urls_only is not None:
            cfg.known_urls_only = known_urls_only
        if leader_only is not None:
            cfg.leader_only = leader_only
        if cfg.leader_only:
            cfg.members = False

        self._fetch = fetch
        # Reads the map from the node at one URL, once.
        self._probe = probe
        self._refresh_millis = cfg.refresh_millis if cfg.refresh_millis > 0 else 60000
        self._min_refresh_gap_millis = (
            cfg.min_refresh_gap_millis if cfg.min_refresh_gap_millis > 0 else 500
        )
        self._suspect_millis = (
            cfg.suspect_millis if (cfg.suspect_millis is not None and cfg.suspect_millis > 0) else 5000
        )
        self._members = bool(cfg.members)
        self._followers = bool(cfg.followers)
        self._sticky = bool(cfg.sticky)
        self._known_urls_only = bool(cfg.known_urls_only)
        self._seed = cfg.seed if cfg.seed is not None else secrets.randbits(64)
        self._rr = 0

        self._seeds: Dict[str, str] = {}
        self._scheme = "http"
        for i, raw in enumerate(urls):
            cleaned = raw.rstrip("/")
            parsed = urlsplit(cleaned)
            host = parsed.netloc.rsplit("@", 1)[-1]
            if not host:
                continue
            if i == 0 and parsed.scheme:
                self._scheme = parsed.scheme
            if host not in self._seeds:
                self._seeds[host] = cleaned
        self._seed_urls = set(self._seeds.values())

        self._state: Optional[_RouteState] = None
        # url -> (not used before, how often in a row it did not answer)
        self._suspects: Dict[str, Tuple[float, int]] = {}
        # The nodes the map named that have answered this client, and those being asked
        self._reached: Set[str] = set()
        self._asking: Dict[str, "asyncio.Task[None]"] = {}
        self._reads = 0
        self._task: Optional["asyncio.Task[None]"] = None
        self._kick: Optional[asyncio.Event] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._pending_kick = False
        self._closed = False

    def start(self) -> None:
        """Start the background refresh loop if an event loop is running."""
        if self._closed or (self._task is not None and not self._task.done()):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._task = loop.create_task(self._loop())

    def wake(self, headers: Optional[Mapping[str, str]]) -> None:
        """Look at the headers of any answer: the first one that names a
        sub-cluster starts the router."""
        if self._closed or (self._task is not None and not self._task.done()):
            return
        if _get_header(headers, SUB_CLUSTER_HEADER, GROUP_HEADER):
            self.start()

    async def close(self) -> None:
        """Stop the background refresh loop and cancel its task cleanly."""
        self._closed = True
        if self._stop_event is not None:
            self._stop_event.set()
        task, self._task = self._task, None
        for running in [task, *self._asking.values()]:
            if running is not None and not running.done():
                running.cancel()
                try:
                    await running
                except asyncio.CancelledError:
                    pass

    @property
    def map(self) -> Optional[RouteMap]:
        """The current routing map, or ``None`` before the first successful read."""
        st = self._state
        return st.m if st is not None else None

    @property
    def reads(self) -> int:
        """Number of completed successful reads of the routing map."""
        return self._reads

    async def refresh(self) -> RouteMap:
        """Read the routing map now. A failed read keeps any existing map."""
        if self._fetch is None:
            raise ValueError("routing map: no fetch")
        body = await self._fetch()
        m = parse_route_map(body)
        st = self._derive(m)
        old = self._state
        self._state = st
        # A node that left the cluster: another one may get its address.
        named = {u for urls in st.members.values() for u in urls}
        self._reached &= named
        self._suspects = {u: v for u, v in self._suspects.items() if u in named}
        self._reads += 1
        if old is None or old.m.version != m.version:
            logger.log(
                "NamespaceRouter.map",
                {"version": m.version, "groups": len(m.groups)},
            )
        return m

    def _url_of(self, address: str) -> str:
        if not address:
            return ""
        cleaned = address.rstrip("/")
        if cleaned.startswith(("http://", "https://")):
            host = urlsplit(cleaned).netloc.rsplit("@", 1)[-1]
            if host in self._seeds:
                return self._seeds[host]
            if self._known_urls_only:
                return ""
            return cleaned
        if cleaned in self._seeds:
            return self._seeds[cleaned]
        if self._known_urls_only:
            return ""
        return f"{self._scheme}://{cleaned}"

    def _derive(self, m: RouteMap) -> _RouteState:
        node_url: Dict[int, Dict[int, str]] = {}
        leader: Dict[int, int] = {}
        members: Dict[int, List[str]] = {}
        followers: Dict[int, List[str]] = {}
        for g, route in m.groups.items():
            g_nodes: Dict[int, str] = {}
            g_members: List[str] = []
            g_followers: List[str] = []
            for n in route.nodes:
                u = self._url_of(n.address)
                g_nodes[n.id] = u
                if u:
                    g_members.append(u)
                    if not route.has_leader or n.id != route.leader:
                        g_followers.append(u)
            node_url[g] = g_nodes
            if g_members:
                members[g] = g_members
            if g_followers:
                followers[g] = g_followers
            if route.leader is not None:
                leader[g] = route.leader
        return _RouteState(
            m=m,
            node_url=node_url,
            leader=leader,
            members=members,
            followers=followers,
        )

    def _is_suspected(self, base: str) -> bool:
        suspect = self._suspects.get(base)
        return suspect is not None and time.monotonic() < suspect[0]

    def _is_reached(self, base: str) -> bool:
        """A configured URL is the user's word; an address of the map has to answer first."""
        return self._probe is None or base in self._seed_urls or base in self._reached

    def _pick(self, pools: List[List[str]]) -> Optional[str]:
        """The first node of ``pools``, in their order, that this client can use
        now. One it would have preferred but has never reached is asked meanwhile."""
        if self._sticky:
            start = self._seed
        else:
            self._rr += 1
            start = self._rr
        unreached: Optional[str] = None
        picked: Optional[str] = None
        for pool in pools:
            for offset in range(len(pool)):
                cand = pool[(start + offset) % len(pool)]
                if self._is_suspected(cand):
                    continue
                if self._is_reached(cand):
                    picked = cand
                    break
                unreached = unreached or cand
            if picked is not None:
                break
        if unreached is not None:
            self._ask(unreached)
        return picked

    def _ask(self, base: str) -> None:
        if self._closed or base in self._asking:
            return
        try:
            task = asyncio.get_running_loop().create_task(self._ask_node(base))
        except RuntimeError:
            return
        self._asking[base] = task
        task.add_done_callback(lambda _t: self._asking.pop(base, None))

    async def _ask_node(self, base: str) -> None:
        """Read the map from ``base`` itself. It is one of this cluster's nodes
        when its map is the same as ours: at a private address something else
        can answer, another cluster too."""
        assert self._probe is not None
        try:
            version = parse_route_map(await self._probe(base)).version
            if self._state is None or version != self._state.m.version:
                # Ours may only be older.
                if version != (await self.refresh()).version:
                    raise ValueError("it has another routing map")
            self._suspects.pop(base, None)
            self._reached.add(base)
        except Exception as err:  # noqa: BLE001
            misses = self._suspects.get(base, (0.0, 0))[1] + 1
            wait = min(self._suspect_millis / 1000.0 * 2 ** min(misses - 1, 16), _MAX_ASK_AGAIN_SECONDS)
            self._suspects[base] = (time.monotonic() + wait, misses)
            logger.log("NamespaceRouter.unreachable", {"url": base, "error": str(err), "ask_again_s": wait})

    def route(self, hint: RouteHint) -> Optional[Tuple[str, int]]:
        """Choose ``(base_url, group)`` for ``hint``, or ``None`` to fall back to a configured URL."""
        st = self._state
        if st is None:
            return None
        g = st.m.group_of(hint)
        pools: List[List[str]] = []
        if self._members:
            if self._followers:
                pools.append(st.followers.get(g, []))
            pools.append(st.members.get(g, []))
        else:
            leader_id = st.leader.get(g)
            leader = st.node_url.get(g, {}).get(leader_id, "") if leader_id is not None else ""
            if leader:
                pools.append([leader])
        base = self._pick(pools)
        return (base, g) if base is not None else None

    def observe(self, base: str, group: int, headers: Optional[Mapping[str, str]]) -> None:
        """Observe routing headers from a response to a routed request.

        Reads ``x-queen-sub-cluster`` (falling back to ``x-queen-group``) and
        ``x-queen-sub-cluster-leader`` (falling back to ``x-queen-group-leader``)
        case-insensitively.
        """
        gs = _get_header(headers, SUB_CLUSTER_HEADER, GROUP_HEADER)
        if not gs:
            return
        try:
            g = int(gs)
        except ValueError:
            return
        st = self._state
        if st is None:
            return
        if g != group:
            self.refresh_soon()
            return
        ls = _get_header(headers, SUB_CLUSTER_LEADER_HEADER, GROUP_LEADER_HEADER)
        if not ls:
            self.refresh_soon()
            return
        try:
            leader_id = int(ls)
        except ValueError:
            return
        if leader_id < 0:
            return
        if st.leader.get(g) == leader_id:
            return
        if st.node_url.get(g, {}).get(leader_id):
            self._follow(g, leader_id)
        self.refresh_soon()

    def _follow(self, group: int, leader_id: int) -> None:
        st = self._state
        if st is None or st.leader.get(group) == leader_id:
            return
        next_leader = dict(st.leader)
        next_leader[group] = leader_id
        next_followers = dict(st.followers)
        route = st.m.groups.get(group)
        if route is not None:
            g_nodes = st.node_url.get(group, {})
            g_followers: List[str] = []
            for n in route.nodes:
                if n.id != leader_id:
                    u = g_nodes.get(n.id, "")
                    if u:
                        g_followers.append(u)
            if g_followers:
                next_followers[group] = g_followers
            else:
                next_followers.pop(group, None)
        self._state = _RouteState(
            m=st.m,
            node_url=st.node_url,
            leader=next_leader,
            members=st.members,
            followers=next_followers,
        )

    def failed(self, base: str) -> None:
        """Mark ``base`` suspected for ``suspect_millis`` and schedule a map
        refresh. A node the map named has to answer in the background before it
        is used again."""
        self._suspects[base] = (time.monotonic() + (self._suspect_millis / 1000.0), 0)
        self._reached.discard(base)
        self.refresh_soon()

    def wrong_group(self) -> None:
        """A routed request was refused with ``wrong_group``: schedule a map refresh."""
        self.refresh_soon()

    def refresh_soon(self) -> None:
        """Wake the background refresh loop (subject to ``min_refresh_gap_millis``)."""
        if self._kick is not None:
            self._kick.set()
        else:
            self._pending_kick = True

    async def _safe_refresh(self) -> float:
        """Read the map; returns the seconds until it is read again."""
        refresh_s = self._refresh_millis / 1000.0
        try:
            await asyncio.wait_for(self.refresh(), timeout=10.0)
        except asyncio.CancelledError:
            raise
        except Exception as err:  # noqa: BLE001
            if not self._closed:
                logger.log("NamespaceRouter.refresh", {"error": str(err)})
            # Refused (a 4xx): no sooner than usual. Anything else may pass.
            status = getattr(getattr(err, "response", None), "status_code", 0)
            if not 400 <= status < 500:
                return min(refresh_s, _READ_AGAIN_SECONDS)
        return refresh_s

    async def _loop(self) -> None:
        self._kick = asyncio.Event()
        self._stop_event = asyncio.Event()
        if self._pending_kick:
            self._kick.set()
            self._pending_kick = False
        if self._closed:
            self._stop_event.set()
            return

        again_s = await self._safe_refresh()
        last = time.monotonic()
        min_gap_s = self._min_refresh_gap_millis / 1000.0

        while not self._closed:
            kick_task = asyncio.create_task(self._kick.wait())
            stop_task = asyncio.create_task(self._stop_event.wait())
            try:
                done, pending = await asyncio.wait(
                    {kick_task, stop_task},
                    timeout=again_s,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
            except asyncio.CancelledError:
                kick_task.cancel()
                stop_task.cancel()
                raise

            if self._closed or self._stop_event.is_set():
                return

            if kick_task in done:
                self._kick.clear()
                wait_s = min_gap_s - (time.monotonic() - last)
                if wait_s > 0:
                    try:
                        await asyncio.wait_for(self._stop_event.wait(), timeout=wait_s)
                        return
                    except asyncio.TimeoutError:
                        pass
                if self._closed:
                    return

            again_s = await self._safe_refresh()
            last = time.monotonic()


# ---- Request route hint helpers ---------------------------------------------


def push_route(items: Sequence[Mapping[str, Any]]) -> Optional[RouteHint]:
    """A push goes where its first item's queue lives."""
    if not items:
        return None
    q = items[0].get("queue")
    if isinstance(q, str) and q:
        return RouteHint(queue=q)
    return None


def pop_route(queue: Optional[str], namespace: Optional[str]) -> RouteHint:
    """A pop of a queue goes where the queue lives, a discovery pop where its
    namespace does (a task alone: the tenant's default group)."""
    if queue:
        return RouteHint(queue=queue)
    return RouteHint(namespace=namespace or "")


def transaction_route(
    operations: Sequence[Mapping[str, Any]],
    required_leases: Sequence[str] = (),
    kv_ops: Sequence[Mapping[str, Any]] = (),
    timer_ops: Sequence[Mapping[str, Any]] = (),
) -> Optional[RouteHint]:
    """A transaction goes where its first object lives, in the broker's order."""
    for op in operations:
        op_type = op.get("type")
        if op_type == "push":
            items = op.get("items") or []
            if items and isinstance(items[0].get("queue"), str) and items[0]["queue"]:
                return RouteHint(queue=items[0]["queue"])
        elif op.get("leaseId") or op.get("partitionId"):
            return RouteHint(
                lease_id=op.get("leaseId") or "",
                partition_id=op.get("partitionId") or "",
            )
        elif isinstance(op.get("queue"), str) and op["queue"]:
            return RouteHint(queue=op["queue"])
    for lease in required_leases:
        if lease:
            return RouteHint(lease_id=str(lease))
    if kv_ops:
        ns = kv_ops[0].get("ns")
        return RouteHint(kv_namespace=str(ns) if ns else "")
    for t in timer_ops:
        q = t.get("queue")
        if isinstance(q, str) and q:
            return RouteHint(queue=q)
    return None


def feed_route(
    namespace: Optional[str] = None,
    queues: Optional[Sequence[str]] = None,
) -> Optional[RouteHint]:
    """A feed read goes where its namespace lives, else its first literal
    (non-glob) queue."""
    if namespace:
        return RouteHint(namespace=namespace)
    for q in queues or ():
        if isinstance(q, str) and q and "*" not in q and "?" not in q:
            return RouteHint(queue=q)
    return None
