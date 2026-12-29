<?php

namespace Queen\Http;

use Queen\Exceptions\HttpException;

/**
 * Client-side router for the 'namespace' load-balancing strategy.
 *
 * PHP is synchronous and has no background goroutine, so the routing map
 * (GET /api/v1/namespaces) is refreshed lazily on demand in route():
 *   - before the first map read;
 *   - when refreshMillis has elapsed since the last attempt;
 *   - when a response header, node failure or wrong_group refusal marked a
 *     refresh needed and minRefreshGapMillis has elapsed since the last attempt.
 *
 * Defaults to sticky followers (`members: true, followers: true, sticky: true`)
 * so followers keep preparing commands for their group's leader instead of
 * saturating the leader's CPU. Set `leaderOnly: true` (or `members: false`)
 * to route directly to each group's leader.
 *
 * The map names each node by the address the cluster uses inside, which a
 * client outside its network may not reach. Such a node is asked for its map
 * first ($probe) and used once it has answered; until then requests go to the
 * configured URLs. The request under way waits for that question, so $probe
 * has to give up quickly; a request asks one node at most, and a node that does
 * not answer is asked again less and less often.
 */
final class NamespaceRouter
{
    /** The answers say when the map went stale before that. */
    public const DEFAULT_REFRESH_MILLIS = 60000;
    public const DEFAULT_MIN_REFRESH_GAP_MILLIS = 500;
    public const DEFAULT_SUSPECT_MILLIS = 5000;
    /** A map read that failed is tried again this soon. */
    private const READ_AGAIN_MILLIS = 5000;
    /** A node that never answers is asked again at least this often. */
    private const MAX_ASK_AGAIN_MILLIS = 60000;

    /** @var callable(): string */
    private $fetch;
    /** @var (callable(string): string)|null The map as the node at one base URL gives it. */
    private $probe;
    /** @var callable(): float Monotonic clock in milliseconds. */
    private $clock;

    /** @var array<string, string> host[:port] -> configured seed URL */
    private array $seeds = [];
    private string $scheme = 'http';

    private int $refreshMillis;
    private int $minRefreshGapMillis;
    private int $suspectMillis;
    private bool $membersMode;
    private bool $followersMode;
    private bool $sticky;
    private int $seed;
    private bool $knownUrlsOnly;

    private ?RouteMap $map = null;
    /** @var array<int, array<int, string>> group -> (nodeId -> base URL) */
    private array $groupNodeUrl = [];
    /** @var array<int, int> group -> leader nodeId */
    private array $leader = [];
    /** @var array<int, list<string>> group -> reachable member base URLs */
    private array $members = [];
    /** @var array<int, list<string>> group -> reachable follower base URLs (members excluding leader) */
    private array $followers = [];

    /**
     * @var array<string, array{until: float, misses: int}> base URL -> monotonic
     *      ms until which it is not used, and how often in a row it did not
     *      answer when asked
     */
    private array $suspects = [];
    /** @var array<string, true> map addresses that answered this client */
    private array $reached = [];
    private int $rr = 0;

    private ?float $lastAttemptMs = null;
    private bool $readAgainSoon = false;
    private bool $refreshPending = false;
    private bool $refreshing = false;
    private int $reads = 0;

    /**
     * @param list<string> $urls Configured seed broker URLs.
     * @param callable(): string $fetch Reads GET /api/v1/namespaces from any node.
     * @param array{
     *   refreshMillis?: int,
     *   minRefreshGapMillis?: int,
     *   suspectMillis?: int,
     *   members?: bool,
     *   followers?: bool,
     *   sticky?: bool,
     *   seed?: ?int,
     *   knownUrlsOnly?: bool,
     *   leaderOnly?: bool,
     *   clock?: callable(): float,
     * } $options
     * @param (callable(string): string)|null $probe Reads the map from the node
     *        at one base URL, once. Without it, a node the map names is used
     *        without having answered first.
     */
    public function __construct(array $urls, callable $fetch, array $options = [], ?callable $probe = null)
    {
        $this->fetch = $fetch;
        $this->probe = $probe;
        $this->clock = $options['clock'] ?? static fn (): float => hrtime(true) / 1_000_000.0;

        $this->refreshMillis = isset($options['refreshMillis']) && $options['refreshMillis'] > 0
            ? (int) $options['refreshMillis']
            : self::DEFAULT_REFRESH_MILLIS;
        $this->minRefreshGapMillis = isset($options['minRefreshGapMillis']) && $options['minRefreshGapMillis'] >= 0
            ? (int) $options['minRefreshGapMillis']
            : self::DEFAULT_MIN_REFRESH_GAP_MILLIS;
        $this->suspectMillis = isset($options['suspectMillis']) && $options['suspectMillis'] >= 0
            ? (int) $options['suspectMillis']
            : self::DEFAULT_SUSPECT_MILLIS;

        $leaderOnly = (bool) ($options['leaderOnly'] ?? false);
        $this->membersMode = $leaderOnly ? false : (bool) ($options['members'] ?? true);
        $this->followersMode = (bool) ($options['followers'] ?? true);
        $this->sticky = (bool) ($options['sticky'] ?? true);
        $this->knownUrlsOnly = (bool) ($options['knownUrlsOnly'] ?? false);

        if (array_key_exists('seed', $options) && $options['seed'] !== null) {
            $this->seed = (int) $options['seed'];
        } else {
            $this->seed = random_int(0, PHP_INT_MAX);
        }

        foreach (array_values($urls) as $i => $raw) {
            $trimmed = rtrim((string) $raw, '/');
            $parts = parse_url($trimmed);
            if (!is_array($parts) || !is_string($parts['host'] ?? null) || $parts['host'] === '') {
                continue;
            }
            if ($i === 0 && is_string($parts['scheme'] ?? null) && $parts['scheme'] !== '') {
                $this->scheme = strtolower($parts['scheme']);
            }
            $host = $parts['host'];
            if (isset($parts['port'])) {
                $host .= ':' . $parts['port'];
            }
            if (!isset($this->seeds[$host])) {
                $this->seeds[$host] = $trimmed;
            }
        }
    }

    /** Current routing map, or null before the first successful refresh. */
    public function map(): ?RouteMap
    {
        return $this->map;
    }

    /** Number of successful routing map reads completed. */
    public function reads(): int
    {
        return $this->reads;
    }

    /**
     * Fetch and parse the routing map now. A failed read keeps whatever map
     * the router already holds and rethrows the failure.
     */
    public function refresh(): RouteMap
    {
        $this->refreshing = true;
        $this->refreshPending = false;
        $this->readAgainSoon = false;
        try {
            $body = ($this->fetch)();
            $map = RouteMap::parse($body);
            $this->derive($map);
            $this->reads++;
            return $map;
        } catch (\Throwable $error) {
            // Refused (a 4xx): no sooner than usual. Anything else may pass.
            $this->readAgainSoon = !$error instanceof HttpException || $error->statusCode >= 500;
            throw $error;
        } finally {
            $this->lastAttemptMs = $this->nowMs();
            $this->refreshing = false;
        }
    }

    /**
     * Choose the base URL and group for a request with hint $hint, or null
     * when no node can be chosen (no map yet, no leader/member known, or none
     * this client can use now), in which case the request falls back to any
     * configured seed node.
     *
     * @return array{url: string, group: int}|null
     */
    public function route(RouteHint $hint): ?array
    {
        $this->maybeRefresh();
        if ($this->map === null) {
            return null;
        }

        $g = $this->map->groupOf($hint);

        if ($this->membersMode) {
            $pools = [$this->members[$g] ?? []];
            if ($this->followersMode) {
                array_unshift($pools, $this->followers[$g] ?? []);
            }
        } else {
            $leader = isset($this->leader[$g]) ? $this->groupNodeUrl[$g][$this->leader[$g]] ?? '' : '';
            $pools = [$leader !== '' ? [$leader] : []];
        }
        $picked = $this->pick($pools);

        return $picked !== null ? ['url' => $picked, 'group' => $g] : null;
    }

    /**
     * Observe the headers of a response to a request routed to $base for $group.
     *
     * Reads `x-queen-sub-cluster` falling back to `x-queen-group`, and
     * `x-queen-sub-cluster-leader` falling back to `x-queen-group-leader`
     * (case-insensitive).
     *
     * @param array<string, string|list<string>> $headers
     */
    public function observe(string $base, int $group, array $headers): void
    {
        $gs = self::headerValue($headers, RouteMap::SUB_CLUSTER_HEADER)
            ?? self::headerValue($headers, RouteMap::GROUP_HEADER);
        if ($gs === null || $gs === '' || preg_match('/^\d+$/D', $gs) !== 1) {
            return;
        }
        if ($this->map === null) {
            return;
        }

        $g = (int) $gs;
        if ($g !== $group) {
            $this->refreshSoon();
            return;
        }

        $ls = self::headerValue($headers, RouteMap::SUB_CLUSTER_LEADER_HEADER)
            ?? self::headerValue($headers, RouteMap::GROUP_LEADER_HEADER);
        if ($ls === null || $ls === '') {
            $this->refreshSoon();
            return;
        }
        if (preg_match('/^\d+$/D', $ls) !== 1) {
            return;
        }
        $leaderId = filter_var($ls, FILTER_VALIDATE_INT);
        if ($leaderId === false || $leaderId < 0) {
            return;
        }
        if (isset($this->leader[$g]) && $this->leader[$g] === $leaderId) {
            return;
        }

        if (($this->groupNodeUrl[$g][$leaderId] ?? '') !== '') {
            $this->follow($g, $leaderId);
        }
        $this->refreshSoon();
    }

    /**
     * A request routed to $base failed (transport error or 5xx): suspect $base
     * for suspectMillis and ask for a fresh map. A node the map named has to
     * answer again before it is used.
     */
    public function failed(string $base): void
    {
        $normalized = rtrim($base, '/');
        if ($this->suspectMillis > 0) {
            $this->suspects[$normalized] = ['until' => $this->nowMs() + $this->suspectMillis, 'misses' => 0];
        }
        unset($this->reached[$normalized]);
        $this->refreshSoon();
    }

    /**
     * The broker refused a routed request with `wrong_group`: ask for a fresh
     * map without suspecting the node.
     */
    public function wrongGroup(): void
    {
        $this->refreshSoon();
    }

    public function isSuspected(string $base): bool
    {
        $suspect = $this->suspects[rtrim($base, '/')] ?? null;

        return $suspect !== null && $this->nowMs() < $suspect['until'];
    }

    private function maybeRefresh(): void
    {
        if ($this->refreshing) {
            return;
        }

        $now = $this->nowMs();
        $period = $this->readAgainSoon ? min($this->refreshMillis, self::READ_AGAIN_MILLIS) : $this->refreshMillis;
        $due = $this->lastAttemptMs === null
            || ($now - $this->lastAttemptMs) >= $period
            || ($this->refreshPending && ($now - $this->lastAttemptMs) >= $this->minRefreshGapMillis);

        if (!$due) {
            return;
        }

        try {
            $this->refresh();
        } catch (\Throwable) {
            // Keep whatever map we already had (or none); caller falls back to any node.
        }
    }

    private function refreshSoon(): void
    {
        $this->refreshPending = true;
    }

    private function derive(RouteMap $map): void
    {
        $groupNodeUrl = [];
        $leader = [];
        $members = [];
        $followers = [];

        foreach ($map->groups as $g => $route) {
            $groupNodeUrl[$g] = [];
            $members[$g] = [];
            $followers[$g] = [];

            foreach ($route['nodes'] as $node) {
                $url = $this->urlOf($node['address']);
                $groupNodeUrl[$g][$node['id']] = $url;
                if ($url !== '') {
                    $members[$g][] = $url;
                    if (!$route['hasLeader'] || $node['id'] !== $route['leader']) {
                        $followers[$g][] = $url;
                    }
                }
            }

            if ($route['hasLeader'] && $route['leader'] !== null) {
                $leader[$g] = $route['leader'];
            }
        }

        $this->map = $map;
        $this->groupNodeUrl = $groupNodeUrl;
        $this->leader = $leader;
        $this->members = $members;
        $this->followers = $followers;

        // A node that left the cluster: another one may get its address.
        $named = array_flip(array_merge(...array_values($members)));
        $this->reached = array_intersect_key($this->reached, $named);
        $this->suspects = array_intersect_key($this->suspects, $named);
    }

    private function follow(int $group, int $leaderId): void
    {
        $this->leader[$group] = $leaderId;
        if ($this->map === null || !isset($this->map->groups[$group])) {
            return;
        }
        $followers = [];
        foreach ($this->map->groups[$group]['nodes'] as $node) {
            $url = $this->groupNodeUrl[$group][$node['id']] ?? '';
            if ($url !== '' && $node['id'] !== $leaderId) {
                $followers[] = $url;
            }
        }
        $this->followers[$group] = $followers;
    }

    private function urlOf(string $address): string
    {
        $address = trim($address);
        if ($address === '') {
            return '';
        }
        if (isset($this->seeds[$address])) {
            return $this->seeds[$address];
        }
        if ($this->knownUrlsOnly) {
            return '';
        }

        return rtrim($this->scheme . '://' . $address, '/');
    }

    /**
     * The first node of $pools, in their order, that this client can use now.
     * One that has never answered this client is asked first.
     *
     * @param list<list<string>> $pools
     */
    private function pick(array $pools): ?string
    {
        $start = $this->sticky ? $this->seed : $this->rr++;
        $asked = false;
        foreach ($pools as $pool) {
            $count = count($pool);
            for ($i = 0; $i < $count; $i++) {
                $candidate = $pool[((($start % $count) + $count) % $count + $i) % $count];
                if ($this->isSuspected($candidate)) {
                    continue;
                }
                if ($this->isReached($candidate)) {
                    return $candidate;
                }
                if (!$asked) {
                    $asked = true;
                    if ($this->ask($candidate)) {
                        return $candidate;
                    }
                }
            }
        }

        return null;
    }

    /** A configured URL is the user's word; an address of the map has to answer first. */
    private function isReached(string $base): bool
    {
        return $this->probe === null
            || isset($this->reached[$base])
            || in_array($base, $this->seeds, true);
    }

    /**
     * Whether $base answers, with the same map as ours: at a private address
     * something else can answer, another cluster too.
     */
    private function ask(string $base): bool
    {
        try {
            $theirs = RouteMap::parse(($this->probe)($base))->version;
            if ($theirs !== $this->map?->version) {
                $this->refresh(); // ours may only be older
            }
            if ($theirs !== $this->map?->version) {
                throw new \RuntimeException('it has another routing map');
            }
        } catch (\Throwable) {
            $misses = ($this->suspects[$base]['misses'] ?? 0) + 1;
            $wait = min($this->suspectMillis * 2 ** min($misses - 1, 16), self::MAX_ASK_AGAIN_MILLIS);
            $this->suspects[$base] = ['until' => $this->nowMs() + $wait, 'misses' => $misses];

            return false;
        }
        unset($this->suspects[$base]);
        $this->reached[$base] = true;

        return true;
    }

    /**
     * @param array<string, string|list<string>> $headers
     */
    private static function headerValue(array $headers, string $name): ?string
    {
        foreach ($headers as $key => $value) {
            if (strcasecmp((string) $key, $name) !== 0) {
                continue;
            }
            if (is_array($value)) {
                foreach ($value as $item) {
                    $trimmed = trim((string) $item);
                    if ($trimmed !== '') {
                        return $trimmed;
                    }
                }
                return null;
            }
            $trimmed = trim((string) $value);
            return $trimmed !== '' ? $trimmed : null;
        }

        return null;
    }

    private function nowMs(): float
    {
        return (float) ($this->clock)();
    }
}
