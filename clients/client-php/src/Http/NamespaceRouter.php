<?php

namespace Queen\Http;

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
 */
final class NamespaceRouter
{
    public const DEFAULT_REFRESH_MILLIS = 5000;
    public const DEFAULT_MIN_REFRESH_GAP_MILLIS = 500;
    public const DEFAULT_SUSPECT_MILLIS = 5000;

    /** @var callable(): string */
    private $fetch;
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

    /** @var array<string, float> base URL -> monotonic ms until which it is suspected */
    private array $suspects = [];
    private int $rr = 0;

    private ?float $lastAttemptMs = null;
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
     */
    public function __construct(array $urls, callable $fetch, array $options = [])
    {
        $this->fetch = $fetch;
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
        try {
            $body = ($this->fetch)();
            $map = RouteMap::parse($body);
            $this->derive($map);
            $this->reads++;
            return $map;
        } finally {
            $this->lastAttemptMs = $this->nowMs();
            $this->refreshing = false;
        }
    }

    /**
     * Choose the base URL and group for a request with hint $hint, or null
     * when no node can be chosen (no map yet, no leader/member known, or every
     * candidate is currently suspected), in which case the request falls back
     * to any configured seed node.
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
            $members = $this->members[$g] ?? [];
            if ($members === []) {
                return null;
            }
            $start = $this->sticky ? $this->seed : $this->rr++;
            $followers = $this->followers[$g] ?? [];
            if ($this->followersMode && $followers !== []) {
                $picked = $this->pickNonSuspected($followers, $start);
                if ($picked !== null) {
                    return ['url' => $picked, 'group' => $g];
                }
            }
            $picked = $this->pickNonSuspected($members, $start);
            if ($picked !== null) {
                return ['url' => $picked, 'group' => $g];
            }

            return null;
        }

        if (!isset($this->leader[$g])) {
            return null;
        }
        $leaderId = $this->leader[$g];
        $base = $this->groupNodeUrl[$g][$leaderId] ?? '';
        if ($base === '' || $this->isSuspected($base)) {
            return null;
        }

        return ['url' => $base, 'group' => $g];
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
     * for suspectMillis and ask for a fresh map.
     */
    public function failed(string $base): void
    {
        $normalized = rtrim($base, '/');
        if ($this->suspectMillis > 0) {
            $this->suspects[$normalized] = $this->nowMs() + $this->suspectMillis;
        }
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
        $normalized = rtrim($base, '/');
        if (!isset($this->suspects[$normalized])) {
            return false;
        }
        if ($this->nowMs() < $this->suspects[$normalized]) {
            return true;
        }
        unset($this->suspects[$normalized]);

        return false;
    }

    private function maybeRefresh(): void
    {
        if ($this->refreshing) {
            return;
        }

        $now = $this->nowMs();
        $due = $this->lastAttemptMs === null
            || ($now - $this->lastAttemptMs) >= $this->refreshMillis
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
     * @param list<string> $candidates
     */
    private function pickNonSuspected(array $candidates, int $start): ?string
    {
        $count = count($candidates);
        if ($count === 0) {
            return null;
        }
        $offset = (($start % $count) + $count) % $count;
        for ($i = 0; $i < $count; $i++) {
            $candidate = $candidates[($offset + $i) % $count];
            if (!$this->isSuspected($candidate)) {
                return $candidate;
            }
        }

        return null;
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
