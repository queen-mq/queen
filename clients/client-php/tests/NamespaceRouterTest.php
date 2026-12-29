<?php

namespace Queen\Tests;

use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Promise\Create;
use GuzzleHttp\Promise\FulfilledPromise;
use GuzzleHttp\Promise\PromiseInterface;
use GuzzleHttp\Psr7\Response;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;
use Queen\Exceptions\HttpException;
use Queen\Http\CurlTransport;
use Queen\Http\HttpClient;
use Queen\Http\LoadBalancer;
use Queen\Http\NamespaceRouter;
use Queen\Http\RouteHint;
use Queen\Http\RouteMap;
use Queen\Locks;
use Queen\Queen;
use Queen\Support\KvOp;
use Queen\Support\TimerOp;
use Queen\Tests\Support\KeepAliveServer;
use Queen\Tests\Support\PlanHandler;

/**
 * Namespace routing ('namespace' load-balancing strategy), RouteMap, RouteHint,
 * NamespaceRouter, Admin namespace APIs, and non-idempotent KV/lock guards.
 */
final class NamespaceRouterTest extends TestCase
{
    // ===========================
    // RouteMap & RouteHint rules
    // ===========================

    public function testRouteMapMirrorsTheBrokersRules(): void
    {
        $this->assertSame('/api/v1/namespaces', RouteMap::ROUTES_PATH);
        $this->assertSame(40, RouteMap::PID_GROUP_SHIFT);
        $this->assertSame(4096, RouteMap::MAX_GROUPS);

        // Partition IDs: group g in [1, 4096) uses [g << 40, (g+1) << 40).
        foreach ([
            ['0', null],
            ['1', null],
            ['17', null],
            [(string) ((1 << 40) - 1), null],
            [(string) (1 << 40), 1],
            [(string) ((2 << 40) + 99), 2],
            [(string) ((63 << 40) + 1), 63],
            [(string) (64 << 40), 64],
            [(string) ((4095 << 40) + 12345), 4095],
            [(string) ((4096 << 40) - 1), 4095],
            [(string) (4096 << 40), null],
            [' ' . (1 << 40) . ' ', 1],
            ['x', null],
            ['', null],
            ['-1', null],
            ['99999999999999999999999', null],
        ] as [$pid, $want]) {
            $this->assertSame($want, RouteMap::groupOfPartitionId($pid), "pid {$pid}");
        }

        // Lease IDs: g<digits>.<tail>, 1..4 digits, no leading zero, 1 <= g < 4096, non-empty tail.
        foreach ([
            ['g1.abc', 1],
            ['g12.x', 12],
            ['g123.uuid-v7', 123],
            ['g4095.0193b1c2-7f3a-7c11-9a2b-3c4d5e6f7a8b', 4095],
            ['g1.a.b', 1],
            ['abc', null],
            ['g0.x', null],
            ['g01.x', null],
            ['g4096.x', null],
            ['g10000.x', null],
            ['g.x', null],
            ['g1.', null],
            ['gx.y', null],
            ['G1.x', null],
            ['g1', null],
            ['', null],
            ['1.x', null],
        ] as [$lease, $want]) {
            $this->assertSame($want, RouteMap::groupOfLease($lease), "lease {$lease}");
        }

        // KV namespaces (server/src/namespaces.rs::namespace_of_kv_ns).
        foreach ([
            'billing' => 'billing',
            'queen-catalog' => '',
            'queen-locks' => '',
            'queen-cross' => '',
            'queen-pg' => '',
            'queen-feed' => '',
            'queen-locks.billing' => 'billing',
            'queen-pg.billing' => 'billing',
            'queen-feed.billing' => 'billing',
            'queen-locks.' => 'queen-locks.',
            'queen-pg.' => 'queen-pg.',
            'queen-feed.' => 'queen-feed.',
        ] as $kv => $ns) {
            $this->assertSame($ns, RouteMap::namespaceOfKV($kv), "kv {$kv}");
        }

        // RouteMap::groupOf precedence: LEASE FIRST (Part 5 / 1e88ed8c7).
        $map = new RouteMap(
            version: 'v1',
            defaultGroup: 0,
            namespaces: ['billing' => 1, 'ledger' => 2],
            queues: ['invoices' => 'billing'],
            groups: [],
        );

        $pidGroup1 = (string) ((1 << 40) + 5);
        $this->assertSame(2, $map->groupOf(new RouteHint(partitionId: $pidGroup1, leaseId: 'g2.abc')), 'tagged lease beats partitionId');
        $this->assertSame(0, $map->groupOf(new RouteHint(partitionId: $pidGroup1, leaseId: 'untagged-lease')), 'untagged lease beats partitionId (default group)');
        $this->assertSame(1, $map->groupOf(new RouteHint(partitionId: $pidGroup1, queue: 'orders')), 'partitionId beats queue when no lease');
        $this->assertSame(0, $map->groupOf(new RouteHint(partitionId: '17', queue: 'invoices')), 'low partitionId without lease belongs to default group');
        $this->assertSame(1, $map->groupOf(RouteHint::forQueue('invoices')));
        $this->assertSame(0, $map->groupOf(RouteHint::forQueue('billing.x')), 'queue namespace is its catalog row, never its name');
        $this->assertSame(1, $map->groupOf(RouteHint::forNamespace('billing')));
        $this->assertSame(0, $map->groupOf(RouteHint::forNamespace('shop')));
        $this->assertSame(1, $map->groupOf(RouteHint::forKVNamespace('queen-locks.billing')));
        $this->assertSame(1, $map->groupOf(RouteHint::forKVNamespace('queen-pg.billing')));
        $this->assertSame(1, $map->groupOf(RouteHint::forKVNamespace('queen-feed.billing')));
        $this->assertSame(0, $map->groupOf(RouteHint::forKVNamespace('queen-locks')));
        $this->assertSame(0, $map->groupOf(RouteHint::forKVNamespace('queen-pg')));
        $this->assertSame(0, $map->groupOf(RouteHint::forKVNamespace('queen-feed')));
        $this->assertSame(0, $map->groupOf(RouteHint::empty()));
    }

    public function testRouteMapParseRejectsOlderBrokersAndAcceptsSubClusterAlias(): void
    {
        // Older broker without version / routes must throw.
        foreach ([
            '{"namespaces":[],"queues":[],"groups":{"default":0}}',
            '{"version":"","routes":[]}',
            '{"version":"v1","routes":null}',
            'not-json',
            '[]',
        ] as $bad) {
            try {
                RouteMap::parse($bad);
                $this->fail("Expected RouteMap::parse to reject: {$bad}");
            } catch (\UnexpectedValueException) {
                $this->addToAssertionCount(1);
            }
        }

        // subCluster alias accepted and preferred over group on namespaces[] and routes[].
        $json = json_encode([
            'version' => 'v-sc',
            'groups' => ['default' => 0],
            'namespaces' => [
                ['namespace' => 'billing', 'subCluster' => 7, 'group' => 1],
                ['namespace' => 'home', 'subCluster' => 0, 'group' => 2],
                ['namespace' => 'legacy', 'group' => 3],
            ],
            'queues' => [
                ['queue' => 'invoices', 'namespace' => 'billing'],
            ],
            'routes' => [
                [
                    'subCluster' => 7,
                    'group' => 1,
                    'leader' => 2,
                    'nodes' => [
                        ['id' => 1, 'address' => 'n1.test:6632', 'voter' => true],
                        ['id' => 2, 'address' => 'n2.test:6632', 'voter' => true],
                    ],
                ],
                [
                    'group' => 3,
                    'leader' => null,
                    'nodes' => [
                        ['id' => 10, 'address' => 'n10.test:6632', 'voter' => true],
                    ],
                ],
            ],
        ], JSON_THROW_ON_ERROR);

        $map = RouteMap::parse($json);
        $this->assertSame('v-sc', $map->version);
        $this->assertSame(0, $map->defaultGroup);
        $this->assertSame(['billing' => 7, 'home' => 0, 'legacy' => 3], $map->namespaces);
        $this->assertSame(['invoices' => 'billing'], $map->queues);
        $this->assertArrayHasKey(7, $map->groups);
        $this->assertArrayNotHasKey(1, $map->groups);
        $this->assertTrue($map->groups[7]['hasLeader']);
        $this->assertSame(2, $map->groups[7]['leader']);
        $this->assertCount(2, $map->groups[7]['nodes']);
        $this->assertArrayHasKey(3, $map->groups);
        $this->assertFalse($map->groups[3]['hasLeader']);
        $this->assertNull($map->groups[3]['leader']);
    }

    // ===========================
    // Default mode: sticky followers
    // ===========================

    public function testDefaultNamespaceStrategyUsesStickyFollowersAndSkipsSuspectedNodes(): void
    {
        $now = 1000.0;
        $clock = static function () use (&$now): float {
            return $now;
        };

        // Group 1 has 3 nodes: node 3 (follower), node 4 (leader), node 5 (follower).
        $cluster = $this->fakeCluster([1, 2, 3, 4, 5]);
        $cluster->setMap(
            'v1',
            0,
            ['billing' => 1],
            ['invoices' => 'billing'],
            [
                ['group' => 0, 'leader' => 1, 'members' => [1, 2]],
                ['group' => 1, 'leader' => 4, 'members' => [3, 4, 5]],
            ],
        );

        // Omit namespaceRouting completely — default MUST be sticky followers!
        $queen = new Queen([
            'urls' => [$cluster->url(1)],
            'loadBalancingStrategy' => 'namespace',
            'handler' => HandlerStack::create($cluster->handler()),
        ]);

        $cluster->clear();
        for ($i = 0; $i < 8; $i++) {
            $queen->queue('invoices')->partition('p')->push(['n' => $i])->execute();
        }
        $n3 = count($cluster->took(3));
        $n4 = count($cluster->took(4));
        $n5 = count($cluster->took(5));
        $this->assertSame(0, $n4, 'default namespace strategy must not send to leader when followers exist');
        $this->assertSame(8, $n3 + $n5, 'all 8 requests must land on followers');
        $this->assertTrue($n3 === 8 || $n5 === 8, "default sticky followers must stick to one follower, got n3={$n3}, n5={$n5}");

        // Direct router test for follower -> other follower -> leader -> null suspect escalation.
        $router = new NamespaceRouter(
            [$cluster->url(1)],
            static fn (): string => $cluster->routesBody,
            ['seed' => 0, 'suspectMillis' => 5000, 'refreshMillis' => 60000, 'clock' => $clock],
        );
        $hint = RouteHint::forQueue('invoices');

        // Seed 0 picks follower 0 (node 3) every time.
        $this->assertSame(['url' => $cluster->url(3), 'group' => 1], $router->route($hint));
        $this->assertSame(['url' => $cluster->url(3), 'group' => 1], $router->route($hint));

        // Seed 1 picks follower 1 (node 5).
        $router1 = new NamespaceRouter(
            [$cluster->url(1)],
            static fn (): string => $cluster->routesBody,
            ['seed' => 1, 'refreshMillis' => 60000, 'clock' => $clock],
        );
        $this->assertSame(['url' => $cluster->url(5), 'group' => 1], $router1->route($hint));

        // Suspect node 3 -> skips to follower node 5.
        $router->failed($cluster->url(3));
        $this->assertSame(['url' => $cluster->url(5), 'group' => 1], $router->route($hint));

        // Suspect node 5 as well -> all followers suspected, falls back to leader (node 4).
        $router->failed($cluster->url(5));
        $this->assertSame(['url' => $cluster->url(4), 'group' => 1], $router->route($hint));

        // Suspect node 4 as well -> all members suspected, returns null.
        $router->failed($cluster->url(4));
        $this->assertNull($router->route($hint));

        // Advance past suspectMillis -> node 3 recovers and is picked again.
        $now += 5001.0;
        $this->assertSame(['url' => $cluster->url(3), 'group' => 1], $router->route($hint));
    }

    // ===========================
    // Leader mode & ALL call sites
    // ===========================

    public function testLeaderOnlyAndMembersFalseRouteAllCallSitesToTheirGroup(): void
    {
        $cluster = $this->fakeCluster([1, 2, 3, 4]);
        $cluster->billingMap('v1');

        // Client knows ONLY ONE seed URL: node 2 (a follower of group 0).
        // leaderOnly => true forces leader mode even if members => true is passed.
        $queen = $this->namespaceClient($cluster, [$cluster->url(2)], [
            'leaderOnly' => true,
            'members' => true,
            'refreshMillis' => 60000,
        ]);

        // Also confirm members => false activates leader mode.
        $queenMembersFalse = $this->namespaceClient($cluster, [$cluster->url(2)], [
            'members' => false,
            'refreshMillis' => 60000,
        ]);
        $cluster->clear();
        $queenMembersFalse->queue('invoices')->push(['n' => 1])->execute();
        [$who] = $cluster->whoTook();
        $this->assertSame(4, $who, 'members => false must route to leader node 4');

        $pidGroup1 = (string) ((1 << 40) + 5);

        // Configure canned responses so every call site decodes cleanly.
        $cannedAnswer = static function (RequestInterface $req): Response {
            $path = $req->getUri()->getPath();
            $body = match (true) {
                $path === '/api/v1/push' => [['status' => 'queued']],
                str_starts_with($path, '/api/v1/pop') => ['messages' => []],
                $path === '/api/v1/ack' || $path === '/api/v1/ack/batch' => ['processed' => 1],
                str_starts_with($path, '/api/v1/lease/') => ['success' => true, 'renewed' => 1, 'newExpiresAt' => '2026-12-21T09:00:00Z'],
                $path === '/api/v1/kv' => ['results' => [['index' => 0, 'op' => 'get', 'found' => false, 'key' => 'k']]],
                $path === '/api/v1/locks' => ['results' => [[
                    'index' => 0,
                    'op' => 'get',
                    'name' => 'x',
                    'held' => false,
                    'acquired' => true,
                    'renewed' => true,
                    'released' => true,
                    'slot' => 0,
                    'token' => 10,
                    'owner' => 'w',
                    'guard' => ['op' => 'check', 'ns' => 'queen-locks.billing', 'key' => 'inv#0', 'expect' => 10, 'required' => true],
                    'holders' => [],
                ]]],
                $path === '/api/v1/timers' => ['results' => [['ok' => true, 'status' => 'scheduled']]],
                str_starts_with($path, '/api/v1/timers/') => str_contains($req->getUri()->getQuery(), 'mode=count')
                    ? ['count' => 0]
                    : ['found' => false, 'rows' => [], 'truncated' => false, 'nextAfter' => null, 'ok' => true, 'status' => 'cancelled'],
                $path === '/api/v1/transaction' => ['transactionId' => 'tx-1', 'success' => true, 'results' => []],
                $path === '/api/v1/fetch' => ['entries' => [['partition' => 'p1', 'records' => [], 'highWatermark' => 0, 'logStartOffset' => 0]]],
                $path === '/api/v1/partitions/changed' => ['safeTime' => '2026-12-21T00:00:00Z', 'entries' => [['partitions' => []]]],
                $path === '/api/v1/dlq' => ['messages' => [], 'total' => 0],
                $path === '/api/v1/resources/kv/list' => ['rows' => [], 'truncated' => false, 'nextAfter' => null, 'bytes' => 0],
                default => ['ok' => true],
            };
            return new Response(200, ['Content-Type' => 'application/json'], json_encode($body, JSON_THROW_ON_ERROR));
        };
        foreach ([1, 2, 3, 4] as $id) {
            $cluster->setAnswer($id, $cannedAnswer);
        }

        // Prepare a held namespaced lock for the transaction guard test.
        $billingLock = $queen->lock('inv', ['ttlSeconds' => 30, 'namespace' => 'billing', 'owner' => 'w']);
        $billingLock->acquire();

        $cases = [
            'push queue configured into billing' => [
                fn () => $queen->queue('invoices')->partition('p')->push(['n' => 1])->execute(),
                4,
            ],
            'push queue in default group' => [
                fn () => $queen->queue('orders')->push(['n' => 1])->execute(),
                1,
            ],
            'push queue NAMED like billing but unconfigured' => [
                fn () => $queen->queue('billing.x')->push(['n' => 1])->execute(),
                1,
            ],
            'buffered push flushBuffer (sync)' => [
                function () use ($queen): void {
                    $queen->queue('invoices')->partition('p')->buffer(['messageCount' => 10])->push(['n' => 1])->execute();
                    $queen->queue('invoices')->partition('p')->flushBuffer();
                },
                4,
            ],
            'buffered push flushAllBuffers (async)' => [
                function () use ($queen): void {
                    $queen->queue('invoices')->partition('p')->buffer(['messageCount' => 10])->push(['n' => 1])->execute();
                    $queen->flushAllBuffers();
                },
                4,
            ],
            'pop of billing queue' => [
                fn () => $queen->queue('invoices')->batch(1)->wait(false)->pop(),
                4,
            ],
            'popDetached of billing queue' => [
                function () use ($queen): void {
                    $p = $queen->queue('invoices')->batch(1)->wait(false)->popDetached();
                    $queen->queue('invoices')->settlePop($p);
                },
                4,
            ],
            'discovery pop of billing namespace' => [
                fn () => $queen->queue()->namespace('billing')->batch(1)->wait(false)->pop(),
                4,
            ],
            'discovery pop of task only (default group)' => [
                fn () => $queen->queue()->task('email')->batch(1)->wait(false)->pop(),
                1,
            ],
            'ack with group 1 lease + group 1 partitionId' => [
                fn () => $queen->ack(['transactionId' => 't', 'partitionId' => $pidGroup1, 'leaseId' => 'g1.l']),
                4,
            ],
            'ack with UNTAGGED lease + group 1 partitionId goes to default group (LEASE FIRST)' => [
                fn () => $queen->ack(['transactionId' => 't', 'partitionId' => $pidGroup1, 'leaseId' => 'untagged']),
                1,
            ],
            'ack with no lease + group 1 partitionId falls back to partitionId' => [
                fn () => $queen->ack(['transactionId' => 't', 'partitionId' => $pidGroup1]),
                4,
            ],
            'ack of default group message' => [
                fn () => $queen->ack(['transactionId' => 't', 'partitionId' => '17', 'leaseId' => 'l']),
                1,
            ],
            'ackDetached in group 1' => [
                function () use ($queen, $pidGroup1): void {
                    $p = $queen->ackDetached(['transactionId' => 't', 'partitionId' => $pidGroup1, 'leaseId' => 'g1.l']);
                    $queen->settleAck($p);
                },
                4,
            ],
            'batch ack in group 1' => [
                fn () => $queen->ack([
                    ['transactionId' => 'a', 'partitionId' => $pidGroup1, 'leaseId' => 'g1.l'],
                    ['transactionId' => 'b', 'partitionId' => $pidGroup1, 'leaseId' => 'g1.l'],
                ]),
                4,
            ],
            'renew of group 1 lease' => [
                fn () => $queen->renew('g1.lease'),
                4,
            ],
            'renew of untagged lease' => [
                fn () => $queen->renew('lease'),
                1,
            ],
            'KV get of billing' => [
                fn () => $queen->kv()->get('billing', 'k'),
                4,
            ],
            'KV batch of queen-locks.billing' => [
                fn () => $queen->kv()->batch([KvOp::get('queen-locks.billing', 'k')]),
                4,
            ],
            'KV get of queen-pg.billing' => [
                fn () => $queen->kv()->get('queen-pg.billing', 'src:a:pointer'),
                4,
            ],
            'KV get of queen-feed.billing' => [
                fn () => $queen->kv()->get('queen-feed.billing', 'q1'),
                4,
            ],
            'KV get of default queen-pg' => [
                fn () => $queen->kv()->get('queen-pg', 'k'),
                1,
            ],
            'KV get of unplaced namespace shop' => [
                fn () => $queen->kv()->get('shop', 'k'),
                1,
            ],
            'Locks getIn billing' => [
                fn () => $queen->locks()->getIn('billing', 'invoice-run'),
                4,
            ],
            'Locks get default' => [
                fn () => $queen->locks()->get('daily-report'),
                1,
            ],
            'Lock handle renew in billing' => [
                fn () => $billingLock->renew(),
                4,
            ],
            'Timers schedule of billing queue' => [
                fn () => $queen->timers()->schedule('invoices', 't1', 1000, ['x' => 1]),
                4,
            ],
            'Timers peek of billing queue' => [
                fn () => $queen->timers()->peek('invoices', 't1'),
                4,
            ],
            'Timers list of billing queue' => [
                fn () => $queen->timers()->list('invoices'),
                4,
            ],
            'Timers count of billing queue' => [
                fn () => $queen->timers()->count('invoices', 'inv:'),
                4,
            ],
            'Timers cancel of billing queue' => [
                fn () => $queen->timers()->cancel('invoices', 't1'),
                4,
            ],
            'OffsetReads fetch of billing queue' => [
                fn () => $queen->queue('invoices')->fetch('p1'),
                4,
            ],
            'OffsetReads changedSince of billing queue' => [
                fn () => $queen->queue('invoices')->changedSince(),
                4,
            ],
            'DLQ get of billing queue' => [
                fn () => $queen->queue('invoices')->dlq()->get(),
                4,
            ],
            'Transaction push to billing queue' => [
                fn () => $queen->transaction()->queue('invoices')->push([['data' => ['n' => 1]]])->commit(),
                4,
            ],
            'Transaction ack in group 1' => [
                fn () => $queen->transaction()->ack(['transactionId' => 't', 'partitionId' => $pidGroup1, 'leaseId' => 'g1.l'])->commit(),
                4,
            ],
            'Transaction requiredLeases only' => [
                fn () => $queen->transaction()->wire([['type' => 'noop']], ['g1.l'])->commit(),
                4,
            ],
            'Transaction KV in billing' => [
                fn () => $queen->transaction()->kv('billing')->put('k', 1, ['forever' => true])->commit(),
                4,
            ],
            'Transaction guarded by billing lock' => [
                fn () => $queen->transaction()->guard($billingLock)->commit(),
                4,
            ],
            'Transaction timer on billing queue' => [
                fn () => $queen->transaction()->timers('invoices')->schedule('t1', 1000, ['x' => 1])->commit(),
                4,
            ],
            'Admin listKv billing' => [
                fn () => $queen->admin()->listKv('billing'),
                4,
            ],
        ];

        foreach ($cases as $label => [$call, $wantNode]) {
            $cluster->clear();
            $call();
            [$who, $hits] = $cluster->whoTook();
            $this->assertSame($wantNode, $who, "{$label}: reached node {$who} (" . implode(', ', $hits) . "), want node {$wantNode}");
        }

        // HighLevelConsumer (consume + consumeBatch) and ConsumerManager (sync + concurrent).
        $cluster->clear();
        $hlc = $queen->queue('invoices')->group('g')->getConsumer();
        $hlc->subscribe();
        $hlc->consume(10);
        $hlc->consumeBatch(10, 5);
        [$who, $hits] = $cluster->whoTook();
        $this->assertSame(4, $who, 'HighLevelConsumer pops must reach node 4: ' . implode(', ', $hits));

        // ConsumerManager sync worker (concurrency 1) and async workers (concurrency 2).
        $msgPopped = false;
        $cluster->setAnswer(4, static function (RequestInterface $req) use (&$msgPopped, $pidGroup1): Response {
            if (str_starts_with($req->getUri()->getPath(), '/api/v1/pop')) {
                if (!$msgPopped) {
                    $msgPopped = true;
                    return new Response(200, ['Content-Type' => 'application/json'], json_encode([
                        'messages' => [[
                            'transactionId' => 'tx-c',
                            'partitionId' => $pidGroup1,
                            'leaseId' => 'g1.lease-c',
                            'data' => ['ok' => true],
                        ]],
                    ], JSON_THROW_ON_ERROR));
                }
                return new Response(200, ['Content-Type' => 'application/json'], '{"messages":[]}');
            }
            return new Response(200, ['Content-Type' => 'application/json'], '{"processed":1}');
        });
        $cluster->clear();
        $queen->queue('invoices')->group('g')->wait(false)->limit(1)->concurrency(1)->consume(static function (): void {})->execute();
        [$who, $hits] = $cluster->whoTook();
        $this->assertSame(4, $who, 'ConsumerManager sync pop+ack must reach node 4: ' . implode(', ', $hits));

        $msgPopped = false;
        $cluster->clear();
        $queen->queue('invoices')->group('g')->wait(false)->limit(1)->concurrency(2)->consume(static function (): void {})->execute();
        [$who, $hits] = $cluster->whoTook();
        $this->assertSame(4, $who, 'ConsumerManager concurrent pop+ack must reach node 4: ' . implode(', ', $hits));
    }

    // ===========================
    // Members / Followers / Sticky / KnownURLsOnly / Repeating Node IDs
    // ===========================

    public function testMembersFollowersStickyKnownUrlsOnlyAndRepeatingNodeIds(): void
    {
        $cluster = $this->fakeCluster([1, 2, 3, 4, 5]);
        $cluster->setMap(
            'v1',
            0,
            ['billing' => 1],
            ['invoices' => 'billing'],
            [
                ['group' => 0, 'leader' => 1, 'members' => [1, 2]],
                ['group' => 1, 'leader' => 4, 'members' => [3, 4, 5]],
            ],
        );

        // members: true, followers: false, sticky: false -> round-robin across ALL members (3, 4, 5).
        $qMembersRR = $this->namespaceClient($cluster, [$cluster->url(1)], [
            'refreshMillis' => 60000,
            'members' => true,
            'followers' => false,
            'sticky' => false,
        ]);
        $cluster->clear();
        for ($i = 0; $i < 6; $i++) {
            $qMembersRR->queue('invoices')->push(['n' => $i])->execute();
        }
        $this->assertSame(2, count($cluster->took(3)));
        $this->assertSame(2, count($cluster->took(4)));
        $this->assertSame(2, count($cluster->took(5)));
        $this->assertSame(0, count($cluster->took(1)));
        $this->assertSame(0, count($cluster->took(2)));

        // members: true, followers: true, sticky: false -> round-robin across followers only (3, 5).
        $qFollowersRR = $this->namespaceClient($cluster, [$cluster->url(1)], [
            'refreshMillis' => 60000,
            'members' => true,
            'followers' => true,
            'sticky' => false,
        ]);
        $cluster->clear();
        for ($i = 0; $i < 6; $i++) {
            $qFollowersRR->queue('invoices')->push(['n' => $i])->execute();
        }
        $this->assertSame(3, count($cluster->took(3)));
        $this->assertSame(0, count($cluster->took(4)), 'leader must receive 0 requests in followers mode');
        $this->assertSame(3, count($cluster->took(5)));

        // knownUrlsOnly: true -> never routes to a node not in configured urls.
        $qKnown = $this->namespaceClient($cluster, [$cluster->url(1), $cluster->url(3)], [
            'refreshMillis' => 60000,
            'leaderOnly' => true,
            'knownUrlsOnly' => true,
        ]);
        $cluster->clear();
        $qKnown->queue('invoices')->push(['n' => 1])->execute(); // leader is node 4 (unknown) -> falls back to seed
        $this->assertSame(0, count($cluster->took(4)), 'unknown node 4 must not be routed to');
        $this->assertSame(1, count($cluster->took(1)) + count($cluster->took(3)));

        $cluster->clear();
        $qKnown->queue('orders')->push(['n' => 1])->execute(); // default group leader is node 1 (known!) -> routed
        [$who] = $cluster->whoTook();
        $this->assertSame(1, $who);

        // Repeating node IDs across sub-clusters (sub-cluster 0 has nodes 1,2; sub-cluster 1 ALSO has nodes 1,2).
        $body = json_encode([
            'version' => 'v-repeat',
            'groups' => ['default' => 0],
            'namespaces' => [['namespace' => 'billing', 'subCluster' => 1]],
            'queues' => [['queue' => 'invoices', 'namespace' => 'billing']],
            'routes' => [
                ['subCluster' => 0, 'leader' => 1, 'nodes' => [
                    ['id' => 1, 'address' => 'sc0-n1.test:6632', 'voter' => true],
                    ['id' => 2, 'address' => 'sc0-n2.test:6632', 'voter' => true],
                ]],
                ['subCluster' => 1, 'leader' => 1, 'nodes' => [
                    ['id' => 1, 'address' => 'sc1-n1.test:6632', 'voter' => true],
                    ['id' => 2, 'address' => 'sc1-n2.test:6632', 'voter' => true],
                ]],
            ],
        ], JSON_THROW_ON_ERROR);
        $router = new NamespaceRouter(
            ['http://sc0-n1.test:6632'],
            static fn (): string => $body,
            ['leaderOnly' => true],
        );
        $this->assertSame(['url' => 'http://sc0-n1.test:6632', 'group' => 0], $router->route(RouteHint::forQueue('orders')));
        $this->assertSame(['url' => 'http://sc1-n1.test:6632', 'group' => 1], $router->route(RouteHint::forQueue('invoices')));
    }

    // ===========================
    // Header observation (x-queen-sub-cluster + x-queen-group)
    // ===========================

    public function testHeaderObservationFollowsFailoverAndRefreshesOnMismatchOrMissingLeader(): void
    {
        $now = 1000.0;
        $clock = static function () use (&$now): float {
            return $now;
        };

        $cluster = $this->fakeCluster([1, 2, 3, 4]);
        $cluster->billingMap('v1');

        $lb = new LoadBalancer([$cluster->url(1)], 'namespace');
        $client = new HttpClient([
            'loadBalancer' => $lb,
            'handler' => HandlerStack::create($cluster->handler()),
        ]);
        $router = new NamespaceRouter(
            [$cluster->url(1)],
            static fn (): string => $client->getRaw(RouteMap::ROUTES_PATH),
            [
                'leaderOnly' => true,
                'refreshMillis' => 60000,
                'minRefreshGapMillis' => 500,
                'clock' => $clock,
            ],
        );
        $lb->setNamespaceRouter($router);

        // 1. Legacy headers: x-queen-group + x-queen-group-leader naming new leader 3.
        $cluster->setAnswer(4, static fn () => new Response(200, [
            'Content-Type' => 'application/json',
            'X-Queen-Group' => '1',
            'X-Queen-Group-Leader' => '3',
        ], '[{"status":"queued"}]'));

        $cluster->clear();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        [$who] = $cluster->whoTook();
        $this->assertSame(4, $who);
        $this->assertSame(1, $router->reads());

        // Within minRefreshGapMillis (500ms): immediately follows node 3 WITHOUT refreshing the map yet!
        $now += 100.0;
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        [$who] = $cluster->whoTook();
        $this->assertSame(3, $who, 'new leader named by headers must be followed immediately');
        $this->assertSame(1, $router->reads(), 'must respect minRefreshGapMillis');

        // Once minRefreshGapMillis elapses: lazy refresh runs and picks up v2!
        $cluster->setMap('v2', 0, ['billing' => 1], ['invoices' => 'billing'], [
            ['group' => 0, 'leader' => 1, 'members' => [1, 2]],
            ['group' => 1, 'leader' => 3, 'members' => [3, 4]],
        ]);
        $now += 500.0;
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        $this->assertSame(2, $router->reads());
        $this->assertSame('v2', $router->map()?->version);

        // 2. Agreeing headers (x-queen-sub-cluster + x-queen-sub-cluster-leader) ask for NO refresh.
        $cluster->setAnswer(3, static fn () => new Response(200, [
            'Content-Type' => 'application/json',
            'X-Queen-Sub-Cluster' => '1',
            'X-Queen-Sub-Cluster-Leader' => '3',
        ], '[{"status":"queued"}]'));
        for ($i = 0; $i < 4; $i++) {
            $now += 1000.0;
            $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        }
        $this->assertSame(2, $router->reads(), 'agreeing headers must not trigger extra refreshes');

        // 3. New sub-cluster headers (case-insensitive) prefer x-queen-sub-cluster* over x-queen-group*.
        $router->refresh(); // reset lastAttemptMs so we can observe immediate follow() inside minRefreshGapMillis
        $readsAtStep3 = $router->reads();
        $cluster->setAnswer(3, static fn () => new Response(200, [
            'Content-Type' => 'application/json',
            'x-queen-sub-cluster' => '1',
            'x-queen-sub-cluster-leader' => '4',
            'x-queen-group' => '1',
            'x-queen-group-leader' => '3',
        ], '[{"status":"queued"}]'));
        $cluster->clear();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        $cluster->clear();
        $now += 50.0; // still inside minRefreshGapMillis -> follow() drives next route without refetching
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        [$who] = $cluster->whoTook();
        $this->assertSame(4, $who, 'x-queen-sub-cluster-leader must take precedence over x-queen-group-leader');
        $this->assertSame($readsAtStep3, $router->reads());

        // 4. Mismatched group header (served as group 0 instead of 1) triggers refresh past minRefreshGapMillis.
        $cluster->setAnswer(4, static fn () => new Response(200, [
            'Content-Type' => 'application/json',
            'x-queen-sub-cluster' => '0',
            'x-queen-sub-cluster-leader' => '1',
        ], '[{"status":"queued"}]'));
        $cluster->setMap('v3', 0, ['billing' => 1], [], [
            ['group' => 0, 'leader' => 1, 'members' => [1, 2]],
            ['group' => 1, 'leader' => 4, 'members' => [3, 4]],
        ]);
        $readsBefore = $router->reads();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        $now += 600.0;
        $cluster->clear();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        [$who] = $cluster->whoTook();
        $this->assertSame(1, $who, 'after mismatched group header refresh, invoices moved to default group leader 1');
        $this->assertGreaterThan($readsBefore, $router->reads());
        $this->assertSame('v3', $router->map()?->version);

        // 5. Missing leader header triggers refresh past minRefreshGapMillis.
        $cluster->setAnswer(1, static fn () => new Response(200, [
            'Content-Type' => 'application/json',
            'x-queen-group' => '0',
        ], '[{"status":"queued"}]'));
        $readsBefore = $router->reads();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        $now += 600.0;
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        $this->assertGreaterThan($readsBefore, $router->reads(), 'missing leader header must trigger map refresh');
    }

    // ===========================
    // Failover, wrong_group, suspect backoff, periodic refresh, old broker
    // ===========================

    public function testFailoverWrongGroupSuspectBackoffPeriodicRefreshAndOldBrokerFallback(): void
    {
        // A. Older broker (404 on /api/v1/namespaces): the seed nodes, as with affinity,
        // and it does not re-fetch /api/v1/namespaces on every single request.
        $oldCluster = $this->fakeCluster([1, 2]);
        $oldCluster->routesBody = ''; // 404
        $oldQueen = $this->namespaceClient($oldCluster, [$oldCluster->url(1), $oldCluster->url(2)], [
            'refreshMillis' => 60000,
        ]);
        $affinityQueen = new Queen([
            'urls' => [$oldCluster->url(1), $oldCluster->url(2)],
            'loadBalancingStrategy' => 'affinity',
            'handler' => HandlerStack::create($oldCluster->handler()),
        ]);
        $used = [];
        for ($i = 0; $i < 20; $i++) {
            $oldQueen->queue("invoices-{$i}")->group('g')->wait(false)->pop();
            [$who] = $oldCluster->whoTook();
            $oldCluster->clear();
            $affinityQueen->queue("invoices-{$i}")->group('g')->wait(false)->pop();
            [$byAffinity] = $oldCluster->whoTook();
            $oldCluster->clear();
            $this->assertSame($byAffinity, $who, "invoices-{$i} goes where affinity sends it");
            $used[$who] = true;
        }
        $this->assertSame(1, $oldCluster->routeReads, 'failed map read must not be retried on every request');
        $this->assertCount(2, $used, 'both seed nodes are used');

        // B. Routed node fails (connection error) -> request fails over to configured seed node
        // and succeeds; node is suspected for suspectMillis, then recovered.
        $now = 1000.0;
        $clock = static function () use (&$now): float {
            return $now;
        };
        $cluster = $this->fakeCluster([1, 2, 3, 4]);
        $cluster->billingMap('v1');

        $lb = new LoadBalancer([$cluster->url(1)], 'namespace');
        $client = new HttpClient([
            'loadBalancer' => $lb,
            'enableFailover' => true,
            'handler' => HandlerStack::create($cluster->handler()),
        ]);
        $router = new NamespaceRouter(
            [$cluster->url(1)],
            static fn (): string => $client->getRaw(RouteMap::ROUTES_PATH),
            [
                'leaderOnly' => true,
                'refreshMillis' => 60000,
                'minRefreshGapMillis' => 500,
                'suspectMillis' => 300,
                'clock' => $clock,
            ],
        );
        $lb->setNamespaceRouter($router);

        // Prime the map.
        $router->refresh();
        $cluster->setAnswer(4, static fn (RequestInterface $req) => Create::rejectionFor(
            new ConnectException('cURL error 7: Connection refused', $req),
        ));

        $cluster->clear();
        $result = $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        $this->assertIsArray($result);
        $this->assertCount(1, $cluster->took(4), 'first attempt must go to leader 4');
        $this->assertCount(1, $cluster->took(1), 'retry must fail over to configured seed node 1');
        $this->assertTrue($router->isSuspected($cluster->url(4)));

        // While node 4 is suspected, next request skips node 4 and goes straight to seed node 1.
        $cluster->clear();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        [$who] = $cluster->whoTook();
        $this->assertSame(1, $who);

        // Bring node 4 back and advance past suspectMillis.
        $cluster->setAnswer(4, null);
        $now += 350.0;
        $cluster->clear();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        [$who] = $cluster->whoTook();
        $this->assertSame(4, $who, 'after suspectMillis expires, requests return to leader 4');

        // C. 4xx wrong_group does NOT suspect the node and does NOT retry, but DOES mark refresh needed.
        $cluster->setAnswer(4, static fn () => new Response(400, ['Content-Type' => 'application/json'], json_encode([
            'error' => 'wrong_group: not in this raft group; group=0 placed=0',
            'code' => 'wrong_group',
        ], JSON_THROW_ON_ERROR)));
        $readsBefore = $router->reads();
        $cluster->clear();
        try {
            $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
            $this->fail('400 wrong_group must throw HttpException');
        } catch (HttpException $e) {
            $this->assertSame(400, $e->statusCode);
            $this->assertSame('wrong_group', $e->errorCode);
        }
        $this->assertCount(1, $cluster->took(4), '400 wrong_group must not retry');
        $this->assertCount(0, $cluster->took(1));
        $this->assertFalse($router->isSuspected($cluster->url(4)), 'wrong_group must not suspect the node');

        $cluster->setAnswer(4, null);
        $now += 600.0; // past minRefreshGapMillis
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        $this->assertGreaterThan($readsBefore, $router->reads(), 'wrong_group must trigger map refresh');

        // D. Periodic refresh after refreshMillis picks up a new leader silently.
        $cluster->setMap('v-periodic', 0, ['billing' => 1], ['invoices' => 'billing'], [
            ['group' => 0, 'leader' => 1, 'members' => [1, 2]],
            ['group' => 1, 'leader' => 3, 'members' => [3, 4]],
        ]);
        $now += 60001.0;
        $cluster->clear();
        $client->post('/api/v1/push', ['items' => [['queue' => 'invoices']]], route: RouteHint::forQueue('invoices'));
        [$who] = $cluster->whoTook();
        $this->assertSame(3, $who, 'periodic refresh must pick up new leader 3');
        $this->assertSame('v-periodic', $router->map()?->version);

        // E. Explicit refresh() throws on failure and keeps the existing map.
        $cluster->routesBody = ''; // 404
        try {
            $router->refresh();
            $this->fail('explicit refresh() must throw on error');
        } catch (HttpException) {
            $this->assertSame('v-periodic', $router->map()?->version, 'failed refresh must keep existing map');
        }
    }

    // ===========================
    // Non-idempotent KV & Lock writes guard
    // ===========================

    public function testNonIdempotentKvAndLockWritesDoNotBlindRetryOn503(): void
    {
        $fail503 = ['status' => 503, 'json' => ['error' => 'unavailable', 'code' => 'retry']];

        // Multi-URL failover client AND single-URL retry client.
        $configs = [
            'multi-url failover' => ['urls' => ['http://a.test:6632', 'http://b.test:6632'], 'enableFailover' => true],
            'single-url retry' => ['url' => 'http://a.test:6632', 'retryAttempts' => 3, 'retryDelayMillis' => 0],
        ];

        $nonIdempotentKv = [
            'putIfAbsent' => static fn (Queen $q) => $q->kv()->putIfAbsent('ns', 'k', 1, ['ttlSeconds' => 60]),
            'incr' => static fn (Queen $q) => $q->kv()->incr('ns', 'k', 1, ['ttlSeconds' => 60]),
            'delete' => static fn (Queen $q) => $q->kv()->delete('ns', 'k'),
            'put with expect' => static fn (Queen $q) => $q->kv()->put('ns', 'k', 1, ['ttlSeconds' => 60, 'expect' => 3]),
        ];

        foreach ($configs as $mode => $baseConfig) {
            foreach ($nonIdempotentKv as $name => $call) {
                $handler = new PlanHandler([$fail503, $fail503, $fail503]);
                $queen = new Queen($baseConfig + ['handler' => HandlerStack::create($handler)]);
                try {
                    $call($queen);
                    $this->fail("{$mode} / KV {$name}: expected 503");
                } catch (HttpException $e) {
                    $this->assertSame(503, $e->statusCode);
                }
                $this->assertSame(1, $handler->count(), "{$mode} / KV {$name} must not blindly retry on 503");
            }

            // Idempotent KV get and unconditional put DO failover/retry.
            $handler = new PlanHandler([$fail503, ['status' => 200, 'json' => ['results' => [['index' => 0, 'op' => 'get', 'found' => false, 'key' => 'k']]]]]);
            $queen = new Queen($baseConfig + ['handler' => HandlerStack::create($handler)]);
            $res = $queen->kv()->get('ns', 'k');
            $this->assertFalse($res['found']);
            $this->assertSame(2, $handler->count(), "{$mode} / KV get should failover/retry on 503");

            // Non-idempotent lock ops: release, renew, owner-less acquire.
            $nonIdempotentLocks = [
                'release' => Locks::releaseOp('job', 42),
                'renew' => Locks::renewOp('job', 42, ['ttlSeconds' => 30, 'owner' => 'w1']),
                'acquire without owner' => Locks::acquireOp('job', ['ttlSeconds' => 30]),
            ];
            foreach ($nonIdempotentLocks as $name => $op) {
                $handler = new PlanHandler([$fail503, $fail503, $fail503]);
                $queen = new Queen($baseConfig + ['handler' => HandlerStack::create($handler)]);
                try {
                    $queen->locks()->batch([$op]);
                    $this->fail("{$mode} / Lock {$name}: expected 503");
                } catch (HttpException $e) {
                    $this->assertSame(503, $e->statusCode);
                }
                $this->assertSame(1, $handler->count(), "{$mode} / Lock {$name} must not blindly retry on 503");
            }

            // Owned acquire IS safe to retry (idempotent by owner).
            $handler = new PlanHandler([$fail503, ['status' => 200, 'json' => ['results' => [['index' => 0, 'op' => 'acquire', 'name' => 'job', 'acquired' => true, 'slot' => 0, 'token' => 1, 'owner' => 'w1']]]]]);
            $queen = new Queen($baseConfig + ['handler' => HandlerStack::create($handler)]);
            $res = $queen->locks()->acquire('job', ['ttlSeconds' => 30, 'owner' => 'w1']);
            $this->assertTrue($res['acquired']);
            $this->assertSame(2, $handler->count(), "{$mode} / owned lock acquire should failover/retry on 503");
        }
    }

    // ===========================
    // Admin namespace methods
    // ===========================

    public function testAdminNamespaceMethods(): void
    {
        $mapPayload = [
            'version' => 'v42',
            'groups' => ['default' => 0, 'tenantGroups' => 1],
            'namespaces' => [['namespace' => 'billing', 'subCluster' => 1]],
            'queues' => [['queue' => 'invoices', 'namespace' => 'billing']],
            'routes' => [
                ['subCluster' => 0, 'leader' => 1, 'nodes' => [['id' => 1, 'address' => 'n1:6632', 'voter' => true]]],
                ['subCluster' => 1, 'leader' => 4, 'nodes' => [['id' => 4, 'address' => 'n4:6632', 'voter' => true]]],
            ],
        ];
        $handler = new PlanHandler([
            ['status' => 200, 'json' => ['namespace' => 'billing', 'group' => 1, 'declared' => true]],
            ['status' => 200, 'json' => ['namespace' => 'billing', 'group' => 1, 'declared' => true]],
            ['status' => 200, 'json' => $mapPayload],
            ['status' => 200, 'json' => ['namespace' => 'billing', 'aliases' => ['kv' => ['rates'], 'locks' => ['invoice-run']]]],
            ['status' => 200, 'json' => ['namespace' => 'billing', 'aliases' => ['kv' => [], 'locks' => []]]],
        ]);

        $queen = new Queen([
            'url' => 'http://queen.test:6632',
            'handler' => HandlerStack::create($handler),
        ]);

        $placed = $queen->admin()->placeNamespace('billing', 1);
        $this->assertTrue($placed['declared']);

        $got = $queen->admin()->getNamespace('billing');
        $this->assertSame(1, $got['group']);

        $routes = $queen->admin()->routes();
        $this->assertInstanceOf(RouteMap::class, $routes);
        $this->assertSame('v42', $routes->version);
        $this->assertSame(1, $routes->namespaces['billing']);
        $this->assertSame('billing', $routes->queues['invoices']);
        $this->assertSame(4, $routes->groups[1]['leader']);

        $aliases = $queen->admin()->setNamespaceAliases('billing', ['rates'], ['invoice-run']);
        $this->assertSame(['rates'], $aliases['aliases']['kv']);

        $queen->admin()->setNamespaceAliases('billing');

        $this->assertSame('PUT', $handler->requests[0]->getMethod());
        $this->assertSame('/api/v1/namespaces/billing', $handler->requests[0]->getUri()->getPath());
        $this->assertSame('{"group":1}', (string) $handler->requests[0]->getBody());

        $this->assertSame('GET', $handler->requests[1]->getMethod());
        $this->assertSame('/api/v1/namespaces/billing', $handler->requests[1]->getUri()->getPath());

        $this->assertSame('GET', $handler->requests[2]->getMethod());
        $this->assertSame('/api/v1/namespaces', $handler->requests[2]->getUri()->getPath());

        $this->assertSame('PUT', $handler->requests[3]->getMethod());
        $this->assertSame('/api/v1/namespaces/billing/aliases', $handler->requests[3]->getUri()->getPath());
        $this->assertSame('{"kv":["rates"],"locks":["invoice-run"]}', (string) $handler->requests[3]->getBody());

        $this->assertSame('{"kv":[],"locks":[]}', (string) $handler->requests[4]->getBody());
    }

    // ===========================
    // Real CurlTransport routing header capture
    // ===========================

    public function testCurlTransportCapturesNamespaceRoutingHeaders(): void
    {
        if (!CurlTransport::isAvailable() || !function_exists('proc_open')) {
            $this->markTestSkipped('Needs ext-curl and proc_open.');
        }

        $server = new KeepAliveServer();
        $transport = new CurlTransport();
        $answer = $transport->request('GET', $server->url . '/routed', [], null, 5000);

        $this->assertSame(200, $answer['status']);
        $this->assertSame('1', $answer['headers']['x-queen-sub-cluster'] ?? null);
        $this->assertSame('3', $answer['headers']['x-queen-sub-cluster-leader'] ?? null);
        $this->assertSame('1', $answer['headers']['x-queen-group'] ?? null);
        $this->assertSame('3', $answer['headers']['x-queen-group-leader'] ?? null);
    }

    // ===========================
    // Nodes this client cannot reach
    // ===========================

    /** A map whose one group, the default, has its nodes at these addresses; the first one leads. */
    private static function mapNaming(string $version, string ...$addresses): string
    {
        $nodes = [];
        foreach ($addresses as $i => $address) {
            $nodes[] = ['id' => $i + 1, 'address' => $address, 'voter' => true];
        }

        return json_encode([
            'version' => $version,
            'namespaces' => [],
            'queues' => [],
            'groups' => ['default' => 0],
            'routes' => [['group' => 0, 'leader' => 1, 'nodes' => $nodes]],
        ], JSON_THROW_ON_ERROR);
    }

    public function testANodeThatDoesNotAnswerIsAskedLessAndLessOftenAndGetsNoRequest(): void
    {
        $now = 0.0;
        $asked = [];
        $answers = false;
        $map = self::mapNaming('v1', 'a:1', 'b:1');
        $router = new NamespaceRouter(
            ['http://seed:1'],
            static fn (): string => $map,
            ['followers' => false, 'seed' => 0, 'refreshMillis' => 10_000_000, 'clock' => static function () use (&$now): float {
                return $now;
            }],
            static function (string $base) use (&$asked, &$answers, &$now, $map): string {
                $asked[$base][] = intdiv((int) $now, 1000);

                return $answers ? $map : throw new \RuntimeException('no route to host');
            },
        );

        // One question per request at most: a client that must wait for its
        // answer waits once.
        $this->assertNull($router->route(new RouteHint()));
        $this->assertSame(['http://a:1' => [0]], $asked);
        $this->assertNull($router->route(new RouteHint()));
        $this->assertSame(['http://a:1' => [0], 'http://b:1' => [0]], $asked);

        for ($now = 0.0; $now <= 200_000; $now += 1000) {
            $this->assertNull($router->route(new RouteHint()));
        }
        // 5, 10, 20, 40, then 60 seconds apart.
        $this->assertSame([0, 5, 15, 35, 75, 135, 195], $asked['http://a:1']);

        // Once it answers it is used, and asked no more.
        $answers = true;
        $now = 1_000_000.0;
        $asked = [];
        $this->assertSame(['url' => 'http://a:1', 'group' => 0], $router->route(new RouteHint()));
        $this->assertSame(['url' => 'http://a:1', 'group' => 0], $router->route(new RouteHint()));
        $this->assertSame(['http://a:1' => [1000]], $asked);

        // One that failed a request has to answer again first.
        $answers = false;
        $router->failed('http://a:1');
        $now += 5000;
        $asked = [];
        $this->assertNotSame('http://a:1', $router->route(new RouteHint())['url'] ?? null);
        $this->assertSame(['http://a:1'], array_keys($asked));
    }

    public function testAnotherClusterAtAnAddressOfTheMapGetsNoRequest(): void
    {
        $theirs = self::mapNaming('theirs', 'a:1');
        $router = new NamespaceRouter(
            ['http://seed:1'],
            static fn (): string => self::mapNaming('ours', 'a:1'),
            ['suspectMillis' => 0],
            static function () use (&$theirs): string {
                return $theirs;
            },
        );
        $this->assertNull($router->route(new RouteHint()));
        $this->assertNull($router->route(new RouteHint()));

        // The same map: it is one of ours.
        $theirs = self::mapNaming('ours', 'a:1');
        $this->assertSame('http://a:1', $router->route(new RouteHint())['url'] ?? null);
    }

    public function testASilentAddressHoldsUpOneRequestBrieflyAndNoOther(): void
    {
        if (!CurlTransport::isAvailable() || !function_exists('proc_open')) {
            $this->markTestSkipped('Needs ext-curl and proc_open.');
        }
        // It accepts connections and never answers.
        $silent = stream_socket_server('tcp://127.0.0.1:0');
        $this->assertNotFalse($silent);
        $map = self::mapNaming('v1', (string) stream_socket_get_name($silent, false));
        $server = new KeepAliveServer();
        $client = new HttpClient([
            'loadBalancer' => new LoadBalancer([$server->url], 'namespace'),
        ]);
        $router = $client->getLoadBalancer()?->getNamespaceRouter();
        $this->assertNotNull($router);
        (new \ReflectionProperty($router, 'fetch'))->setValue($router, static fn (): string => $map);

        $took = [];
        for ($i = 0; $i < 5; $i++) {
            $started = hrtime(true);
            $client->get('/routed', route: RouteHint::forQueue('invoices'));
            $took[] = (hrtime(true) - $started) / 1e9;
        }
        $this->assertLessThan(2.0, $took[0], 'the request that asked');
        $this->assertLessThan(0.5, max(array_slice($took, 1)), 'the ones after it');
    }

    public function testASingleConfiguredNodeGetsTheAttemptsItAlwaysHad(): void
    {
        // [strategy, the node the map routes to]
        foreach ([['affinity', null], ['namespace', null], ['namespace', 1], ['namespace', 2]] as [$strategy, $routed]) {
            $what = $strategy . ' routed to ' . ($routed ?? 'none');
            $cluster = $this->fakeCluster([1, 2]);
            $cluster->routesBody = $routed !== null ? self::mapNaming('v1', $cluster->addr($routed)) : '';
            $calls = 0;
            $cluster->setAnswer(1, static function () use (&$calls): Response {
                return ++$calls < 3
                    ? new Response(500, ['Content-Type' => 'application/json'], '{"error":"boom"}')
                    : new Response(200, ['Content-Type' => 'application/json'], '[{"status":"queued"}]');
            });
            $cluster->setAnswer(2, static fn (): Response => new Response(500, ['Content-Type' => 'application/json'], '{"error":"boom"}'));
            $queen = new Queen([
                'urls' => [$cluster->url(1)],
                'loadBalancingStrategy' => $strategy,
                'retryDelayMillis' => 0,
                'handler' => HandlerStack::create($cluster->handler()),
            ]);
            $queen->queue('invoices')->push(['n' => 1])->execute();
            $this->assertCount(3, $cluster->took(1), $what);
            $this->assertCount($routed === 2 ? 1 : 0, $cluster->took(2), $what);
        }
    }

    // ===========================
    // Fake cluster test harness
    // ===========================

    /** @param list<int> $ids */
    private function fakeCluster(array $ids): object
    {
        return new class ($ids) {
            /** @var array<int, string> */
            private array $urls = [];
            /** @var array<string, int> */
            private array $hostToId = [];
            /** @var array<int, list<string>> */
            private array $hits = [];
            /** @var array<int, ?\Closure> */
            private array $answers = [];
            public string $routesBody = '';
            public int $routeReads = 0;

            /** @param list<int> $ids */
            public function __construct(array $ids)
            {
                foreach ($ids as $id) {
                    $host = "node{$id}.test:6632";
                    $this->urls[$id] = "http://{$host}";
                    $this->hostToId[$host] = $id;
                    $this->hits[$id] = [];
                    $this->answers[$id] = null;
                }
            }

            public function url(int $id): string
            {
                return $this->urls[$id];
            }

            public function addr(int $id): string
            {
                return "node{$id}.test:6632";
            }

            /**
             * @param array<string, int> $namespaces
             * @param array<string, string> $queues
             * @param list<array{group: int, leader: int, members: list<int>}> $groups
             */
            public function setMap(string $version, int $default, array $namespaces, array $queues, array $groups): void
            {
                $ns = [];
                foreach ($namespaces as $name => $group) {
                    $ns[] = ['namespace' => $name, 'group' => $group];
                }
                $qs = [];
                foreach ($queues as $queue => $namespace) {
                    $qs[] = ['queue' => $queue, 'namespace' => $namespace];
                }
                $rs = [];
                foreach ($groups as $g) {
                    $nodes = [];
                    foreach ($g['members'] as $memberId) {
                        $nodes[] = ['id' => $memberId, 'address' => $this->addr($memberId), 'voter' => true];
                    }
                    $rs[] = [
                        'group' => $g['group'],
                        'leader' => $g['leader'] !== 0 ? $g['leader'] : null,
                        'nodes' => $nodes,
                    ];
                }
                $this->routesBody = json_encode([
                    'version' => $version,
                    'namespaces' => $ns,
                    'queues' => $qs,
                    'groups' => ['default' => $default, 'tenantGroups' => 1],
                    'routes' => $rs,
                ], JSON_THROW_ON_ERROR);
            }

            public function billingMap(string $version): void
            {
                $this->setMap(
                    $version,
                    0,
                    ['billing' => 1],
                    ['invoices' => 'billing'],
                    [
                        ['group' => 0, 'leader' => 1, 'members' => [1, 2]],
                        ['group' => 1, 'leader' => 4, 'members' => [3, 4]],
                    ],
                );
            }

            public function setAnswer(int $id, ?\Closure $answer): void
            {
                $this->answers[$id] = $answer;
            }

            public function clear(): void
            {
                foreach (array_keys($this->hits) as $id) {
                    $this->hits[$id] = [];
                }
            }

            /** @return list<string> */
            public function took(int $id): array
            {
                $out = $this->hits[$id] ?? [];
                $this->hits[$id] = [];
                return $out;
            }

            /** @return array{0: int, 1: list<string>} */
            public function whoTook(): array
            {
                $who = 0;
                $hits = [];
                foreach (array_keys($this->hits) as $id) {
                    $h = $this->took($id);
                    if ($h !== []) {
                        if ($who !== 0) {
                            return [0, array_merge($hits, $h)];
                        }
                        $who = $id;
                        $hits = $h;
                    }
                }
                return [$who, $hits];
            }

            public function handler(): \Closure
            {
                return function (RequestInterface $request): PromiseInterface {
                    $uri = $request->getUri();
                    $hostPort = $uri->getHost() . ($uri->getPort() !== null ? ':' . $uri->getPort() : '');
                    $id = $this->hostToId[$hostPort] ?? null;
                    if ($id === null) {
                        return Create::rejectionFor(new ConnectException("unknown host {$hostPort}", $request));
                    }

                    if ($request->getMethod() === 'GET' && $uri->getPath() === RouteMap::ROUTES_PATH) {
                        $this->routeReads++;
                        if ($this->routesBody === '') {
                            return new FulfilledPromise(new Response(404, ['Content-Type' => 'application/json'], '{"error":"not found"}'));
                        }
                        return new FulfilledPromise(new Response(200, ['Content-Type' => 'application/json'], $this->routesBody));
                    }

                    $this->hits[$id][] = $request->getMethod() . ' ' . $uri->getPath();
                    $answer = $this->answers[$id];
                    if ($answer !== null) {
                        $res = $answer($request);
                        return $res instanceof PromiseInterface ? $res : new FulfilledPromise($res);
                    }

                    $defaultBody = $uri->getPath() === '/api/v1/push' ? '[{"status":"queued"}]' : '{}';
                    return new FulfilledPromise(new Response(200, ['Content-Type' => 'application/json'], $defaultBody));
                };
            }
        };
    }

    /** @param list<string> $urls */
    private function namespaceClient(object $cluster, array $urls, array $namespaceRouting = []): Queen
    {
        return new Queen([
            'urls' => $urls,
            'loadBalancingStrategy' => 'namespace',
            'namespaceRouting' => $namespaceRouting,
            'retryAttempts' => 2,
            'retryDelayMillis' => 0,
            'enableFailover' => true,
            'handler' => HandlerStack::create($cluster->handler()),
        ]);
    }
}
