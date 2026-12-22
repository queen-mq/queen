<?php

namespace Queen\Tests;

use GuzzleHttp\Promise\FulfilledPromise;
use GuzzleHttp\Promise\RejectedPromise;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Queen\Buffer\BufferManager;
use Queen\Builders\PushBuilder;
use Queen\Exceptions\PushRejectedException;
use Queen\Http\HttpClient;

/**
 * A push answers 201 with a status per item. Only `failed`, a 1.x broker's, was
 * read as a refusal, and the buffer read none: what a 2.x broker refused with
 * `error` was reported as nothing at all, or as buffered, and was gone.
 */
class RefusedItemsTest extends TestCase
{
    private const HELD = 'its partition is held';

    private const OPTIONS = [
        'messageCount' => 3,
        'timeMillis' => 99999,
        'maxSize' => 12,
        'retryDelayMillis' => 1,
        'maxWaitMillis' => 2000,
    ];

    /** @var list<list<int>> the payloads of each request */
    private array $sent = [];

    /** @var list<int> */
    private array $stored = [];

    /**
     * A broker that stores each payload, except that it refuses it as often as
     * $refusals says.
     *
     * @param array<int, int> $refusals
     */
    private function broker(array $refusals, string $status = 'error'): HttpClient
    {
        $answer = function (string $path, array $body) use (&$refusals, $status): array {
            $this->assertSame('/api/v1/push', $path);
            $payloads = array_column($body['items'], 'payload');
            $this->sent[] = $payloads;

            return array_map(function (int $payload) use (&$refusals, $status): array {
                if (($refusals[$payload] ?? 0) > 0) {
                    $refusals[$payload]--;
                    return ['status' => $status, 'error' => self::HELD];
                }
                $this->stored[] = $payload;
                return ['status' => 'queued'];
            }, $payloads);
        };
        $client = $this->createStub(HttpClient::class);
        $client->method('post')->willReturnCallback($answer);
        $client->method('postAsync')->willReturnCallback(
            fn (string $path, array $body) => new FulfilledPromise($answer($path, $body))
        );

        return $client;
    }

    private function fill(BufferManager $manager, int $count, string $address = 'q/p'): void
    {
        for ($n = 0; $n < $count; $n++) {
            $manager->addMessage($address, ['payload' => $n], self::OPTIONS);
        }
    }

    #[DataProvider('refusals')]
    public function testARefusedMessageGoesBackToTheFrontUntilItLands(string $status): void
    {
        $manager = new BufferManager(
            $this->broker([1 => 4, 2 => 1], $status),
            fn () => $this->fail('nothing is dropped')
        );
        $this->fill($manager, 4);
        $manager->flushBuffer('q/p');

        $this->assertSame([[0, 1, 2], [1, 2], [1], [1], [1], [3]], $this->sent);
        $this->assertSame([0, 2, 1, 3], $this->stored);
        $stats = $manager->getStats();
        $this->assertSame([0, 0], [$stats['totalBufferedMessages'], $stats['droppedMessages']]);
    }

    public static function refusals(): array
    {
        return [['error'], ['failed'], ['something-new']];
    }

    public function testAMessageTheBrokerKeepsRefusingIsDroppedAndReported(): void
    {
        $told = [];
        $manager = new BufferManager(
            $this->broker([1 => 1000]),
            function (array $items, \Throwable $error) use (&$told): void {
                $told[] = [array_column($items, 'payload'), $error->getMessage()];
            }
        );
        $this->fill($manager, 3);

        $this->assertSame([[0, 1, 2], [1], [1], [1], [1]], $this->sent);
        $why = '1 buffered message(s) for q/p refused by the broker 5 times and dropped: ' . self::HELD;
        $this->assertSame([[[1], $why]], $told);
        $stats = $manager->getStats();
        $this->assertSame([0, 1], [$stats['totalBufferedMessages'], $stats['droppedMessages']]);
    }

    public function testWithoutAHookTheLossIsInTheErrorLog(): void
    {
        $log = tempnam(sys_get_temp_dir(), 'queen');
        $saved = ini_set('error_log', $log);
        try {
            $manager = new BufferManager($this->broker([0 => 1000]));
            $this->fill($manager, 1);
            $manager->flushBuffer('q/p');
            $this->assertStringContainsString(
                '[queen buffer] 1 buffered message(s) for q/p refused by the broker 5 times and dropped',
                file_get_contents($log)
            );
        } finally {
            ini_set('error_log', $saved);
            unlink($log);
        }
    }

    public function testPastTheDeadlineTheCallerIsToldAndTheMessageStays(): void
    {
        $manager = new BufferManager($this->broker([1 => 1]));
        $options = ['retryDelayMillis' => 50, 'maxWaitMillis' => 1] + self::OPTIONS;
        foreach ([0, 1] as $n) {
            $manager->addMessage('q/p', ['payload' => $n], $options);
        }
        try {
            $manager->flushBuffer('q/p');
            $this->fail('one message is not stored');
        } catch (\RuntimeException $error) {
            $this->assertSame(
                '1 of 2 buffered message(s) for q/p refused by the broker, still in the buffer: ' . self::HELD,
                $error->getMessage()
            );
        }
        $this->assertSame(1, $manager->getStats()['totalBufferedMessages']);
        $manager->flushBuffer('q/p');
        $this->assertSame([0, 1], $this->stored);
    }

    /**
     * Every buffer at once: a refused message and a batch whose request failed
     * go back in the order they had, and a failed request is not a refusal.
     */
    public function testAFlushOfEveryBufferKeepsTheOrderOfWhatGoesBack(): void
    {
        $broker = $this->broker([10 => 4, 1 => 1]);
        $requests = 0;
        $client = $this->createStub(HttpClient::class);
        $client->method('post')->willReturnCallback($broker->post(...));
        $client->method('postAsync')->willReturnCallback(
            function (string $path, array $body) use ($broker, &$requests) {
                return ++$requests === 2
                    ? new RejectedPromise(new \RuntimeException('connection reset'))
                    : $broker->postAsync($path, $body);
            }
        );
        $manager = new BufferManager($client, fn () => $this->fail('nothing is dropped'));
        // Seven in three batches: the first is refused in part, the second's
        // request fails, the third lands.
        $options = ['messageCount' => 100] + self::OPTIONS;
        foreach ([0, 1, 2, 3, 4, 5, 6] as $n) {
            $manager->addMessage('q/p', ['payload' => $n], $options);
        }
        $manager->addMessage('q/other', ['payload' => 10], $options);
        $this->setMessageCount($manager, 'q/p', 3);
        $manager->flushAllBuffers();

        $this->assertSame([[0, 1, 2], [6], [10], [1, 3, 4], [5], [10], [10], [10], [10]], $this->sent);
        $this->assertSame([0, 2, 6, 1, 3, 4, 5, 10], $this->stored);
        $this->assertSame(0, $manager->getStats()['totalBufferedMessages']);
    }

    /** What a hook throws reaches the caller of the flush, and costs no other queue a message. */
    public function testAHookThatThrowsLosesNoOtherMessage(): void
    {
        $manager = new BufferManager(
            $this->broker([1 => 1000, 2 => 4]),
            fn (array $items, \Throwable $error) => throw $error
        );
        $manager->addMessage('a/p', ['payload' => 1], self::OPTIONS);
        $manager->addMessage('b/p', ['payload' => 2], self::OPTIONS);
        try {
            $manager->flushAllBuffers();
            $this->fail('one message is lost');
        } catch (\RuntimeException $error) {
            $this->assertStringContainsString('1 buffered message(s) for a/p refused', $error->getMessage());
        }
        $this->assertSame([2], $this->stored);
    }

    private function setMessageCount(BufferManager $manager, string $address, int $count): void
    {
        $buffers = (new \ReflectionProperty($manager, 'buffers'))->getValue($manager);
        $options = new \ReflectionProperty($buffers[$address], 'options');
        $options->setValue($buffers[$address], ['messageCount' => $count] + $options->getValue($buffers[$address]));
    }

    private function push(array $answer, int $items): PushBuilder
    {
        $client = $this->createStub(HttpClient::class);
        $client->method('post')->willReturn($answer);
        $formatted = array_map(
            fn (int $n) => ['queue' => 'q', 'partition' => 'p', 'payload' => $n, 'transactionId' => "t{$n}"],
            range(0, $items - 1)
        );

        return new PushBuilder($client, new BufferManager($client), 'q', 'p', $formatted, null);
    }

    public function testARefusedItemThrowsWithTheWholeAnswer(): void
    {
        $answer = [['status' => 'queued'], ['status' => 'error', 'error' => self::HELD], ['status' => 'duplicate']];
        try {
            $this->push($answer, 3)->execute();
            $this->fail('one item is not stored');
        } catch (PushRejectedException $error) {
            $this->assertSame(self::HELD, $error->getMessage());
            $this->assertSame([1], array_column($error->failed, 'payload'));
            $this->assertSame($answer, $error->results);
        }
    }

    #[DataProvider('answers')]
    public function testEveryStatusThatIsNotAStoredOneIsARefusal(array $result, string $why): void
    {
        $this->expectException(PushRejectedException::class);
        $this->expectExceptionMessage("2 of 2 pushed items rejected: {$why}");
        $this->push([$result, $result], 2)->execute();
    }

    public static function answers(): array
    {
        return [
            [['status' => 'failed', 'error' => "a 1.x broker's"], "a 1.x broker's"],
            [['status' => 'error'], 'push rejected by the broker (item status: "error")'],
            [['status' => 'new'], 'push rejected by the broker (item status: "new")'],
            [['index' => 0], 'push rejected by the broker (item status: missing)'],
        ];
    }

    public function testTheCallbacksGetTheirOwnItems(): void
    {
        $told = [];
        $held = ['status' => 'error', 'error' => self::HELD];
        $this->push([['status' => 'queued'], $held, ['status' => 'duplicate'], ['status' => 'buffered']], 4)
            ->onSuccess(function (array $items) use (&$told) { $told['success'] = array_column($items, 'payload'); })
            ->onError(function (array $items, \Throwable $why) use (&$told) {
                $told['error'] = [array_column($items, 'payload'), $why->getMessage()];
            })
            ->onDuplicate(function (array $items) use (&$told) { $told['duplicate'] = array_column($items, 'payload'); })
            ->execute();
        ksort($told);
        $this->assertSame(['duplicate' => [2], 'error' => [[1], self::HELD], 'success' => [0, 3]], $told);
    }
}
