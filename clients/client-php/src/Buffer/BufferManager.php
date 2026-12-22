<?php

namespace Queen\Buffer;

use Queen\Http\HttpClient;
use Queen\Http\RouteHint;
use Queen\Support\Defaults;
use Queen\Support\PushResults;

class BufferManager
{
    private HttpClient $httpClient;
    /** @var array<string, MessageBuffer> */
    private array $buffers = [];
    private int $flushCount = 0;
    private int $dropped = 0;
    private ?\Closure $onError;
    /** @var array<string, float> the reports made in the error log, each with when */
    private array $said = [];

    /**
     * @param callable(list<array>, \Throwable): void|null $onError Called with
     *   the messages the broker refused MessageBuffer::MAX_REFUSED_ATTEMPTS
     *   times, which are dropped then, and why. What it throws ends the flush,
     *   and the caller of that gets it. Null: they are reported in PHP's error
     *   log.
     */
    public function __construct(HttpClient $httpClient, ?callable $onError = null)
    {
        $this->httpClient = $httpClient;
        $this->onError = $onError === null ? null : $onError(...);
    }

    /**
     * @param Destination|null $destination Where this address drains to
     *   (Buffer/Sink.php), read ONLY when the buffer is created — like the
     *   options beside it, the first push to an address fixes it for the
     *   buffer's lifetime. Null means the durable push, which is what every
     *   caller that predates ephemeral queues passes.
     */
    public function addMessage(
        string $queueAddress,
        array $formattedMessage,
        array $bufferOptions,
        ?Destination $destination = null
    ): void {
        if (!isset($this->buffers[$queueAddress])) {
            $this->buffers[$queueAddress] = new MessageBuffer(
                $queueAddress,
                MessageBuffer::normalizeOptions($bufferOptions),
                fn(string $addr) => $this->doFlush($addr),
                $destination
            );
        }

        $buffer = $this->buffers[$queueAddress];

        // Check time-based trigger before adding (since PHP has no background
        // timers). The same absence is why the maxSize bound inside add() is
        // enforced by flushing inline instead of parking: there is no other
        // thread that could drain the buffer while this one waits.
        $buffer->checkTimeTrigger();

        // May throw: the bound refuses to grow past maxSize, and the flush this
        // triggers rethrows if it cannot land inside its deadline. Either way
        // the message is UNCONFIRMED and the caller is told so, instead of the
        // pre-2026-08-20 behavior of appending to an unbounded array and
        // reporting success for messages that only lived in this process.
        $buffer->add($formattedMessage);
    }

    /**
     * Flush callback handed to every MessageBuffer: invoked inline, on the add
     * path, when the count trigger fires or the buffer hits its bound.
     */
    private function doFlush(string $queueAddress): void
    {
        $buffer = $this->buffers[$queueAddress] ?? null;
        if ($buffer === null || $buffer->getMessageCount() === 0) {
            return;
        }

        // NOTE: a drained buffer is deliberately kept in $buffers rather than
        // retired here. Retiring it mid-add orphaned the object the caller was
        // still holding — MessageBuffer::add() would append to a buffer no
        // longer reachable from $buffers, so that message was invisible to
        // getStats(), never flushed, and silently lost on the next add. Only
        // the explicit end-of-life paths (flushBuffer/flushAllBuffers/cleanup)
        // retire buffers. Keeping it also keeps the buffer's own options alive
        // instead of re-deriving them from whichever caller pushes next.
        $this->sendUntilDrained($queueAddress, $buffer);
    }

    /**
     * Send a buffer's messages in batches of messageCount, retrying a batch
     * that failed to send after retryDelayMillis, until the buffer drains or
     * the maxWaitMillis deadline expires.
     *
     * This retry loop IS the "block until capacity frees" of the Go/JS/Rust
     * SDKs, rewritten for a runtime with no background flusher: there is no
     * other thread making progress, so the only useful thing a full buffer can
     * do is keep trying to send, here, on the caller's stack.
     *
     * A failed batch goes back to the FRONT of the buffer, in order, before
     * anything else happens — it is never dropped and the failure is never
     * swallowed. When the deadline expires the original transport error is
     * rethrown with every message still queued: the caller learns the messages
     * were not accepted, and can retry, persist them, or fail the request.
     *
     * The deadline bounds the retry loop and is checked BETWEEN attempts; a
     * single in-flight POST is bounded by the HTTP client's own timeoutMillis.
     *
     * A POST that succeeds can still refuse messages: the answer has a status
     * for each (PushResults). Those go back to the front too and are sent
     * again, until they are refused for the last time: then they are dropped
     * and reported.
     */
    private function sendUntilDrained(
        string $queueAddress,
        MessageBuffer $buffer,
        bool $retireWhenDrained = false
    ): void {
        $options = $buffer->getOptions();
        $batchSize = $options['messageCount'];
        $retryDelayMicros = (int) ($options['retryDelayMillis'] * 1000);
        $deadline = microtime(true) + ($options['maxWaitMillis'] / 1000);
        // WHERE a batch goes is the buffer's own destination (Buffer/Sink.php),
        // not a constant in this loop: everything below — the extract, the
        // restore at the front, the retry, the deadline — is about ordering and
        // loss, and none of it knows or needs to know which route it lands on.
        $destination = $buffer->getDestination();

        while ($buffer->getMessageCount() > 0) {
            $buffer->setFlushing(true);
            $messages = $buffer->extractMessages($batchSize);
            if (empty($messages)) {
                break;
            }

            $durable = $destination->sink->path === '/api/v1/push';
            try {
                $route = $durable ? RouteHint::forPush($messages) : null;
                $answer = $this->httpClient->post($destination->sink->path, $destination->format($messages), route: $route);
                $this->flushCount++;
                $error = null;
            } catch (\Throwable $error) {
                $buffer->restoreMessages($messages);
            }

            if ($error === null) {
                $refused = $durable ? PushResults::refused(count($messages), $answer) : [];
                $dropped = $buffer->takeBack($messages, $refused);
                if ($dropped !== []) {
                    $this->reportDropped($queueAddress, $dropped, reset($refused));
                }
                if (count($refused) === count($dropped)) {
                    continue;
                }
                $error = new \RuntimeException(sprintf(
                    '%d of %d buffered message(s) for %s refused by the broker, still in the buffer: %s',
                    count($refused) - count($dropped),
                    count($messages),
                    $queueAddress,
                    reset($refused)
                ));
            }

            // Give up only when the next attempt could not start inside the
            // deadline. The first attempt always happens, so a caller with a
            // tiny maxWaitMillis still gets one real try before the raise
            // rather than an unattempted failure.
            if (microtime(true) + ($retryDelayMicros / 1000000) > $deadline) {
                throw $error;
            }

            usleep($retryDelayMicros);
        }

        if ($retireWhenDrained && $buffer->getMessageCount() === 0) {
            unset($this->buffers[$queueAddress]);
        }
    }

    /**
     * Say that messages are lost: to the hook, else in the error log, the same
     * report at most every 30 s.
     *
     * @param list<array> $messages
     */
    private function reportDropped(string $queueAddress, array $messages, string $why): void
    {
        $this->dropped += count($messages);
        $error = new \RuntimeException(sprintf(
            '%d buffered message(s) for %s refused by the broker %d times and dropped: %s',
            count($messages),
            $queueAddress,
            MessageBuffer::MAX_REFUSED_ATTEMPTS,
            $why
        ));
        if ($this->onError !== null) {
            ($this->onError)($messages, $error);
            return;
        }

        $report = $error->getMessage();
        $now = microtime(true);
        if ($now - ($this->said[$report] ?? 0.0) >= 30.0) {
            $this->said[$report] = $now;
            error_log("[queen buffer] {$report}");
        }
    }

    public function flushBuffer(string $queueAddress): void
    {
        $buffer = $this->buffers[$queueAddress] ?? null;
        if ($buffer === null) {
            return;
        }

        $this->sendUntilDrained($queueAddress, $buffer, true);
    }

    /**
     * Flush all buffers concurrently using async HTTP.
     * Each buffer's batches are extracted up front, then all sent in parallel.
     *
     * The batches live OUTSIDE their buffers between extraction and settle,
     * which is why every failure path below has to put them back — in order,
     * into a buffer that still carries the caller's own options — before it
     * does anything else. Whatever the concurrent pass could not deliver is
     * then retried sequentially through sendUntilDrained(), so the "a failed
     * batch is re-queued and retried, never dropped" contract holds here too
     * and not only on the add path.
     */
    public function flushAllBuffers(): void
    {
        $addresses = array_keys($this->buffers);

        if (empty($addresses)) {
            return;
        }

        // Collect all batches from all buffers
        $batches = []; // [[messages, address], ...]
        $optionsByAddress = [];
        $destinationByAddress = [];
        foreach ($addresses as $address) {
            $buffer = $this->buffers[$address] ?? null;
            if ($buffer === null || $buffer->getMessageCount() === 0) {
                continue;
            }

            $options = $buffer->getOptions();
            $optionsByAddress[$address] = $options;
            $destinationByAddress[$address] = $buffer->getDestination();
            $batchSize = $options['messageCount'];
            $buffer->setFlushing(true);

            while ($buffer->getMessageCount() > 0) {
                $messages = $buffer->extractMessages($batchSize);
                if (!empty($messages)) {
                    $batches[] = [$messages, $address];
                }
            }
        }

        if (empty($batches)) {
            foreach ($addresses as $address) {
                unset($this->buffers[$address]);
            }
            return;
        }

        // Send all batches concurrently
        $promises = [];
        foreach ($batches as $i => [$messages, $address]) {
            // Each address keeps its own route and envelope here too: a
            // concurrent pass that posted every batch to the durable path would
            // deliver an ephemeral queue's messages to the log engine.
            $destination = $destinationByAddress[$address] ?? Destination::durable();
            $route = $destination->sink->path === '/api/v1/push' ? RouteHint::forPush($messages) : null;
            $promises[$i] = $this->httpClient->postAsync(
                $destination->sink->path,
                $destination->format($messages),
                route: $route,
            );
        }

        $results = HttpClient::settleAll($promises);

        // Collect per address what the broker does not have, keeping the
        // batches in the order they were extracted: a batch whose request
        // failed, and the messages refused inside an answer. They have to be
        // put back in ONE pass per address: one at a time as the results are
        // walked would unshift each failed batch in front of the previous one,
        // which reverses the stream for any buffer that failed more than one.
        $sentByAddress = [];
        $notTakenByAddress = [];
        ksort($results);
        foreach ($results as $i => $outcome) {
            [$messages, $address] = $batches[$i];
            $first = count($sentByAddress[$address] ?? []);
            foreach ($messages as $message) {
                $sentByAddress[$address][] = $message;
            }
            if ($outcome['state'] !== 'fulfilled') {
                foreach (array_keys($messages) as $at) {
                    $notTakenByAddress[$address][$first + $at] = null;
                }
                continue;
            }

            $this->flushCount++;
            $destination = $destinationByAddress[$address] ?? Destination::durable();
            if ($destination->sink->path === '/api/v1/push') {
                foreach (PushResults::refused(count($messages), $outcome['value'] ?? null) as $at => $why) {
                    $notTakenByAddress[$address][$first + $at] = $why;
                }
            }
        }

        $reports = [];
        foreach ($sentByAddress as $address => $messages) {
            if (!isset($this->buffers[$address])) {
                // Re-create with the buffer's OWN options. Re-creating it from
                // Defaults::BUFFER_DEFAULTS silently retuned a caller's
                // thresholds — a producer that asked for messageCount 5000
                // came back from a failed flush batching at 100, and its
                // maxSize bound moved with it.
                $this->buffers[$address] = new MessageBuffer(
                    $address,
                    $optionsByAddress[$address] ?? Defaults::BUFFER_DEFAULTS,
                    fn(string $addr) => $this->doFlush($addr),
                    // Its OWN destination, for the same reason as its own
                    // options: a re-created buffer that fell back to the
                    // durable sink would retry an ephemeral queue's batch
                    // against /api/v1/push and quietly change its storage class.
                    $destinationByAddress[$address] ?? null
                );
            }
            $notTaken = $notTakenByAddress[$address] ?? [];
            $dropped = $this->buffers[$address]->takeBack($messages, $notTaken);
            if ($dropped !== []) {
                $why = array_filter($notTaken, is_string(...));
                $reports[] = [(string) $address, $dropped, reset($why)];
            }
        }

        // Every message is back in its buffer: a hook may throw now.
        $retryErrors = [];
        foreach ($reports as $report) {
            try {
                $this->reportDropped(...$report);
            } catch (\Throwable $error) {
                $retryErrors[] = $error;
            }
        }

        // Retry what the concurrent pass could not deliver, one address at a
        // time, each under its own maxWaitMillis deadline. A transient failure
        // that the retry recovers from is a success, so it must not raise:
        // only messages still sitting in a buffer at the end are an error.
        foreach (array_keys($notTakenByAddress) as $address) {
            $buffer = $this->buffers[$address] ?? null;
            if ($buffer === null || $buffer->getMessageCount() === 0) {
                continue;
            }
            try {
                $this->sendUntilDrained($address, $buffer, true);
            } catch (\Throwable $error) {
                $retryErrors[] = $error;
            }
        }

        // Clean up only successful buffers
        foreach ($addresses as $address) {
            $buffer = $this->buffers[$address] ?? null;
            if ($buffer !== null && $buffer->getMessageCount() === 0) {
                unset($this->buffers[$address]);
            }
        }

        // Throw the first error: a batch still undelivered, or the hook's own
        if (!empty($retryErrors)) {
            throw $retryErrors[0];
        }
    }

    public function getStats(): array
    {
        $totalBufferedMessages = 0;
        $oldestBufferAge = 0.0;

        foreach ($this->buffers as $buffer) {
            $totalBufferedMessages += $buffer->getMessageCount();
            $age = $buffer->getFirstMessageAge();
            $oldestBufferAge = max($oldestBufferAge, $age);
        }

        return [
            'activeBuffers' => count($this->buffers),
            'totalBufferedMessages' => $totalBufferedMessages,
            'oldestBufferAge' => $oldestBufferAge,
            'flushesPerformed' => $this->flushCount,
            'droppedMessages' => $this->dropped,
        ];
    }

    public function cleanup(): void
    {
        foreach ($this->buffers as $buffer) {
            $buffer->cleanup();
        }
        $this->buffers = [];
    }
}
