<?php

namespace Queen\Exceptions;

/**
 * The broker answered a push and refused some of its items.
 *
 * `$failed` are the refused items, each with its `result` and `error`;
 * `$results` is the whole answer, one result per item in input order: the
 * others are stored, so only `$failed` is to be pushed again.
 */
class PushRejectedException extends \RuntimeException
{
    /**
     * @param list<array<string, mixed>> $failed
     * @param array<int, mixed> $results
     */
    public function __construct(public readonly array $failed, public readonly array $results)
    {
        $first = $failed[0]['error'];
        parent::__construct(count($failed) === 1
            ? $first
            : sprintf('%d of %d pushed items rejected: %s', count($failed), count($results), $first));
    }
}
