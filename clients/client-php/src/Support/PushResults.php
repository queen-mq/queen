<?php

namespace Queen\Support;

/**
 * What the broker's answer to a push says about each item.
 *
 * A push answers 201 with one result per item, in input order, and an item can
 * be refused inside it. The statuses that mean the broker HAS the message are
 * `queued` (stored), `buffered` (a 1.x broker wrote it to its failover file and
 * replays it itself) and `duplicate` (it was stored before). Every other one is
 * a refusal: `error` from a 2.x broker, `failed` from a 1.x one, and a status
 * this client does not know, which it cannot report as stored. Until 2026-12-22
 * only `failed` was read as one, so what a 2.x broker refused vanished without
 * a word.
 */
final class PushResults
{
    /** Why the broker did not take the item of this result; null when it has it. */
    public static function refusalOf(mixed $result): ?string
    {
        $status = is_array($result) ? ($result['status'] ?? null) : null;
        if (in_array($status, ['queued', 'buffered', 'duplicate'], true)) {
            return null;
        }

        $error = is_array($result) ? ($result['error'] ?? null) : null;
        if (is_string($error) && $error !== '') {
            return $error;
        }

        return 'push rejected by the broker (item status: '
            . ($status === null ? 'missing' : json_encode($status)) . ')';
    }

    /**
     * The items of a sent batch the broker refused: why, by the place of each.
     *
     * An item with no result counts as stored, as it always did. An answer that
     * is not a list says nothing of single items: the request succeeded.
     *
     * @return array<int, string>
     */
    public static function refused(int $sent, mixed $answer): array
    {
        if (!is_array($answer) || !array_is_list($answer)) {
            return [];
        }

        $refused = [];
        foreach (array_slice($answer, 0, $sent) as $at => $result) {
            if (!is_array($result) || !array_key_exists('status', $result)) {
                continue;
            }
            $why = self::refusalOf($result);
            if ($why !== null) {
                $refused[$at] = $why;
            }
        }

        return $refused;
    }
}
