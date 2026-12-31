<?php

namespace App\Jobs\Compat;

use Illuminate\Queue\Middleware\WithoutOverlapping;
use Queen\Laravel\Contracts\QueenPartitionable;

/** Never two at once for one key: an overlapping attempt is released. */
final class CompatOverlapJob extends CompatJob implements QueenPartitionable
{
    public function middleware(): array
    {
        return [(new WithoutOverlapping($this->runId))->releaseAfter(1)->expireAfter(60)];
    }

    /**
     * A partition of its own for each job. One worker holds a partition at a
     * time, so two jobs that shared one (1 in 64 by the hash of their ids)
     * ran one after the other and never met at the lock.
     */
    public function queenPartition(): string
    {
        return "overlap-{$this->jobId}";
    }
}
