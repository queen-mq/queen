<?php

namespace Queen\Laravel\Concerns;

use Queen\Laravel\Monitoring\JobProgress;
use Queen\Laravel\Queue\QueenJob;

trait TracksJobProgress
{
    /** Report an absolute checkpoint for the current delivery. */
    public function reportProgress(int $processed, ?int $total = null, ?string $phase = null): void
    {
        if (($this->job ?? null) instanceof QueenJob && app()->bound(JobProgress::class)) {
            app(JobProgress::class)->report($this->job, $processed, $total, $phase);
        }
    }
}
