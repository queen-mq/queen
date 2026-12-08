<section class="card" aria-labelledby="progress-title">
    <div class="card-header">
        <h2 id="progress-title">{{ $progress['class'] ?? 'Job not found' }}</h2>
        <a class="button" href="{{ $sectionUrls['jobs'] }}">All jobs</a>
    </div>
    @if ($progress === null)
        <div class="empty">No progress record for this UUID. It may have expired.</div>
    @else
        <dl class="metrics">
            <div class="metric"><dt>Status</dt><dd>{{ ucfirst($progress['status']) }}</dd></div>
            <div class="metric"><dt>Queue</dt><dd>{{ $progress['queue'] }}</dd></div>
            <div class="metric"><dt>Attempt</dt><dd>{{ $progress['attempt'] ?: '—' }}</dd></div>
            <div class="metric"><dt>Last update</dt><dd><time datetime="{{ $progress['updated_at'] }}" title="{{ $progress['updated_at'] }}">{{ $progress['age_seconds'] }}s ago</time></dd></div>
        </dl>
        @if ($progress['phase'])
            <p>{{ $progress['phase'] }}</p>
        @endif
        @if ($progress['processed'] !== null)
            <p>{{ number_format($progress['processed']) }} processed
                @if ($progress['total'] !== null)
                    of {{ number_format($progress['total']) }}
                    @if ($progress['total'] > 0)
                        ({{ round(100 * $progress['processed'] / $progress['total'], 1) }}%)
                        <progress aria-label="Job progress" value="{{ $progress['processed'] }}" max="{{ $progress['total'] }}"></progress>
                    @endif
                @endif
            </p>
        @endif
    @endif
</section>
