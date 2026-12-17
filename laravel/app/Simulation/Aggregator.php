<?php

namespace App\Simulation;

use Illuminate\Support\Facades\Redis;

/**
 * In-memory state of the collector process (`php artisan sim:collect`).
 *
 * It turns the stream of individual results into per-run numbers, so the browser
 * receives a few small snapshots per second instead of one message per event.
 */
final class Aggregator
{
    private const KEEP_RUNS = 6;

    private const RECENT = 14;

    private const WORKER_TTL = 15.0;

    private const TIMELINE = 60;

    /** @var array<string, array> run id => state, oldest first */
    private array $runs = [];

    /** @var array<string, array> worker name => last heartbeat */
    private array $workers = [];

    private array $recent = [];

    private array $redis = [];

    private bool $dirty = true;

    private bool $urgent = true;

    private float $lastFlush = 0.0;

    public function __construct(private readonly float $flushEvery = 0.25) {}

    public function onControl(array $message): void
    {
        match ($message['type'] ?? null) {
            'run.created' => $this->register($message['run']),
            'reset' => $this->forgetRuns(),
            default => null,
        };

        $this->dirty = $this->urgent = true;
    }

    public function onHeartbeat(array $beat, float $now): void
    {
        if (! isset($beat['worker'])) {
            return;
        }

        $this->workers[$beat['worker']] = $beat + ['last_seen' => $now];
        $this->dirty = true;
    }

    public function onResult(array $r, float $now): void
    {
        $runId = $r['run_id'] ?? null;

        if (! is_string($runId) || (! isset($this->runs[$runId]) && ! $this->hydrate($runId))) {
            return; // a run from before the last reset
        }

        $run = &$this->runs[$runId];
        $status = $r['status'] ?? 'ok';
        $worker = $r['worker'] ?? '?';
        $e2e = ($now - (float) $r['accepted_at']) * 1000;

        if ($status === 'retry') {
            $run['retries']++;
        } elseif (isset($run['seen'][$r['id']])) {
            // A second final outcome for the same event id: it was processed twice.
            $run['duplicates']++;
            $run['by_worker'][$worker] = ($run['by_worker'][$worker] ?? 0) + 1;
        } else {
            $run['seen'][$r['id']] = true;
            $run['by_worker'][$worker] = ($run['by_worker'][$worker] ?? 0) + 1;

            if ($status === 'ok') {
                $run['ok']++;
                $run['lat'][] = $e2e;
                $run['wait'][] = max(0.0, ((float) $r['started_at'] - (float) $r['accepted_at']) * 1000);
            } else {
                $run['failed']++;
            }

            $second = (int) floor($now - $run['created_at']);
            $run['timeline'][$second] = ($run['timeline'][$second] ?? 0) + 1;
        }

        $run['first_at'] ??= $now;
        $run['last_at'] = $now;
        $run['stats'] = null;

        if ($run['ok'] + $run['failed'] >= $run['count']) {
            $this->urgent = true; // run finished: show it now, not on the next tick
        }
        unset($run);

        array_unshift($this->recent, [
            'id' => substr((string) $r['id'], -6),
            'run' => $runId,
            'pipeline' => $r['pipeline'] ?? '?',
            'status' => $status,
            'attempt' => (int) ($r['attempt'] ?? 1),
            'worker' => $worker,
            'e2e_ms' => round($e2e, 1),
        ]);
        array_splice($this->recent, self::RECENT);

        $this->dirty = true;
    }

    public function shouldFlush(float $now): bool
    {
        return $this->dirty && ($this->urgent || $now - $this->lastFlush >= $this->flushEvery);
    }

    public function markFlushed(float $now): void
    {
        $this->dirty = $this->urgent = false;
        $this->lastFlush = $now;
    }

    /** Runs whose publish counters still need reading from Redis. */
    public function runIds(): array
    {
        return array_keys($this->runs);
    }

    /** Numbers only Redis knows: backlog sizes and the API's publish counters. */
    public function absorbRedisState(array $state, array $publishCounters): void
    {
        $this->redis = $state;

        foreach ($publishCounters as $runId => $counters) {
            if (isset($this->runs[$runId])) {
                $this->runs[$runId] = array_merge($this->runs[$runId], array_map('intval', array_filter($counters, 'is_numeric')));
            }
        }
    }

    public function snapshot(float $now): array
    {
        $runs = [];
        foreach (array_reverse(array_keys($this->runs)) as $id) {
            $runs[] = $this->summarize($id, $now);
        }

        $this->workers = array_filter($this->workers, fn (array $w) => $now - $w['last_seen'] <= self::WORKER_TTL);
        $workers = array_values(array_map(
            fn (array $w) => $w + ['age_s' => round($now - $w['last_seen'], 1)],
            $this->workers,
        ));
        usort($workers, fn ($a, $b) => [$a['kind'], $a['worker']] <=> [$b['kind'], $b['worker']]);

        return [
            'at' => $now,
            'runs' => $runs,
            'workers' => $workers,
            'redis' => $this->redis,
            'recent' => $this->recent,
        ];
    }

    private function summarize(string $id, float $now): array
    {
        $run = &$this->runs[$id];
        $run['stats'] ??= [
            'p50' => self::percentile($run['lat'], 50),
            'p95' => self::percentile($run['lat'], 95),
            'p99' => self::percentile($run['lat'], 99),
            'max' => $run['lat'] ? round(max($run['lat']), 1) : null,
            'wait_p50' => self::percentile($run['wait'], 50),
        ];

        $done = $run['ok'] + $run['failed'];
        $finished = $done >= $run['count'];
        $end = $finished ? $run['last_at'] : $now;
        $elapsed = max(0.001, $end - $run['created_at']);
        $idleFor = $now - ($run['last_at'] ?? $run['created_at']);

        $status = match (true) {
            $finished => 'done',
            $run['published'] < $run['count'] => 'receiving',
            $idleFor > 5 => 'stalled',
            default => 'processing',
        };

        $timeline = [];
        if ($run['timeline']) {
            $last = max(array_keys($run['timeline']));
            for ($s = max(0, $last - self::TIMELINE + 1); $s <= $last; $s++) {
                $timeline[] = $run['timeline'][$s] ?? 0;
            }
        }

        arsort($run['by_worker']);

        $summary = [
            'id' => $id,
            'pipeline' => $run['pipeline'],
            'ingress' => $run['ingress'],
            'edge' => $run['edge'] ?? 'fpm',
            'count' => $run['count'],
            'work_ms' => $run['work_ms'],
            'cpu_iters' => $run['cpu_iters'],
            'fail_rate' => $run['fail_rate'],
            'published' => $run['published'],
            'pubsub_copies' => $run['pubsub_copies'],
            'pubsub_dropped' => $run['pubsub_dropped'],
            'ok' => $run['ok'],
            'failed' => $run['failed'],
            'retries' => $run['retries'],
            'duplicates' => $run['duplicates'],
            'missing' => max(0, $run['published'] - $done),
            'status' => $status,
            'elapsed_s' => round($elapsed, 2),
            'throughput' => round($done / $elapsed, 1),
            'latency_ms' => $run['stats'],
            'timeline' => $timeline,
            'by_worker' => array_slice($run['by_worker'], 0, 12, true),
        ];
        unset($run);

        return $summary;
    }

    private function register(array $run): void
    {
        $this->runs[$run['id']] = $run + [
            'published' => 0,
            'pubsub_copies' => 0,
            'pubsub_dropped' => 0,
            'ok' => 0,
            'failed' => 0,
            'retries' => 0,
            'duplicates' => 0,
            'first_at' => null,
            'last_at' => null,
            'lat' => [],
            'wait' => [],
            'seen' => [],
            'by_worker' => [],
            'timeline' => [],
            'stats' => null,
        ];

        while (count($this->runs) > self::KEEP_RUNS) {
            unset($this->runs[array_key_first($this->runs)]);
        }
    }

    private function forgetRuns(): void
    {
        $this->runs = [];
        $this->recent = [];
    }

    /** The collector restarted mid-run: pick the run back up from its Redis hash. */
    private function hydrate(string $runId): bool
    {
        $raw = Redis::connection()->hgetall(Keys::run($runId));

        if (empty($raw)) {
            return false;
        }

        $this->register(Simulation::castRun($raw));

        return true;
    }

    private static function percentile(array $values, int $p): ?float
    {
        if (! $values) {
            return null;
        }

        sort($values);
        $index = (int) ceil($p / 100 * count($values)) - 1;

        return round($values[max(0, $index)], 1);
    }
}
