<?php

namespace App\Simulation;

use Illuminate\Support\Facades\Redis;
use Throwable;

/**
 * Lets a `queue:work` process announce itself on sim:heartbeat at most once a second,
 * so the dashboard can show PHP workers next to Go workers (memory, busy or idle).
 * Wired to the queue worker's events in AppServiceProvider.
 */
final class WorkerHeartbeat
{
    private static float $lastSent = 0.0;

    private static ?float $bootedAt = null;

    private static int $processed = 0;

    private static int $inflight = 0;

    private static float $lastJobAt = 0.0;

    /** Beat while busy, so a worker in the middle of a run shows up as 1/1 busy. */
    public static function jobStarting(): void
    {
        self::$inflight = 1;
        self::beat();
    }

    public static function jobFinished(): void
    {
        self::$inflight = 0;
        self::$processed++;
        self::$lastJobAt = microtime(true);
    }

    /**
     * Queue::looping fires between every two jobs, and every few seconds when idle.
     * Between jobs the next one starts at once, so only report "idle" after a quiet second.
     */
    public static function idle(): void
    {
        if (microtime(true) - self::$lastJobAt >= 1.0) {
            self::beat();
        }
    }

    private static function beat(): void
    {
        $now = microtime(true);
        self::$bootedAt ??= $now;

        if ($now - self::$lastSent < 1.0) {
            return;
        }
        self::$lastSent = $now;

        try {
            Redis::publish(Keys::HEARTBEAT, json_encode([
                'worker' => WorkerIdentity::name(),
                'kind' => 'php',
                'modes' => [Pipeline::Laravel->value],
                // One queue:work process runs one job at a time: concurrency is the process count.
                'concurrency' => 1,
                'inflight' => self::$inflight,
                'processed' => self::$processed,
                'rss_mb' => WorkerIdentity::rssMb(),
                'uptime_s' => (int) ($now - self::$bootedAt),
            ]));
        } catch (Throwable) {
            // A missed heartbeat must never fail a job.
        }
    }
}
