<?php

namespace App\Simulation;

/**
 * The "business logic" every worker runs. go-worker/internal/sim/work.go does the same.
 *
 *  - work_ms   simulates waiting on I/O (an HTTP API, a database, an email provider).
 *  - cpu_iters simulates CPU work (chained SHA-256 rounds).
 *  - fail_rate makes an attempt throw, to exercise retries and dead-lettering.
 */
final class SimulatedWork
{
    public static function perform(int $workMs, int $cpuIters): void
    {
        if ($workMs > 0) {
            usleep($workMs * 1000);
        }

        $hash = '';
        for ($i = 0; $i < $cpuIters; $i++) {
            $hash = hash('sha256', $hash.$i, true);
        }
    }

    public static function shouldFail(float $failRate): bool
    {
        return $failRate > 0 && mt_rand() / mt_getrandmax() < $failRate;
    }
}
