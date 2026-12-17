<?php

namespace App\Simulation;

use Illuminate\Support\Facades\Redis;

/**
 * How a PHP queue worker reports an outcome. The Go worker sends the exact same
 * JSON shape (go-worker/internal/sim/contract.go → Result).
 */
final class Reporter
{
    /** @param 'ok'|'retry'|'failed' $status */
    public static function report(array $event, string $status, int $attempt, float $startedAt): void
    {
        $result = json_encode([
            'v' => 1,
            'id' => $event['id'],
            'run_id' => $event['run_id'],
            'pipeline' => $event['pipeline'],
            'status' => $status,
            'attempt' => $attempt,
            'worker' => WorkerIdentity::name(),
            'worker_kind' => 'php',
            'accepted_at' => $event['accepted_at'],
            'started_at' => $startedAt,
            'finished_at' => microtime(true),
        ]);

        $replyTo = $event['reply_to'] ?? null;

        Redis::pipeline(function ($pipe) use ($result, $replyTo, $status) {
            // Fan-out notification: whoever is listening right now (the collector) gets it.
            $pipe->publish(Keys::RESULTS, $result);

            // Point-to-point reply for a caller blocked in http-sync mode. A list, not Pub/Sub,
            // so the reply is still there if it lands before the caller starts waiting.
            if ($replyTo && $status !== 'retry') {
                $pipe->lPush($replyTo, $result);
                $pipe->expire($replyTo, 60);
            }
        });
    }
}
