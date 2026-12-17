<?php

namespace App\Console\Commands;

use App\Events\SimulationSnapshot;
use App\Simulation\Aggregator;
use App\Simulation\Keys;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Redis;
use Throwable;

/**
 * The "redis pub/sub → laravel → user" leg.
 *
 * A long-running CLI process, NOT a PHP-FPM request: a SUBSCRIBE never returns, so it
 * would pin an FPM worker forever. It listens to every worker's results, aggregates
 * them, and pushes a snapshot to the browser through Reverb a few times per second.
 */
class CollectResults extends Command
{
    protected $signature = 'sim:collect';

    protected $description = 'Aggregate worker results from Redis Pub/Sub and push snapshots to the browser via Reverb';

    public function handle(): int
    {
        // A subscriber waits on its socket indefinitely; don't let PHP's socket timeout kill it.
        ini_set('default_socket_timeout', '-1');

        $aggregator = new Aggregator(flushEvery: config('simulation.flush_ms') / 1000);
        $channels = [Keys::RESULTS, Keys::HEARTBEAT, Keys::CONTROL];

        $this->info('Collector subscribed to '.implode(', ', $channels));

        // Dedicated connection: once SUBSCRIBEd, a Redis connection can do nothing else,
        // so the reads in flush() go through the default connection instead.
        Redis::connection('subscriber')->subscribe($channels, function (string $message, string $channel) use ($aggregator) {
            try {
                $now = microtime(true);
                $data = json_decode($message, true);

                if (! is_array($data)) {
                    return;
                }

                match ($channel) {
                    Keys::RESULTS => $aggregator->onResult($data, $now),
                    Keys::HEARTBEAT => $aggregator->onHeartbeat($data, $now),
                    Keys::CONTROL => $aggregator->onControl($data),
                    default => null,
                };

                // Heartbeats arrive every second, so they also act as the clock that
                // guarantees a flush even when no results are flowing.
                if ($aggregator->shouldFlush($now)) {
                    $this->flush($aggregator, $now);
                }
            } catch (Throwable $e) {
                // Never let one bad message end the subscription.
                report($e);
            }
        });

        // subscribe() only returns when the connection drops. Exit non-zero; Docker restarts us.
        return self::FAILURE;
    }

    private function flush(Aggregator $aggregator, float $now): void
    {
        try {
            $redis = Redis::connection();
            $runIds = $aggregator->runIds();

            $replies = $redis->pipeline(function ($pipe) use ($runIds) {
                $pipe->lLen(Keys::laravelQueue());
                $pipe->zCard(Keys::laravelQueue('reserved'));
                $pipe->zCard(Keys::laravelQueue('delayed'));
                $pipe->xLen(Keys::STREAM);
                $pipe->xLen(Keys::DLQ);
                foreach ($runIds as $id) {
                    $pipe->hMGet(Keys::run($id), ['published', 'pubsub_copies', 'pubsub_dropped']);
                }
            });

            // Outside the pipeline: these two can error (no stream/group yet) and that's fine.
            $pending = $redis->xpending(Keys::STREAM, Keys::STREAM_GROUP);
            $numsub = $redis->pubsub('numsub', [Keys::PUBSUB]);

            $aggregator->absorbRedisState([
                'laravel_queued' => (int) $replies[0],
                'laravel_running' => (int) $replies[1],
                'laravel_delayed' => (int) $replies[2],
                // Go XDELs entries after XACK, so XLEN = not yet acknowledged.
                'stream_len' => (int) $replies[3],
                'stream_pending' => is_array($pending) ? (int) ($pending[0] ?? 0) : 0,
                'dlq_len' => (int) $replies[4],
                'pubsub_subscribers' => is_array($numsub) ? (int) ($numsub[Keys::PUBSUB] ?? 0) : 0,
            ], array_combine($runIds, array_slice($replies, 5)) ?: []);

            event(new SimulationSnapshot($aggregator->snapshot($now)));
        } catch (Throwable $e) {
            report($e);
        } finally {
            // Even on failure: retrying on every message would hammer Reverb.
            $aggregator->markFlushed($now);
        }
    }
}
