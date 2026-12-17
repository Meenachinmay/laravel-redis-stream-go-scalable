<?php

namespace App\Simulation;

use App\Jobs\ProcessSimulatedEvent;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\Redis;
use Illuminate\Support\Str;

/**
 * The producer side. Laravel's only job here is to accept a request, turn it into an
 * event envelope, hand it to the chosen pipeline, and answer fast.
 */
final class Simulation
{
    /** Events per Redis round trip when bursting. */
    private const CHUNK = 1000;

    /**
     * @param  array{pipeline:string,count:int,work_ms?:int,cpu_iters?:int,fail_rate?:float,ingress?:string}  $spec
     */
    public function createRun(array $spec): array
    {
        $run = [
            // "r" prefix: a run id must never look numeric, or PHP turns it into an int array key.
            'id' => 'r'.Str::lower(Str::random(7)),
            'pipeline' => Pipeline::from($spec['pipeline'])->value,
            'ingress' => Ingress::from($spec['ingress'] ?? Ingress::Burst->value)->value,
            'edge' => config('simulation.edge'),
            'count' => (int) $spec['count'],
            'work_ms' => (int) ($spec['work_ms'] ?? 0),
            'cpu_iters' => (int) ($spec['cpu_iters'] ?? 0),
            'fail_rate' => (float) ($spec['fail_rate'] ?? 0),
            'created_at' => microtime(true),
        ];

        $key = Keys::run($run['id']);
        Redis::pipeline(function ($pipe) use ($run, $key) {
            $pipe->hMSet($key, $run + ['published' => 0, 'pubsub_copies' => 0, 'pubsub_dropped' => 0]);
            $pipe->expire($key, 86400);
            $pipe->sAdd(Keys::RUNS, $run['id']);
        });

        $this->announce(['type' => 'run.created', 'run' => $run]);

        if ($run['ingress'] === Ingress::Burst->value) {
            for ($sent = 0; $sent < $run['count']; $sent += self::CHUNK) {
                $events = [];
                for ($i = 0, $n = min(self::CHUNK, $run['count'] - $sent); $i < $n; $i++) {
                    $events[] = $this->makeEvent($run);
                }
                $this->dispatch($run, $events);
            }
            $this->announce(['type' => 'run.published', 'run_id' => $run['id']]);
        }

        return $run;
    }

    /**
     * One HTTP request = one event. Returns [httpStatus, body].
     *
     * @return array{0:int,1:array}
     */
    public function ingest(string $runId): array
    {
        $run = $this->findRun($runId);
        $sync = $run['ingress'] === Ingress::HttpSync->value;
        $event = $this->makeEvent($run, $sync);
        $sent = $this->dispatch($run, [$event]);

        $body = [
            'id' => $event['id'],
            'run_id' => $run['id'],
            'pipeline' => $run['pipeline'],
            'edge' => config('simulation.edge'),
            'accepted_at' => $event['accepted_at'],
        ];

        if ($run['pipeline'] === Pipeline::GoPubSub->value) {
            $body['pubsub_receivers'] = $sent['copies'];
        }

        if (! $sync) {
            // 202: "accepted, not done". The result reaches the browser later over WebSocket.
            return [202, $body];
        }

        if ($run['pipeline'] === Pipeline::GoPubSub->value && $sent['copies'] === 0) {
            return [503, $body + ['error' => 'No subscriber was listening on '.Keys::PUBSUB.': the event is gone and no reply will ever come.']];
        }

        // The costly part under PHP-FPM: this worker process now sits idle, holding one of
        // the pool's few slots, until a queue/Go worker pushes the reply.
        $timeout = (int) config('simulation.reply_timeout');
        $reply = Redis::blpop(Keys::reply($event['id']), $timeout);

        if ($reply === null) {
            return [504, $body + ['error' => "No reply within {$timeout}s."]];
        }

        return [200, $body + [
            'result' => json_decode($reply[1], true),
            'e2e_ms' => round((microtime(true) - $event['accepted_at']) * 1000, 1),
        ]];
    }

    public function findRun(string $runId): array
    {
        $raw = Redis::hgetall(Keys::run($runId));

        abort_if(empty($raw), 404, "Unknown run [{$runId}].");

        return self::castRun($raw);
    }

    /** Redis hashes hold strings; the Go side expects real JSON numbers. */
    public static function castRun(array $raw): array
    {
        return [
            'id' => $raw['id'],
            'pipeline' => $raw['pipeline'],
            'ingress' => $raw['ingress'],
            'edge' => $raw['edge'] ?? 'fpm',
            'count' => (int) $raw['count'],
            'work_ms' => (int) $raw['work_ms'],
            'cpu_iters' => (int) $raw['cpu_iters'],
            'fail_rate' => (float) $raw['fail_rate'],
            'created_at' => (float) $raw['created_at'],
            'published' => (int) ($raw['published'] ?? 0),
            'pubsub_copies' => (int) ($raw['pubsub_copies'] ?? 0),
            'pubsub_dropped' => (int) ($raw['pubsub_dropped'] ?? 0),
        ];
    }

    /** Clears queues, streams and run data. Workers keep running. */
    public function reset(): void
    {
        $runIds = Redis::smembers(Keys::RUNS) ?: [];

        Redis::del(array_merge(
            [
                Keys::STREAM, // deleting the stream also deletes its consumer group; Go recreates it
                Keys::DLQ,
                Keys::RUNS,
                Keys::laravelQueue(),
                Keys::laravelQueue('reserved'),
                Keys::laravelQueue('delayed'),
                Keys::laravelQueue('notify'),
            ],
            array_map(fn (string $id) => Keys::run($id), $runIds),
        ));

        $this->announce(['type' => 'reset']);
    }

    /** The versioned envelope every consumer, PHP or Go, receives. */
    private function makeEvent(array $run, bool $sync = false): array
    {
        $id = (string) Str::ulid();

        return [
            'v' => 1,
            'id' => $id,
            'run_id' => $run['id'],
            'pipeline' => $run['pipeline'],
            'work_ms' => $run['work_ms'],
            'cpu_iters' => $run['cpu_iters'],
            'fail_rate' => $run['fail_rate'],
            'accepted_at' => microtime(true),
            'reply_to' => $sync ? Keys::reply($id) : null,
            // Made-up business data, so the message has a realistic size.
            'payload' => [
                'order_id' => random_int(100000, 999999),
                'sku' => 'SKU-'.random_int(1, 50),
                'amount' => random_int(500, 50000) / 100,
            ],
        ];
    }

    /**
     * Hands events to the run's pipeline.
     *
     * @return array{copies:int,dropped:int}
     */
    private function dispatch(array $run, array $events): array
    {
        $key = Keys::run($run['id']);
        $n = count($events);

        switch (Pipeline::from($run['pipeline'])) {
            case Pipeline::Laravel:
                Queue::connection('redis')->bulk(
                    array_map(fn (array $e) => new ProcessSimulatedEvent($e), $events),
                    '',
                    Keys::LARAVEL_QUEUE,
                );
                Redis::hincrby($key, 'published', $n);

                return ['copies' => $n, 'dropped' => 0];

            case Pipeline::GoStream:
                Redis::pipeline(function ($pipe) use ($events, $key, $n) {
                    foreach ($events as $e) {
                        // XADD persists the entry; it waits in the stream until a Go consumer
                        // in the group reads it and XACKs it.
                        $pipe->xAdd(Keys::STREAM, '*', ['data' => json_encode($e)]);
                    }
                    $pipe->hIncrBy($key, 'published', $n);
                });

                return ['copies' => $n, 'dropped' => 0];

            case Pipeline::GoPubSub:
                $receivers = Redis::pipeline(function ($pipe) use ($events) {
                    foreach ($events as $e) {
                        $pipe->publish(Keys::PUBSUB, json_encode($e));
                    }
                });

                // PUBLISH returns how many subscribers got the message. 0 = nobody was
                // listening and the event no longer exists anywhere. 2 = two replicas will
                // BOTH process it. Pub/Sub broadcasts; it does not load-balance.
                $copies = array_sum(array_map('intval', $receivers));
                $dropped = count(array_filter($receivers, fn ($r) => (int) $r === 0));

                Redis::pipeline(function ($pipe) use ($key, $n, $copies, $dropped) {
                    $pipe->hIncrBy($key, 'published', $n);
                    $pipe->hIncrBy($key, 'pubsub_copies', $copies);
                    $pipe->hIncrBy($key, 'pubsub_dropped', $dropped);
                });

                return ['copies' => $copies, 'dropped' => $dropped];
        }
    }

    private function announce(array $message): void
    {
        Redis::publish(Keys::CONTROL, json_encode($message));
    }
}
