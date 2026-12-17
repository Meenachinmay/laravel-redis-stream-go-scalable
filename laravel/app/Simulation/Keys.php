<?php

namespace App\Simulation;

/**
 * The Redis contract shared with the Go service.
 *
 * These names are mirrored in go-worker/internal/sim/contract.go. Rename one
 * here and you must rename it there too: this file IS the integration contract.
 */
final class Keys
{
    /** Redis Stream holding work for the go-stream pipeline (field "data" = JSON envelope). */
    public const STREAM = 'sim:stream';

    /** Consumer group every Go replica joins, so each stream entry goes to exactly one replica. */
    public const STREAM_GROUP = 'go-workers';

    /** Redis Stream of events that failed on every allowed delivery. */
    public const DLQ = 'sim:dlq';

    /** Pub/Sub channel holding work for the go-pubsub pipeline. */
    public const PUBSUB = 'sim:pubsub';

    /** Pub/Sub channel every worker (PHP and Go) reports outcomes on. */
    public const RESULTS = 'sim:results';

    /** Pub/Sub channel for worker liveness, memory and concurrency. */
    public const HEARTBEAT = 'sim:heartbeat';

    /** Pub/Sub channel for run lifecycle messages from the API to the collector. */
    public const CONTROL = 'sim:control';

    /** Laravel queue name; Laravel stores it as the Redis list "queues:simulation". */
    public const LARAVEL_QUEUE = 'simulation';

    /** Set of every run id, so reset can find the run hashes without KEYS. */
    public const RUNS = 'sim:runs';

    public static function run(string $runId): string
    {
        return "sim:run:{$runId}";
    }

    /** List a worker LPUSHes its final result onto when the HTTP caller is waiting (http-sync). */
    public static function reply(string $eventId): string
    {
        return "sim:reply:{$eventId}";
    }

    public static function laravelQueue(string $suffix = ''): string
    {
        return 'queues:'.self::LARAVEL_QUEUE.($suffix === '' ? '' : ':'.$suffix);
    }
}
