<?php

namespace App\Simulation;

enum Pipeline: string
{
    /** Laravel's own queue: a Redis list consumed by `php artisan queue:work` processes. */
    case Laravel = 'laravel';

    /** Fire-and-forget Redis Pub/Sub consumed by Go. Shown on purpose: avoid this for work. */
    case GoPubSub = 'go-pubsub';

    /** Redis Stream + consumer group consumed by Go: durable, load-balanced, acknowledged. */
    case GoStream = 'go-stream';
}
