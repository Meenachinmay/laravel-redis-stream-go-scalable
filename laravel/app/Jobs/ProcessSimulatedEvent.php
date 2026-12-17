<?php

namespace App\Jobs;

use App\Simulation\Reporter;
use App\Simulation\SimulatedFailure;
use App\Simulation\SimulatedWork;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Throwable;

/**
 * Pipeline A: the plain Laravel way. Pushed onto the Redis list "queues:simulation"
 * and run by `php artisan queue:work` processes (the `queue` service in Docker).
 */
class ProcessSimulatedEvent implements ShouldQueue
{
    use Queueable;

    /** Same budget as the Go stream consumer's MAX_DELIVERIES. */
    public int $tries = 3;

    /** Seconds before a failed attempt is retried; the Go side waits CLAIM_IDLE (5s) too. */
    public int $backoff = 5;

    public function __construct(public array $event) {}

    public function handle(): void
    {
        $startedAt = microtime(true);
        $attempt = $this->attempts();

        SimulatedWork::perform($this->event['work_ms'], $this->event['cpu_iters']);

        if (SimulatedWork::shouldFail($this->event['fail_rate'])) {
            if ($attempt < $this->tries) {
                Reporter::report($this->event, 'retry', $attempt, $startedAt);
            }

            // Laravel releases the job back onto the queue (after $backoff) until $tries is used up.
            throw new SimulatedFailure("Simulated failure for event {$this->event['id']} (attempt {$attempt})");
        }

        Reporter::report($this->event, 'ok', $attempt, $startedAt);
    }

    /** Called once every attempt has failed: Laravel's equivalent of a dead-letter queue. */
    public function failed(?Throwable $exception): void
    {
        Reporter::report($this->event, 'failed', $this->tries, microtime(true));
    }
}
