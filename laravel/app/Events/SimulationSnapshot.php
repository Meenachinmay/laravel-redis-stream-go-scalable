<?php

namespace App\Events;

use Illuminate\Broadcasting\Channel;
use Illuminate\Contracts\Broadcasting\ShouldBroadcastNow;

/**
 * Pushed to the browser through Reverb. ShouldBroadcastNow: sent straight to Reverb
 * from the collector, not via another queue hop.
 */
class SimulationSnapshot implements ShouldBroadcastNow
{
    public function __construct(public array $snapshot) {}

    public function broadcastOn(): Channel
    {
        return new Channel('simulation');
    }

    public function broadcastAs(): string
    {
        return 'snapshot';
    }

    public function broadcastWith(): array
    {
        return $this->snapshot;
    }
}
