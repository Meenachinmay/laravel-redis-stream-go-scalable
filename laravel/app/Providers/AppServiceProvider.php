<?php

namespace App\Providers;

use App\Simulation\WorkerHeartbeat;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\ServiceProvider;

class AppServiceProvider extends ServiceProvider
{
    /**
     * Register any application services.
     */
    public function register(): void
    {
        //
    }

    /**
     * Bootstrap any application services.
     */
    public function boot(): void
    {
        // These only fire inside `php artisan queue:work`. They let PHP workers report
        // memory and busy/idle on sim:heartbeat, like the Go workers do.
        Queue::before(fn () => WorkerHeartbeat::jobStarting());
        Queue::after(fn () => WorkerHeartbeat::jobFinished());
        Queue::exceptionOccurred(fn () => WorkerHeartbeat::jobFinished());
        // Must not return false: a false from a Looping listener pauses the worker.
        Queue::looping(function (): void {
            WorkerHeartbeat::idle();
        });
    }
}
