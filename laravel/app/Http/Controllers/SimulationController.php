<?php

namespace App\Http\Controllers;

use App\Simulation\Ingress;
use App\Simulation\Pipeline;
use App\Simulation\Simulation;
use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;
use Illuminate\Validation\Rule;

class SimulationController extends Controller
{
    public function __construct(private readonly Simulation $simulation) {}

    /** POST /api/runs: start a run. With ingress=burst it also publishes every event. */
    public function store(Request $request): JsonResponse
    {
        $spec = $request->validate([
            'pipeline' => ['required', Rule::enum(Pipeline::class)],
            'ingress' => ['sometimes', Rule::enum(Ingress::class)],
            'count' => ['required', 'integer', 'min:1', 'max:'.config('simulation.max_events')],
            'work_ms' => ['sometimes', 'integer', 'min:0', 'max:10000'],
            'cpu_iters' => ['sometimes', 'integer', 'min:0', 'max:200000'],
            'fail_rate' => ['sometimes', 'numeric', 'min:0', 'max:1'],
        ]);

        return response()->json($this->simulation->createRun($spec), 201);
    }

    /** POST /api/runs/{run}/events: one request = one event (what the load generator calls). */
    public function ingest(string $run): JsonResponse
    {
        [$status, $body] = $this->simulation->ingest($run);

        return response()->json($body, $status);
    }

    /** POST /api/reset */
    public function reset(): JsonResponse
    {
        $this->simulation->reset();

        return response()->json(['ok' => true]);
    }
}
