<?php

use App\Http\Controllers\SimulationController;
use Illuminate\Support\Facades\Route;

Route::post('/runs', [SimulationController::class, 'store']);
Route::post('/runs/{run}/events', [SimulationController::class, 'ingest']);
Route::post('/reset', [SimulationController::class, 'reset']);
