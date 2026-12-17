<?php

use Illuminate\Support\Facades\Route;

Route::view('/', 'dashboard', [
    'reverb' => config('simulation.reverb_public'),
    'maxEvents' => config('simulation.max_events'),
    'edges' => config('simulation.edges'),
]);
