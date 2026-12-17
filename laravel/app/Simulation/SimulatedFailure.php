<?php

namespace App\Simulation;

use RuntimeException;

/** Thrown on purpose by fail_rate. Not reported to the log: it is expected. */
final class SimulatedFailure extends RuntimeException {}
