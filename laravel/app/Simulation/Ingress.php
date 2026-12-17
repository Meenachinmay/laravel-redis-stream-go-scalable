<?php

namespace App\Simulation;

enum Ingress: string
{
    /** One API call publishes N events server-side: measures the pipeline, not HTTP. */
    case Burst = 'burst';

    /** One HTTP request per event, answered 202 Accepted at once; the result is pushed later. */
    case Http = 'http';

    /** One HTTP request per event, and the PHP-FPM worker blocks until the worker replies. */
    case HttpSync = 'http-sync';
}
