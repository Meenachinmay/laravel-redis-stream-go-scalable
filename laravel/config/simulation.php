<?php

return [

    // Largest run the API accepts.
    'max_events' => (int) env('SIM_MAX_EVENTS', 50000),

    // How often the collector pushes a snapshot to the browser.
    'flush_ms' => (int) env('SIM_FLUSH_MS', 250),

    // How long an http-sync request waits for its reply before answering 504.
    'reply_timeout' => (int) env('SIM_REPLY_TIMEOUT', 30),

    // Which HTTP server this container is: "octane" (nginx → Octane/Swoole, the default)
    // or "fpm" (nginx → PHP-FPM). Set per container in docker-compose.yml; every run
    // records the server that accepted it.
    'edge' => env('HTTP_EDGE', 'octane'),

    // Public ports of the two HTTP servers, so the dashboard can send traffic to either.
    // The first one is the default.
    'edges' => [
        'octane' => (int) env('OCTANE_PUBLIC_PORT', 8080),
        'fpm' => (int) env('FPM_PUBLIC_PORT', 8082),
    ],

    // What the browser needs to open its WebSocket to Reverb. The app key is public by
    // design in the Pusher protocol; the secret never leaves the server.
    'reverb_public' => [
        'key' => env('REVERB_APP_KEY'),
        'port' => (int) env('REVERB_PUBLIC_PORT', 8081),
        'scheme' => env('REVERB_PUBLIC_SCHEME', 'http'),
    ],

];
