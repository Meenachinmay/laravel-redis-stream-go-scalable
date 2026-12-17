<?php

namespace App\Simulation;

final class WorkerIdentity
{
    private static ?string $name = null;

    /** e.g. "php-3f2a1c.1": container hostname prefix + pid (one queue:work process per container). */
    public static function name(): string
    {
        return self::$name ??= 'php-'.substr((string) gethostname(), 0, 6).'.'.getmypid();
    }

    /** Resident memory of this process in MB, read the same way the Go worker reads its own. */
    public static function rssMb(): ?float
    {
        $status = @file_get_contents('/proc/self/status');

        if ($status !== false && preg_match('/^VmRSS:\s+(\d+)\s+kB/m', $status, $m)) {
            return round(((int) $m[1]) / 1024, 1);
        }

        return null;
    }
}
