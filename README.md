# Event pipeline lab: Laravel × Redis × Go

A runnable simulation of an event-driven backend where **Laravel only accepts requests**,
**Redis carries the events**, and either **PHP queue workers** or a **Go service** does the
work. The results come back to the browser in real time. Laravel answers HTTP on
**Laravel Octane (Swoole)** by default, with **PHP-FPM** beside it for comparison. Everything
runs in Docker.

It runs the same workload through three pipelines, so you can compare them side by side:

| | Pipeline | Broker | Consumer |
|---|---|---|---|
| **A** | Laravel queue | Redis list `queues:simulation` | `php artisan queue:work` × 4 processes |
| **B** | Pub/Sub → Go | Redis Pub/Sub `sim:pubsub` | Go × 2 replicas (100 goroutines each) |
| **C** | Streams → Go | Redis Stream `sim:stream`, group `go-workers` | Go × 2 replicas (100 goroutines each) |

All three use the same return leg: worker → Redis Pub/Sub `sim:results` → Laravel collector → Reverb (WebSocket) → browser.

## Run it

```bash
./bin/setup                 # creates .env with local-only keys
docker compose up -d --build
```

Open **http://localhost:8080** (Octane). The dashboard is live once the header says "live via
Reverb". The same app answers on **http://localhost:8082** through PHP-FPM. In the dashboard,
"HTTP server" picks which one a run's requests go to.

```bash
docker compose run --rm loadgen -pipeline go-stream -n 5000 -c 100 -work-ms 50        # real HTTP load
docker compose run --rm loadgen -pipeline go-stream -n 800 -c 64 -work-ms 200 -sync   # each request waits for the reply
docker compose run --rm loadgen -pipeline go-stream -n 5000 -c 64 -work-ms 50 -via fpm # same app on PHP-FPM
OCTANE_WORKERS=4 docker compose up -d octane                                           # resize Octane (default 16)
docker compose up -d --scale queue=8 --scale go-worker=4                               # scale consumers
docker compose stop go-worker                                                          # take the Go side down
docker compose start go-worker                                                         # bring it back
docker compose --profile tools up -d redisinsight                                      # Redis GUI on :5540
docker compose down -v                                                                 # stop and wipe Redis
```

After changing PHP code, rebuild: `docker compose up -d --build` (the code is baked into the image, not bind-mounted).

## Your design, reviewed

You proposed: `request → Laravel → Redis pub/sub → Go → Redis pub/sub → Laravel → user`.
The overall shape is right. Laravel stays the HTTP edge and a separate worker tier does the
heavy work. Four parts needed correcting:

**1. Redis Pub/Sub is a broadcast, not a queue. Use Redis Streams for the work.**
Pub/Sub stores nothing, has no acknowledgement and no retry, and gives every subscriber
every message. So:
- If no Go worker is subscribed when Laravel publishes (deploy, crash, restart), the event is gone. `PUBLISH` even returns 0 to say so.
- Running 2 Go replicas for capacity makes each event get processed **twice**. Scaling out multiplies the work instead of dividing it.

A Redis Stream with a consumer group fixes all of that:
- Entries are stored until a worker `XACK`s them.
- Each entry goes to one consumer in the group, so replicas share the load.
- Un-acked entries are reclaimed and retried, and poison events go to a dead-letter stream.

Pub/Sub *is* the right tool for the return leg, where you want live "this finished"
notifications for whoever is listening right now.

**2. The response can't wait for the result, under PHP-FPM or Octane.**
If Laravel holds the HTTP request open until Go answers, the worker serving it (an FPM child
or an Octane worker) sits idle for the whole processing time. Both have a fixed number of
workers (16 here), so the ceiling is
`workers ÷ processing time`, however fast Go is. Instead, answer **`202 Accepted`** at once
and push the result to the browser over a WebSocket (**Laravel Reverb**). Experiment 6
measures both.

**3. PHP queue workers are not PHP-FPM.** `queue:work` is a long-running CLI process that
boots Laravel once. Its limit is that **each process runs one job at a time**, so
concurrency = number of processes, and each one costs a full PHP process in memory (~36–48 MB
here).

**4. Swoole/Octane and Go solve different problems.**
- Octane (Swoole, RoadRunner, FrankenPHP) speeds up the **HTTP edge**: the app stays booted between requests. Measured here: 1.8–2× the requests per second, which is why this demo uses it by default. It does **not** make waiting cheap: an Octane worker waiting for a reply is blocked, just like an FPM child (see "PHP-FPM vs Octane" below).
- Go speeds up the **consumers**: thousands of cheap goroutines waiting on I/O in one process.

You may need either, both, or neither.

### So, do you need Go?

**Only when your consumers are I/O-bound and need high concurrency per MB of RAM**, or are
CPU-heavy and latency-sensitive. The deciding number is concurrency per unit of memory, not
raw speed:

```
max throughput ≈ concurrent slots ÷ time per event

PHP:  4 processes  × 1 slot    = 4 slots    → 4 ÷ 0.2 s   =    20 events/s   (~36–48 MB per slot)
Go:   2 replicas   × 100 slots = 200 slots  → 200 ÷ 0.2 s = 1,000 events/s   (~0.1–0.2 MB per slot)
```

To get 200 slots from PHP you would need 200 processes × ~40 MB ≈ 8 GB of RAM. Go needs about
75 MB. If your jobs are mostly fast DB writes, or you need under ~1,000 jobs/s, **Laravel Horizon with
enough workers is simpler**. You keep retries, the failed-jobs table, Horizon's UI and one
language. Go adds a second deploy pipeline, a cross-language message contract, and things you
must rebuild yourself (retries, DLQ, idempotency, observability). This demo rebuilds them in
[go-worker/internal/worker/stream.go](go-worker/internal/worker/stream.go).

## What was measured

Measured on this Mac (Apple Silicon, Docker VM with 4 CPUs and 7.75 GB), one run each, so
treat these as orders of magnitude:

| # | Experiment | Laravel queue (A) | Pub/Sub → Go (B) | Streams → Go (C) |
|---|---|---|---|---|
| 1 | 400 events × 200 ms I/O | 20.8 s · **19.2 ev/s** · p95 19.8 s | n/a | 0.4 s · **946 ev/s** · p95 420 ms |
| 2 | same, 2 Go replicas | n/a | 800 handlings for 400 events: **400 duplicates**, 448 ev/s | 400 handlings, 200 per replica |
| 3 | 200 events while Go is stopped | n/a | `PUBLISH` reached 0 subscribers: **200 lost** | 200 waited in `sim:stream`, drained on restart |
| 4 | 300 events, 30% failure per attempt (expect ≈117 retries, ≈8 dead) | 115 retries · 10 failed | no retry possible | 132 retries · 13 to `sim:dlq` |
| 5 | 400 events × 20,000 SHA-256 rounds, no I/O | **192 ev/s** | n/a | **1,083 ev/s** (5.6×, down from 49× in #1) |

The CPU gap in #5 partly comes from Go's SHA-256 using the CPU's ARMv8 crypto instructions,
which PHP's `hash()` does not use. It says more about the library than about the language.

HTTP edge (nginx + 16 PHP-FPM workers), via `loadgen`:

| Mode | Result |
|---|---|
| `202 Accepted` (async), 3,000 requests, 64 concurrent | **2,577 req/s**, p95 30 ms |
| Wait for reply (sync), 800 requests, 64 concurrent, 200 ms work | **73 req/s**, p50 877 ms |

Check on the sync number: `16 workers ÷ 73 req/s = 0.219 s` per request = 200 ms of work + ~19 ms
of overhead. p50 ≈ `64 in flight ÷ 16 workers = 4 rounds × 0.219 s = 0.88 s`. The Go workers
were idle most of the time: **FPM was the bottleneck**.

## PHP-FPM vs Octane (Swoole)

The same Laravel code and the same nginx in front of each server. Each used 16 workers unless
noted, with `go-stream` and 50 ms of work in async mode and 200 ms in sync mode, measured
with `loadgen`:

| HTTP server | Workers | Async (202), 5,000 req, 64 concurrent | p50 | Sync (wait for reply), 64 concurrent | Container memory |
|---|---|---|---|---|---|
| PHP-FPM | 16 | **2,434 req/s** (runs: 2,443 / 2,425) | 26 ms | **73 req/s** | **58 MiB** |
| Octane (Swoole) | 16 | **4,855 req/s** (runs: 4,679 / 5,031) | 12–14 ms | **74 req/s** | **562 MiB** (520 MiB with CLI OPcache on) |
| Octane (Swoole) | 4 | ~3,000 req/s (runs: 3,497 / 2,528, noisy) | 17–25 ms | **19 req/s** | 248 MiB |

Re-measured after making Octane the default: Octane 4,798 / 4,730 / 4,428 req/s (average
`13,956 ÷ 3 = 4,652`), PHP-FPM 2,560 / 2,560, so `4,652 ÷ 2,560 = 1.8×`. Sync on Octane: 75 req/s.
Memory unchanged (520 MiB vs 58 MiB).

How to read it:

1. **Octane removes the per-request boot.** `4,855 ÷ 2,434 = 2.0×` the throughput (1.8× on the re-run). In worker
   time per request, that is `16 ÷ 2,434 = 6.6 ms` on FPM and `16 ÷ 4,855 = 3.3 ms` on Octane:
   about half of each FPM request was Laravel booting.
2. **Octane does not remove waiting.** In sync mode both sit at the same ceiling,
   `workers ÷ wait = 16 ÷ 0.2 s = 80 req/s` (73 and 74 measured). With 4 workers it is
   `4 ÷ 0.2 s = 20` (19 measured). An Octane worker blocked on `BLPOP` serves nobody else.
   To wait cheaply you need one coroutine or goroutine per request (Hyperf/Swoole coroutines, or
   Go), or better, don't wait at all: `202` plus a push.
3. **Octane trades memory for speed.** Each worker keeps a booted Laravel app alive, about
   `(520 − 248) ÷ (16 − 4) ≈ 23 MiB` per extra worker here, while FPM children free their memory after each request and share compiled code
   through OPcache. 16 Octane workers used ~9× FPM's memory (`520 ÷ 58`). Size Octane near the
   CPU count for fast requests, not to the number of requests you expect to be waiting.
4. **The whole stack shares 4 CPUs** (nginx, loadgen, Redis and the workers too), so the
   absolute numbers are specific to this machine. The ratios are what transfers.

### Why Octane is the default here

- **The request path is what Octane speeds up.** Laravel only validates, publishes and answers
  `202`. Booting the framework was about half of each FPM request, and Octane removes it.
- **Nothing leaks between requests.** Under Octane, singletons, static properties and anything
  captured in a constructor live across requests. Checked here: `Simulation` has no properties,
  and the only static state (`WorkerHeartbeat`, `WorkerIdentity`) runs inside `queue:work`,
  never in an Octane worker.
- **Octane's time limit is raised to 60 s** ([config/octane.php](laravel/config/octane.php)).
  Octane kills a worker whose request runs past `max_execution_time` (30 s by default), and an
  http-sync request may wait 30 s for its reply. Measured before the change: both servers
  answered `504` at 30.06 s, a 0.06 s margin. 60 s matches nginx's `proxy_read_timeout`.

When PHP-FPM is the better default:

- **Memory is tight**, or many apps share a host: each Octane worker holds ~23 MiB all the time.
- **The code hasn't been audited** for request state kept in statics or singletons (yours, or a
  package's). Under FPM that state is thrown away after every request; under Octane it leaks
  into the next user's request.
- **Requests mostly wait** on slow APIs or the database. Octane gives nothing there (row 2 above).
- **Local development** relies on edit-and-refresh or Xdebug. Octane needs `--watch` or
  `php artisan octane:reload` to pick up code changes.

## Architecture

```
 Browser ──POST /api/runs/{id}/events──► nginx ─► Octane (Laravel: validate, publish, 202)
                                                    │
        ┌───────────────────────────────────────────┼───────────────────────────────────┐
        ▼ A                                          ▼ B                                   ▼ C
  RPUSH queues:simulation                   PUBLISH sim:pubsub                    XADD sim:stream
        │                                          │ (to every subscriber)               │ (stored)
  php artisan queue:work ×4                  Go SUBSCRIBE ×2                   Go XREADGROUP go-workers ×2
  (1 job per process)                        (no ack, no retry)                (ack, reclaim, DLQ sim:dlq)
        └──────────────────────────── PUBLISH sim:results ────────────────────────────────┘
                                                    │
                       php artisan sim:collect (long-running SUBSCRIBE, aggregates)
                                                    │  broadcast every 250 ms
                                        Laravel Reverb (WebSocket) ──► Browser
```

Docker services: `redis`, `octane` (Swoole, the default HTTP server), `fpm` (php-fpm, for
comparison), `web` (nginx: :8080 → Octane, :8082 → FPM), `queue` ×4, `collector`, `reverb` (:8081), `go-worker` ×2, and on demand
`loadgen` and `redisinsight`. There is no SQL
database: everything here is transient, so Redis is enough. In production you would persist
the outcome of each event (see below).

### The contract between Laravel and Go

Both sides must agree on these. They live in [laravel/app/Simulation/Keys.php](laravel/app/Simulation/Keys.php)
and [go-worker/internal/sim/contract.go](go-worker/internal/sim/contract.go).

| Name | Type | Purpose |
|---|---|---|
| `sim:stream`, group `go-workers` | Stream | work for pipeline C (field `data` = JSON envelope) |
| `sim:dlq` | Stream | events that failed 3 deliveries |
| `sim:pubsub` | Pub/Sub | work for pipeline B |
| `sim:results` | Pub/Sub | every worker's outcome (`ok` / `retry` / `failed`) |
| `sim:heartbeat` | Pub/Sub | worker memory, concurrency, busy slots |
| `sim:control` | Pub/Sub | run created / reset, API → collector |
| `sim:reply:{event}` | List | reply for a request waiting in sync mode (`LPUSH` / `BLPOP`) |
| `queues:simulation` | List | Laravel's own queue (pipeline A) |

The envelope is versioned (`"v": 1`). `REDIS_PREFIX` is empty so Laravel's key and channel
names are exactly what Go sees.

### Where to read the code

| File | What it shows |
|---|---|
| [laravel/app/Simulation/Simulation.php](laravel/app/Simulation/Simulation.php) | Producer: envelope, publishing to the 3 pipelines, 202 vs. sync wait |
| [laravel/app/Jobs/ProcessSimulatedEvent.php](laravel/app/Jobs/ProcessSimulatedEvent.php) | Pipeline A job: `$tries`, `$backoff`, `failed()` |
| [laravel/app/Console/Commands/CollectResults.php](laravel/app/Console/Commands/CollectResults.php) | Return leg: SUBSCRIBE in a CLI process, throttled broadcast |
| [laravel/app/Simulation/Aggregator.php](laravel/app/Simulation/Aggregator.php) | Per-run stats: duplicates, percentiles, per-worker split |
| [go-worker/internal/worker/stream.go](go-worker/internal/worker/stream.go) | Consumer group, backpressure, ack, reclaim (`XPENDING`/`XCLAIM`), DLQ, graceful leave |
| [go-worker/internal/worker/pubsub.go](go-worker/internal/worker/pubsub.go) | The Pub/Sub consumer and everything it can't do |
| [go-worker/internal/worker/pool.go](go-worker/internal/worker/pool.go) | Bounded concurrency: take a slot before taking a message |
| [go-worker/cmd/loadgen/main.go](go-worker/cmd/loadgen/main.go) | HTTP load generator |
| [laravel/resources/views/dashboard.blade.php](laravel/resources/views/dashboard.blade.php) | The dashboard (plain JS + pusher-js against Reverb) |
| [docker/php/Dockerfile](docker/php/Dockerfile) | One code build, two images: `fpm` and `octane` (adds Swoole) |
| [docker/nginx/default.conf](docker/nginx/default.conf) | One nginx, two doors: proxy to Octane on :80 (the default), FastCGI to FPM on :81 |
| [docker-compose.yml](docker-compose.yml) | Every service and its knobs |

## Before taking this to production

These are deliberately left out of the demo:

- **Idempotency.** Streams deliver at-least-once: a worker that crashes after doing the work but before `XACK` will see the event again. Key side effects by event id (a unique constraint, or `SET NX` with a TTL).
- **Transactional outbox.** If Laravel writes to MySQL/Postgres *and* publishes an event, either can fail without the other. Write the event to an `outbox` table in the same transaction, and relay it to the stream from there.
- **Stream trimming.** Workers `XDEL` after `XACK`, so the stream equals the backlog. The alternative is `XADD … MAXLEN ~ N`. Size N well above any backlog you can hit, or you will trim unprocessed work.
- **Claim idle vs. processing time.** `CLAIM_IDLE_MS` (5 s) must exceed your slowest event, or a slow-but-alive worker's event gets reclaimed and runs twice.
- **The collector is a single process** with in-memory stats, which is fine for a dashboard. For durable status, write each result to a store (`HSET event:{id}`) and let clients poll or subscribe.
- **Redis is a single node with AOF.** For HA use Sentinel or a managed Redis. At much larger scale, or with long retention, Kafka, NATS JetStream or RabbitMQ streams are the usual next step.
- **Observability.** Export queue depth, consumer lag (`XINFO GROUPS` → `lag`), DLQ size and p95 latency to Prometheus. On the Laravel side, Horizon gives most of this for free.
- **The HTTP edge.** If request boot time is the bottleneck, Octane helps (1.8–2× here), but plan its memory and audit for state that leaks between requests. If waiting is the bottleneck, Octane doesn't help: return `202` and push the result.
