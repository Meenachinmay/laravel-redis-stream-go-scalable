// Command worker consumes simulation events from Redis.
//
// One binary runs both consumers so the dashboard can compare them side by side:
// the Redis Streams consumer group (recommended) and the Pub/Sub subscriber (the
// anti-pattern). Choose with WORKER_MODES.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"eventdemo/go-worker/internal/worker"

	"github.com/redis/go-redis/v9"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))

	host, _ := os.Hostname()
	name := env("WORKER_NAME", "go-"+host[:min(6, len(host))])
	modes := strings.Split(env("WORKER_MODES", "stream,pubsub"), ",")
	concurrency := envInt("CONCURRENCY", 100)

	rdb := redis.NewClient(&redis.Options{
		Addr: env("REDIS_ADDR", "redis:6379"),
		// Each running event briefly needs a connection to ACK and report.
		PoolSize: 2*concurrency + 10,
	})
	defer rdb.Close()

	// SIGTERM (docker stop) cancels ctx: stop taking new events, finish running ones.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	waitForRedis(ctx, rdb, log)

	var readers sync.WaitGroup
	var stream *worker.StreamConsumer
	var pubsub *worker.PubSubConsumer
	var streamPool, pubsubPool *worker.Pool

	if slices.Contains(modes, "stream") {
		stream = worker.NewStreamConsumer(rdb, name, worker.StreamConfig{
			Concurrency:   concurrency,
			BatchSize:     envInt("BATCH_SIZE", 50),
			ClaimIdle:     time.Duration(envInt("CLAIM_IDLE_MS", 5000)) * time.Millisecond,
			MaxDeliveries: envInt("MAX_DELIVERIES", 3),
		}, log)
		streamPool = stream.Pool()
		readers.Go(func() { stream.Run(ctx) })
	}
	if slices.Contains(modes, "pubsub") {
		pubsub = worker.NewPubSubConsumer(rdb, name, concurrency, log)
		pubsubPool = pubsub.Pool()
		readers.Go(func() { pubsub.Run(ctx) })
	}

	go worker.Heartbeat(ctx, rdb, name, streamPool, pubsubPool)
	log.Info("worker started", "name", name, "modes", modes, "concurrency_per_mode", concurrency)

	<-ctx.Done()
	log.Info("shutting down: no new events, finishing running ones")
	readers.Wait()

	for _, p := range []*worker.Pool{streamPool, pubsubPool} {
		if p != nil && !p.Wait(10*time.Second) {
			log.Warn("gave up waiting; unfinished stream events will be reclaimed by another replica")
		}
	}
	if stream != nil {
		stream.Leave()
	}
	log.Info("stopped")
}

func waitForRedis(ctx context.Context, rdb *redis.Client, log *slog.Logger) {
	for ctx.Err() == nil {
		if err := rdb.Ping(ctx).Err(); err == nil {
			return
		} else {
			log.Info("waiting for redis", "err", err)
		}
		time.Sleep(time.Second)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return fallback
}
