package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"eventdemo/go-worker/internal/sim"

	"github.com/redis/go-redis/v9"
)

type StreamConfig struct {
	Concurrency   int           // events processed at once by this replica
	BatchSize     int           // most entries fetched per XREADGROUP
	ClaimIdle     time.Duration // un-acked this long = the consumer failed or died; hand it out again
	MaxDeliveries int           // deliveries before an event goes to the dead-letter stream
}

// StreamConsumer is the recommended design: a Redis Stream read through a consumer group.
//
//   - Durable: XADD stores the entry; it waits there even if no worker is running.
//   - Load-balanced: each entry goes to ONE consumer in the group, so adding replicas
//     divides the work instead of duplicating it.
//   - Acknowledged: an entry stays in the group's Pending Entries List (PEL) until
//     XACK. If a worker crashes or fails, another one reclaims it after ClaimIdle.
type StreamConsumer struct {
	rdb  *redis.Client
	name string
	cfg  StreamConfig
	pool *Pool
	rep  Reporter
	log  *slog.Logger
	// Handlers run on bg, not on the shutdown-aware ctx: when SIGTERM arrives we stop
	// taking new events but let events already running finish and XACK.
	bg context.Context
}

func NewStreamConsumer(rdb *redis.Client, name string, cfg StreamConfig, log *slog.Logger) *StreamConsumer {
	return &StreamConsumer{
		rdb: rdb, name: name, cfg: cfg,
		pool: NewPool(cfg.Concurrency),
		rep:  Reporter{Name: name},
		log:  log.With("consumer", "stream"),
		bg:   context.Background(),
	}
}

func (c *StreamConsumer) Pool() *Pool { return c.pool }

// Run reads new entries until ctx is cancelled.
func (c *StreamConsumer) Run(ctx context.Context) {
	c.ensureGroup(ctx)
	go c.reclaimLoop(ctx)

	c.log.Info("reading", "stream", sim.StreamKey, "group", sim.StreamGroup, "concurrency", c.cfg.Concurrency)

	for {
		// Backpressure: wait for one free slot, then grab any others free right now.
		if !c.pool.Acquire(ctx) {
			return
		}
		want := 1 + c.pool.TryAcquire(c.cfg.BatchSize-1)

		res, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    sim.StreamGroup,
			Consumer: c.name,
			Streams:  []string{sim.StreamKey, ">"}, // ">" = entries never delivered to anyone
			Count:    int64(want),
			Block:    2 * time.Second,
		}).Result()

		got := 0
		for _, s := range res {
			for _, m := range s.Messages {
				got++
				c.pool.Go(func() { c.handle(m, 1) })
			}
		}
		c.pool.Release(want - got)

		if err != nil && !errors.Is(err, redis.Nil) {
			if ctx.Err() != nil {
				return
			}
			if isNoGroup(err) {
				c.ensureGroup(ctx) // the stream was deleted (dashboard reset)
				continue
			}
			c.log.Warn("XREADGROUP failed", "err", err)
			sleep(ctx, time.Second)
		}
	}
}

func (c *StreamConsumer) handle(m redis.XMessage, attempt int) {
	ctx := c.bg

	env, err := decode(m)
	if err != nil {
		c.deadLetter(m, sim.Envelope{}, attempt, sim.Now(), "undecodable: "+err.Error())
		return
	}

	started := sim.Now()
	sim.Perform(env.WorkMs, env.CPUIters)

	if sim.ShouldFail(env.FailRate) {
		if attempt >= c.cfg.MaxDeliveries {
			c.deadLetter(m, env, attempt, started, "simulated failure")
			return
		}
		// No XACK on purpose. The entry stays pending; reclaimLoop retries it after ClaimIdle.
		if err := c.rep.Send(ctx, c.rdb, env, sim.StatusRetry, attempt, started, "simulated failure"); err != nil {
			c.log.Warn("report failed", "id", env.ID, "err", err)
		}
		return
	}

	// Settle and report in one round trip. Ack AFTER the work = at-least-once delivery:
	// a crash before this line means the event runs again, so handlers must be idempotent.
	_, err = c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.XAck(ctx, sim.StreamKey, sim.StreamGroup, m.ID)
		p.XDel(ctx, sim.StreamKey, m.ID) // keep the stream equal to the backlog
		c.rep.Queue(ctx, p, env, sim.StatusOK, attempt, started, "")
		return nil
	})
	if err != nil {
		c.log.Warn("ack failed", "id", m.ID, "err", err)
		return
	}
	c.pool.processed.Add(1)
}

// deadLetter parks an event that keeps failing in sim:dlq, and settles it.
func (c *StreamConsumer) deadLetter(m redis.XMessage, env sim.Envelope, attempt int, started float64, reason string) {
	ctx := c.bg
	data, _ := m.Values["data"].(string)

	_, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.XAdd(ctx, &redis.XAddArgs{Stream: sim.DLQKey, Values: map[string]any{
			"data": data, "reason": reason, "attempts": attempt, "source_id": m.ID, "worker": c.name,
		}})
		p.XAck(ctx, sim.StreamKey, sim.StreamGroup, m.ID)
		p.XDel(ctx, sim.StreamKey, m.ID)
		if env.ID != "" {
			c.rep.Queue(ctx, p, env, sim.StatusFailed, attempt, started, reason)
		}
		return nil
	})
	if err != nil {
		c.log.Warn("dead-letter failed", "id", m.ID, "err", err)
		return
	}
	c.pool.failed.Add(1)
}

func (c *StreamConsumer) reclaimLoop(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.reclaim(ctx)
		}
	}
}

// reclaim takes over entries some consumer received but never acknowledged: it
// failed (retry), crashed, or was stopped mid-event. Every replica runs this.
func (c *StreamConsumer) reclaim(ctx context.Context) {
	free := c.pool.TryAcquire(100)
	used := 0
	defer func() { c.pool.Release(free - used) }()
	if free == 0 {
		return
	}

	pending, err := c.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: sim.StreamKey, Group: sim.StreamGroup,
		Idle: c.cfg.ClaimIdle, Start: "-", End: "+", Count: int64(free),
	}).Result()
	if err != nil || len(pending) == 0 {
		return
	}

	deliveries := make(map[string]int64, len(pending))
	ids := make([]string, 0, len(pending))
	for _, p := range pending {
		deliveries[p.ID] = p.RetryCount
		ids = append(ids, p.ID)
	}

	// XCLAIM re-checks MinIdle atomically: if two replicas race for an entry, one wins.
	msgs, err := c.rdb.XClaim(ctx, &redis.XClaimArgs{
		Stream: sim.StreamKey, Group: sim.StreamGroup, Consumer: c.name,
		MinIdle: c.cfg.ClaimIdle, Messages: ids,
	}).Result()
	if err != nil {
		return
	}

	for _, m := range msgs {
		attempt := int(deliveries[m.ID]) + 1 // XCLAIM just counted one more delivery
		used++
		if attempt > c.cfg.MaxDeliveries {
			// Delivered MaxDeliveries times yet never settled: likely a "poison" event that
			// crashes its worker every time. Park it instead of crashing forever.
			env, _ := decode(m)
			c.pool.Go(func() { c.deadLetter(m, env, attempt-1, sim.Now(), "exceeded max deliveries") })
			continue
		}
		c.pool.Go(func() { c.handle(m, attempt) })
	}
}

// Leave removes this consumer from the group if it holds no pending entries.
// Called on shutdown so replicas that come and go don't pile up in XINFO CONSUMERS.
func (c *StreamConsumer) Leave() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	mine, err := c.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: sim.StreamKey, Group: sim.StreamGroup, Start: "-", End: "+", Count: 1, Consumer: c.name,
	}).Result()
	if err == nil && len(mine) == 0 {
		c.rdb.XGroupDelConsumer(ctx, sim.StreamKey, sim.StreamGroup, c.name)
	}
}

func (c *StreamConsumer) ensureGroup(ctx context.Context) {
	// "0" = a brand-new group starts from the beginning, so a backlog written while no
	// worker existed is still processed. MKSTREAM creates the stream if it's missing.
	err := c.rdb.XGroupCreateMkStream(ctx, sim.StreamKey, sim.StreamGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") && ctx.Err() == nil {
		c.log.Warn("could not create consumer group", "err", err)
	}
}

func decode(m redis.XMessage) (sim.Envelope, error) {
	var env sim.Envelope
	data, ok := m.Values["data"].(string)
	if !ok {
		return env, fmt.Errorf("entry %s has no data field", m.ID)
	}
	return env, json.Unmarshal([]byte(data), &env)
}

func isNoGroup(err error) bool {
	return strings.Contains(err.Error(), "NOGROUP")
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
