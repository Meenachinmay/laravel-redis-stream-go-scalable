package worker

import (
	"context"
	"encoding/json"
	"log/slog"

	"eventdemo/go-worker/internal/sim"

	"github.com/redis/go-redis/v9"
)

// PubSubConsumer is the design this demo argues AGAINST for work queues. It works,
// and it is fast, but watch the dashboard:
//
//   - No storage: PUBLISH delivers to whoever is subscribed at that instant. Worker
//     down or restarting = events gone. PUBLISH even returns 0 to tell you.
//   - No load-balancing: every subscriber gets every message. Two replicas = every
//     event processed twice. Scaling out multiplies the work instead of dividing it.
//   - No ack, no retry: a failed event has nothing to be retried from.
//   - Messages we haven't started yet sit in this process's buffer and in Redis'
//     per-client output buffer; a slow subscriber is eventually disconnected.
//
// Pub/Sub is the right tool for the return leg (sim:results → collector → browser):
// a live notification that someone is listening for right now.
type PubSubConsumer struct {
	rdb  *redis.Client
	name string
	pool *Pool
	rep  Reporter
	log  *slog.Logger
	bg   context.Context
}

func NewPubSubConsumer(rdb *redis.Client, name string, concurrency int, log *slog.Logger) *PubSubConsumer {
	return &PubSubConsumer{
		rdb: rdb, name: name,
		pool: NewPool(concurrency),
		rep:  Reporter{Name: name},
		log:  log.With("consumer", "pubsub"),
		bg:   context.Background(),
	}
}

func (c *PubSubConsumer) Pool() *Pool { return c.pool }

func (c *PubSubConsumer) Run(ctx context.Context) {
	sub := c.rdb.Subscribe(ctx, sim.PubSubChannel)
	defer sub.Close()

	if _, err := sub.Receive(ctx); err != nil { // wait for the subscription to be confirmed
		if ctx.Err() == nil {
			c.log.Error("subscribe failed", "err", err)
		}
		return
	}
	c.log.Info("subscribed", "channel", sim.PubSubChannel, "concurrency", c.pool.Size())

	ch := sub.Channel(redis.WithChannelSize(1000))
	for {
		select {
		case <-ctx.Done():
			// Whatever is still buffered in ch is lost here. There is no copy anywhere.
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			if !c.pool.Acquire(ctx) {
				return
			}
			c.pool.Go(func() { c.handle(msg.Payload) })
		}
	}
}

func (c *PubSubConsumer) handle(payload string) {
	var env sim.Envelope
	if err := json.Unmarshal([]byte(payload), &env); err != nil {
		c.log.Warn("undecodable message dropped", "err", err)
		return
	}

	started := sim.Now()
	sim.Perform(env.WorkMs, env.CPUIters)

	status, reason := sim.StatusOK, ""
	if sim.ShouldFail(env.FailRate) {
		// Nothing to retry from: Pub/Sub kept no copy of the event.
		status, reason = sim.StatusFailed, "simulated failure (pub/sub cannot retry)"
		c.pool.failed.Add(1)
	} else {
		c.pool.processed.Add(1)
	}

	if err := c.rep.Send(c.bg, c.rdb, env, status, 1, started, reason); err != nil {
		c.log.Warn("report failed", "id", env.ID, "err", err)
	}
}
