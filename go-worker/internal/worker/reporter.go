package worker

import (
	"context"
	"encoding/json"
	"time"

	"eventdemo/go-worker/internal/sim"

	"github.com/redis/go-redis/v9"
)

// Reporter publishes outcomes in the same JSON shape the PHP workers use.
type Reporter struct {
	Name string
}

func (r Reporter) result(env sim.Envelope, status string, attempt int, startedAt float64, errMsg string) sim.Result {
	return sim.Result{
		V: 1, ID: env.ID, RunID: env.RunID, Pipeline: env.Pipeline,
		Status: status, Attempt: attempt, Worker: r.Name, WorkerKind: "go",
		AcceptedAt: env.AcceptedAt, StartedAt: startedAt, FinishedAt: sim.Now(),
		Error: errMsg,
	}
}

// Queue adds the report commands to a pipeline, so they travel in the same round
// trip as the XACK that settles the event.
func (r Reporter) Queue(ctx context.Context, p redis.Pipeliner, env sim.Envelope, status string, attempt int, startedAt float64, errMsg string) {
	b, _ := json.Marshal(r.result(env, status, attempt, startedAt, errMsg))

	// Fan-out notification: the Laravel collector is subscribed to this.
	p.Publish(ctx, sim.ResultsChannel, b)

	// Point-to-point reply for an HTTP request blocked in http-sync mode.
	if env.ReplyTo != "" && status != sim.StatusRetry {
		p.LPush(ctx, env.ReplyTo, b)
		p.Expire(ctx, env.ReplyTo, time.Minute)
	}
}

// Send reports on its own round trip.
func (r Reporter) Send(ctx context.Context, rdb *redis.Client, env sim.Envelope, status string, attempt int, startedAt float64, errMsg string) error {
	_, err := rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		r.Queue(ctx, p, env, status, attempt, startedAt, errMsg)
		return nil
	})
	return err
}
