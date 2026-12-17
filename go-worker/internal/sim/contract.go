// Package sim holds the contract shared with the Laravel app: Redis key names and
// the JSON shapes of events and results. It mirrors laravel/app/Simulation/Keys.php,
// Simulation::makeEvent() and Reporter::report(). Change one side, change the other.
package sim

import (
	"encoding/json"
	"time"
)

const (
	StreamKey        = "sim:stream"    // Redis Stream: work for the go-stream pipeline
	StreamGroup      = "go-workers"    // consumer group shared by every Go replica
	DLQKey           = "sim:dlq"       // Redis Stream: events that failed every delivery
	PubSubChannel    = "sim:pubsub"    // Pub/Sub: work for the go-pubsub pipeline
	ResultsChannel   = "sim:results"   // Pub/Sub: every worker reports outcomes here
	HeartbeatChannel = "sim:heartbeat" // Pub/Sub: worker liveness and memory
)

// Envelope is the event Laravel publishes (version 1).
type Envelope struct {
	V          int             `json:"v"`
	ID         string          `json:"id"`
	RunID      string          `json:"run_id"`
	Pipeline   string          `json:"pipeline"`
	WorkMs     int             `json:"work_ms"`
	CPUIters   int             `json:"cpu_iters"`
	FailRate   float64         `json:"fail_rate"`
	AcceptedAt float64         `json:"accepted_at"` // unix seconds, microsecond precision
	ReplyTo    string          `json:"reply_to,omitempty"`
	Payload    json.RawMessage `json:"payload,omitempty"`
}

// Result is what a worker reports on ResultsChannel (and LPUSHes to ReplyTo).
type Result struct {
	V          int     `json:"v"`
	ID         string  `json:"id"`
	RunID      string  `json:"run_id"`
	Pipeline   string  `json:"pipeline"`
	Status     string  `json:"status"` // ok | retry | failed
	Attempt    int     `json:"attempt"`
	Worker     string  `json:"worker"`
	WorkerKind string  `json:"worker_kind"`
	AcceptedAt float64 `json:"accepted_at"`
	StartedAt  float64 `json:"started_at"`
	FinishedAt float64 `json:"finished_at"`
	Error      string  `json:"error,omitempty"`
}

const (
	StatusOK     = "ok"
	StatusRetry  = "retry"
	StatusFailed = "failed"
)

// Now returns unix time in seconds as a float, the same unit as PHP's microtime(true).
func Now() float64 {
	return float64(time.Now().UnixMicro()) / 1e6
}
