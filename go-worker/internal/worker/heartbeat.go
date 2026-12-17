package worker

import (
	"bufio"
	"context"
	"encoding/json"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"eventdemo/go-worker/internal/sim"

	"github.com/redis/go-redis/v9"
)

// Heartbeat publishes this replica's vital signs every second on sim:heartbeat.
// The Laravel collector shows them next to the PHP workers' heartbeats.
func Heartbeat(ctx context.Context, rdb *redis.Client, name string, stream, pubsub *Pool) {
	started := time.Now()
	modes := []string{}
	if stream != nil {
		modes = append(modes, "go-stream")
	}
	if pubsub != nil {
		modes = append(modes, "go-pubsub")
	}

	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}

		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		s, p := stream.Stats(), pubsub.Stats()

		b, _ := json.Marshal(map[string]any{
			"worker":      name,
			"kind":        "go",
			"modes":       modes,
			"concurrency": s.Concurrency + p.Concurrency,
			"inflight":    s.Inflight + p.Inflight,
			"processed":   s.Processed + p.Processed,
			"per_mode":    map[string]PoolStats{"go-stream": s, "go-pubsub": p},
			"rss_mb":      rssMB(),
			"heap_mb":     round1(float64(mem.HeapAlloc) / (1 << 20)),
			"goroutines":  runtime.NumGoroutine(),
			"uptime_s":    int(time.Since(started).Seconds()),
		})
		rdb.Publish(ctx, sim.HeartbeatChannel, b)
	}
}

// rssMB reads resident memory from /proc, the same way the PHP workers do.
func rssMB() float64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if rest, ok := strings.CutPrefix(sc.Text(), "VmRSS:"); ok {
			kb, _ := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 64)
			return round1(kb / 1024)
		}
	}
	return 0
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
