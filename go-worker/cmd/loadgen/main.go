// Command loadgen fires real HTTP requests at the Laravel API: one request per event,
// many in parallel. It measures the ingress (nginx + Octane, or nginx + PHP-FPM), which the
// dashboard's "burst" mode deliberately skips.
//
//	docker compose run --rm loadgen -pipeline go-stream -n 5000 -c 100
//	docker compose run --rm loadgen -pipeline go-stream -n 500 -c 50 -sync
//	docker compose run --rm loadgen -pipeline go-stream -n 5000 -c 100 -via fpm
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	via := flag.String("via", "octane", "HTTP server: octane (nginx → Octane on Swoole) | fpm (nginx → PHP-FPM)")
	base := flag.String("base", "", "Laravel base URL (overrides -via)")
	pipeline := flag.String("pipeline", "go-stream", "laravel | go-pubsub | go-stream")
	n := flag.Int("n", 2000, "number of requests (= events)")
	c := flag.Int("c", 50, "concurrent connections")
	workMs := flag.Int("work-ms", 50, "simulated I/O wait per event, ms")
	cpu := flag.Int("cpu", 0, "simulated CPU work per event, SHA-256 rounds")
	fail := flag.Float64("fail", 0, "chance an attempt fails, 0..1")
	sync_ := flag.Bool("sync", false, "each request waits for the worker's reply (http-sync) instead of 202")
	flag.Parse()

	ingress := "http"
	if *sync_ {
		ingress = "http-sync"
	}

	// Same nginx, two doors: port 80 → Octane (the default), port 81 → PHP-FPM.
	if *base == "" {
		switch *via {
		case "octane":
			*base = envOr("BASE_URL", "http://web")
		case "fpm":
			*base = envOr("FPM_URL", "http://web:81")
		default:
			fmt.Fprintln(os.Stderr, "-via must be octane or fpm")
			os.Exit(2)
		}
	}

	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *c,
			MaxIdleConnsPerHost: *c,
		},
	}

	// 1. Create the run, so the dashboard shows it.
	var run struct {
		ID   string `json:"id"`
		Edge string `json:"edge"` // which HTTP server accepted the run, as Laravel reports it
	}
	body, _ := json.Marshal(map[string]any{
		"pipeline": *pipeline, "count": *n, "work_ms": *workMs,
		"cpu_iters": *cpu, "fail_rate": *fail, "ingress": ingress,
	})
	if err := postJSON(client, *base+"/api/runs", body, &run); err != nil {
		fmt.Fprintln(os.Stderr, "could not create run:", err)
		os.Exit(1)
	}
	fmt.Printf("run %s · server=%s · pipeline=%s ingress=%s · %d requests, %d concurrent, work=%dms\n\n",
		run.ID, run.Edge, *pipeline, ingress, *n, *c, *workMs)

	// 2. Fire n requests from c goroutines.
	url := *base + "/api/runs/" + run.ID + "/events"
	var (
		next     atomic.Int64
		done     atomic.Int64
		mu       sync.Mutex
		lat      = make([]float64, 0, *n)
		statuses = map[string]int{}
		wg       sync.WaitGroup
	)
	start := time.Now()

	stopProgress := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-stopProgress:
				return
			case <-t.C:
				d := done.Load()
				fmt.Printf("  %5d/%d sent · %6.0f req/s\n", d, *n, float64(d)/time.Since(start).Seconds())
			}
		}
	}()

	for range *c {
		wg.Go(func() {
			for next.Add(1) <= int64(*n) {
				t0 := time.Now()
				status := "error"
				resp, err := client.Post(url, "application/json", nil)
				if err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					status = fmt.Sprint(resp.StatusCode)
				}
				ms := float64(time.Since(t0).Microseconds()) / 1000

				mu.Lock()
				lat = append(lat, ms)
				statuses[status]++
				mu.Unlock()
				done.Add(1)
			}
		})
	}
	wg.Wait()
	close(stopProgress)
	elapsed := time.Since(start)

	// 3. Report.
	sort.Float64s(lat)
	codes := make([]string, 0, len(statuses))
	for k := range statuses {
		codes = append(codes, k)
	}
	slices.Sort(codes)

	server := map[string]string{"fpm": "PHP-FPM", "octane": "Octane (Swoole)"}[run.Edge]
	fmt.Printf("\n%d requests in %.2fs = %.0f req/s through nginx + %s\n", len(lat), elapsed.Seconds(), float64(len(lat))/elapsed.Seconds(), server)
	fmt.Printf("latency ms  p50 %.1f · p95 %.1f · p99 %.1f · max %.1f\n", pct(lat, 50), pct(lat, 95), pct(lat, 99), pct(lat, 100))
	fmt.Print("status     ")
	for _, k := range codes {
		fmt.Printf(" %s×%d", k, statuses[k])
	}
	fmt.Println()
	if !*sync_ {
		fmt.Println("\n(202 = accepted. Processing continues in the workers: watch the dashboard.)")
	}
}

func postJSON(client *http.Client, url string, body []byte, into any) error {
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, raw)
	}
	return json.Unmarshal(raw, into)
}

func pct(sorted []float64, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := max(0, (p*len(sorted)+99)/100-1)
	return sorted[min(i, len(sorted)-1)]
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
