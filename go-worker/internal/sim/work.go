package sim

import (
	"crypto/sha256"
	"math/rand/v2"
	"strconv"
	"time"
)

// Perform is the simulated business logic, identical to Laravel's SimulatedWork:
// sleep workMs (waiting on I/O), then cpuIters chained SHA-256 rounds (CPU work).
//
// The sleep is where Go wins: a sleeping goroutine costs a few KB and no thread,
// so one process can have thousands of events "waiting on I/O" at once.
func Perform(workMs, cpuIters int) {
	if workMs > 0 {
		time.Sleep(time.Duration(workMs) * time.Millisecond)
	}

	var h []byte
	for i := range cpuIters {
		sum := sha256.Sum256(strconv.AppendInt(h, int64(i), 10))
		h = sum[:]
	}
}

// ShouldFail decides whether this attempt fails, per the run's fail_rate.
func ShouldFail(rate float64) bool {
	return rate > 0 && rand.Float64() < rate
}
