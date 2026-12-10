package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

var errUnboundedShutdown = errors.New("workers did not stop within the shutdown bound")

// Stop reasons, recorded so a run can say *why* a phase ended rather than
// leaving the reader to infer it from the elapsed time.
const (
	stopNone int32 = iota
	stopDuration
	stopDrained
	stopEmpty
	stopParent
)

type PhaseConfig struct {
	Label           string
	Producers       int
	Workers         int
	Duration        time.Duration
	OpTimeout       time.Duration
	ShutdownTimeout time.Duration
	EmptyBackoff    time.Duration
	// EmptyStreakFactor requires this many consecutive empty dequeues per
	// worker before a stop-on-empty is believed.
	EmptyStreakFactor int
	ConsumerPrefix    string
	StopWhenEmpty     bool
	// DrainTarget > 0 ends the phase as soon as this many jobs have been
	// dequeued and acknowledged, which is the precise backlog completion
	// criterion. 0 means "run for the whole duration".
	DrainTarget int64
	Logf        func(phase, format string, args ...any)
}

type PhaseResult struct {
	Label          string
	Producers      int
	Workers        int
	EnqueueOK      int64
	EnqueueErr     int64
	EnqueueLat     []float64
	DequeueOK      int64
	DequeueErr     int64
	DequeueEmpty   int64
	DequeueLat     []float64
	OpTimeouts     int64
	ElapsedSec     float64
	StopReason     string
	ShutdownOK     bool
	ShutdownWaitMs float64
	Goroutines     int
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }

func round3(f float64) float64 { return math.Round(f*1000) / 1000 }

// runPhase drives producers and workers for a bounded window and then verifies
// that every goroutine actually stopped.
//
// Two independent bounds protect the run:
//   - phaseCtx caps the phase window (and therefore every operation derived
//     from it, since each call also gets its own op timeout);
//   - a watchdog on wg.Wait reports the phase as unbounded rather than letting
//     the harness block forever behind a worker stuck in a client call.
func runPhase(parent context.Context, b QueueBackend, cfg PhaseConfig) (PhaseResult, error) {
	res := PhaseResult{Label: cfg.Label, Producers: cfg.Producers, Workers: cfg.Workers}
	if cfg.Logf == nil {
		cfg.Logf = func(string, string, ...any) {}
	}
	if cfg.EmptyStreakFactor <= 0 {
		cfg.EmptyStreakFactor = 2
	}

	phaseCtx, cancel := context.WithTimeout(parent, cfg.Duration)
	defer cancel()

	var wg sync.WaitGroup
	var muEnq, muDeq sync.Mutex
	var enqLat, deqLat []float64

	var seq, enqOK, enqErr, deqOK, deqErr, deqEmpty, opTimeouts, emptyStreak atomic.Int64
	var stopReason atomic.Int32

	markStop := func(reason int32) {
		if stopReason.CompareAndSwap(stopNone, reason) {
			cancel()
		}
	}

	start := time.Now()
	cfg.Logf(cfg.Label, "start producers=%d workers=%d duration=%s drain_target=%d",
		cfg.Producers, cfg.Workers, cfg.Duration, cfg.DrainTarget)

	for p := 0; p < cfg.Producers; p++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			local := make([]float64, 0, 8192)
			for {
				if phaseCtx.Err() != nil {
					break
				}
				opCtx, opCancel := context.WithTimeout(phaseCtx, cfg.OpTimeout)
				n := seq.Add(1)
				t0 := time.Now()
				err := b.Enqueue(opCtx, makePayload(int(n)))
				el := ms(time.Since(t0))
				opCancel()
				if err != nil {
					if phaseCtx.Err() != nil {
						break
					}
					if errors.Is(err, context.DeadlineExceeded) {
						opTimeouts.Add(1)
					}
					enqErr.Add(1)
					continue
				}
				enqOK.Add(1)
				local = append(local, el)
			}
			muEnq.Lock()
			enqLat = append(enqLat, local...)
			muEnq.Unlock()
		}(p)
	}

	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			consumer := fmt.Sprintf("%s-%d", cfg.ConsumerPrefix, id)
			local := make([]float64, 0, 8192)
			for {
				if phaseCtx.Err() != nil {
					break
				}
				opCtx, opCancel := context.WithTimeout(phaseCtx, cfg.OpTimeout)
				t0 := time.Now()
				_, ok, err := b.DequeueAndAck(opCtx, consumer)
				el := ms(time.Since(t0))
				opCancel()
				if err != nil {
					if phaseCtx.Err() != nil {
						break
					}
					if errors.Is(err, context.DeadlineExceeded) {
						opTimeouts.Add(1)
					}
					deqErr.Add(1)
					continue
				}
				if !ok {
					deqEmpty.Add(1)
					if cfg.StopWhenEmpty && emptyStreak.Add(1) >= int64(cfg.Workers*cfg.EmptyStreakFactor) {
						markStop(stopEmpty)
						break
					}
					if cfg.EmptyBackoff > 0 {
						select {
						case <-time.After(cfg.EmptyBackoff):
						case <-phaseCtx.Done():
						}
					}
					continue
				}
				emptyStreak.Store(0)
				total := deqOK.Add(1)
				local = append(local, el)
				if cfg.DrainTarget > 0 && total >= cfg.DrainTarget {
					markStop(stopDrained)
					break
				}
			}
			muDeq.Lock()
			deqLat = append(deqLat, local...)
			muDeq.Unlock()
		}(w)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	// The measured window ends when the phase window closes, which is not the
	// same instant as "the last worker returned". Waiting on either signal
	// means this never blocks on bookkeeping alone.
	select {
	case <-phaseCtx.Done():
	case <-done:
	}
	stopAt := time.Now()

	// Watchdog: the phase must still unwind on its own.
	var bounded bool
	select {
	case <-done:
		bounded = true
	case <-time.After(cfg.ShutdownTimeout):
		bounded = false
	}
	unwound := time.Now()

	res.ShutdownOK = bounded
	res.ShutdownWaitMs = round3(ms(unwound.Sub(stopAt)))
	res.ElapsedSec = round3(stopAt.Sub(start).Seconds())
	res.Goroutines = runtime.NumGoroutine()
	res.OpTimeouts = opTimeouts.Load()
	res.EnqueueOK, res.EnqueueErr = enqOK.Load(), enqErr.Load()
	res.DequeueOK, res.DequeueErr, res.DequeueEmpty = deqOK.Load(), deqErr.Load(), deqEmpty.Load()
	// Taken under the same locks the workers append with: when the shutdown
	// bound was exceeded a straggler may still be appending, and reading the
	// slice headers unguarded there would be a data race.
	muEnq.Lock()
	res.EnqueueLat = append([]float64(nil), enqLat...)
	muEnq.Unlock()
	muDeq.Lock()
	res.DequeueLat = append([]float64(nil), deqLat...)
	muDeq.Unlock()

	switch {
	case parent.Err() != nil:
		res.StopReason = "parent_cancelled"
	default:
		switch stopReason.Load() {
		case stopDrained:
			res.StopReason = "drained"
		case stopEmpty:
			res.StopReason = "queue_empty"
		case stopParent:
			res.StopReason = "parent_cancelled"
		default:
			res.StopReason = "duration"
		}
	}

	cfg.Logf(cfg.Label, "stop=%s elapsed=%.3fs enq_ok=%d deq_ok=%d deq_empty=%d errs=%d op_timeouts=%d shutdown_bounded=%v unwind=%.1fms goroutines=%d",
		res.StopReason, res.ElapsedSec, res.EnqueueOK, res.DequeueOK, res.DequeueEmpty,
		res.EnqueueErr+res.DequeueErr, res.OpTimeouts, res.ShutdownOK, res.ShutdownWaitMs, res.Goroutines)

	if !bounded {
		return res, fmt.Errorf("%s: %w (waited %s)", cfg.Label, errUnboundedShutdown, cfg.ShutdownTimeout)
	}
	return res, nil
}

// percentile uses the nearest-rank definition: index = ceil(p/100 * n) - 1 on
// the ascending-sorted sample. It is spelled out here and in lab/methodology.md
// so the reported p50/p95/p99 values are reproducible from the same raw counts.
func percentile(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	idx := int(math.Ceil((p/100.0)*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return round3(sorted[idx])
}
