package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"
)

// harnessVersion identifies the corrected harness. Runs produced before this
// version (see evidence/failed-run-48536419367) must not be mixed with runs
// produced by it.
const harnessVersion = "2.0.0"

// ---------------------------------------------------------------------------
// Logging
// ---------------------------------------------------------------------------

type TimelineEntry struct {
	At     string `json:"at"`
	Phase  string `json:"phase"`
	Event  string `json:"event"`
	Detail string `json:"detail,omitempty"`
}

type logger struct {
	mu sync.Mutex
	tl []TimelineEntry
}

func (l *logger) Log(phase, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	now := time.Now().UTC()
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(os.Stderr, "%s [%s] %s\n", now.Format("2006-01-02T15:04:05.000Z"), phase, msg)
	l.tl = append(l.tl, TimelineEntry{
		At:    now.Format(time.RFC3339Nano),
		Phase: phase,
		Event: msg,
	})
}

func (l *logger) Snapshot() []TimelineEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]TimelineEntry, len(l.tl))
	copy(out, l.tl)
	return out
}

// ---------------------------------------------------------------------------
// Report shapes
// ---------------------------------------------------------------------------

// Reconcile compares what the harness observed with what the engine itself
// reports, so "the benchmark finished" is never taken on the client's word.
type Reconcile struct {
	Workload        string `json:"workload"`
	SeedRequested   int64  `json:"seed_requested"`
	SeededReady     int64  `json:"seeded_ready_after_seed"`
	Processed       int64  `json:"processed_observed"`
	EngineProcessed int64  `json:"engine_processed"`
	EngineReadyLeft int64  `json:"engine_ready_left"`
	EngineClaimed   int64  `json:"engine_claimed_left"`
	EngineRetained  int64  `json:"engine_retained"`
	Reconciled      bool   `json:"reconciled"`
	Drained         bool   `json:"drained"`
	Note            string `json:"note,omitempty"`
}

type WarmupDigest struct {
	ElapsedSec float64 `json:"elapsed_sec"`
	EnqueueOK  int64   `json:"enqueue_ok"`
	DequeueOK  int64   `json:"dequeue_ok"`
	Errors     int64   `json:"errors"`
	Discarded  bool    `json:"discarded"`
}

type Summary struct {
	HarnessVersion string `json:"harness_version"`
	GitSHA         string `json:"git_sha"`
	Runner         string `json:"runner"`
	Status         string `json:"status"`
	Error          string `json:"error,omitempty"`

	Engine   string `json:"engine"`
	SyncMode string `json:"sync_mode"`
	Workload string `json:"workload"`

	Producers   int `json:"producers"`
	Workers     int `json:"workers"`
	SeedCount   int `json:"seed_count"`
	WarmupSec   int `json:"warmup_sec"`
	DurationSec int `json:"duration_sec"`

	SeedElapsedSec   float64 `json:"seed_elapsed_sec"`
	ActualElapsedSec float64 `json:"actual_elapsed_sec"`
	StopReason       string  `json:"stop_reason"`
	ShutdownBounded  bool    `json:"shutdown_bounded"`
	ShutdownWaitMs   float64 `json:"shutdown_wait_ms"`
	OpTimeouts       int64   `json:"op_timeouts"`
	GoroutinesAfter  int     `json:"goroutines_after"`

	EnqueueOK    int64   `json:"enqueue_ok"`
	EnqueueErr   int64   `json:"enqueue_err"`
	EnqueueRPS   float64 `json:"enqueue_rps"`
	EnqueueP50Ms float64 `json:"enqueue_p50_ms"`
	EnqueueP95Ms float64 `json:"enqueue_p95_ms"`
	EnqueueP99Ms float64 `json:"enqueue_p99_ms"`
	EnqueueMaxMs float64 `json:"enqueue_max_ms"`

	DequeueOK    int64   `json:"dequeue_ok"`
	DequeueErr   int64   `json:"dequeue_err"`
	DequeueEmpty int64   `json:"dequeue_empty"`
	DequeueRPS   float64 `json:"dequeue_rps"`
	DequeueP50Ms float64 `json:"dequeue_p50_ms"`
	DequeueP95Ms float64 `json:"dequeue_p95_ms"`
	DequeueP99Ms float64 `json:"dequeue_p99_ms"`
	DequeueMaxMs float64 `json:"dequeue_max_ms"`

	TotalOpsOK  int64   `json:"total_ops_ok"`
	TotalOpsErr int64   `json:"total_ops_err"`
	TotalRPS    float64 `json:"total_rps"`
	ParityOK    bool    `json:"parity_ok"`
	Timestamp   string  `json:"timestamp"`

	Parity    ParityReport    `json:"parity"`
	Reconcile *Reconcile      `json:"backlog_reconcile,omitempty"`
	Warmup    *WarmupDigest   `json:"warmup,omitempty"`
	Timeline  []TimelineEntry `json:"timeline"`
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() { os.Exit(realMain()) }

func realMain() int {
	engine := flag.String("engine", "redis", "redis or postgres")
	dsn := flag.String("dsn", "127.0.0.1:6379", "Redis addr or Postgres DSN")
	syncMode := flag.String("sync-mode", "everysec", "everysec|always for redis; on|off for postgres")
	workload := flag.String("workload", "steady", "steady|contention|backlog")
	mode := flag.String("mode", "bench", "bench|parity")
	producers := flag.Int("producers", 16, "concurrent producers")
	workers := flag.Int("workers", 16, "concurrent workers")
	seedCount := flag.Int("seed-count", 0, "pre-seed jobs for backlog")
	warmupSec := flag.Int("warmup-sec", 10, "warmup seconds (discarded)")
	durationSec := flag.Int("duration-sec", 20, "measured seconds")
	outJSON := flag.String("out-json", "", "output JSON path")

	initTimeoutSec := flag.Int("init-timeout-sec", 60, "bound for connecting to the engine (retried inside this bound)")
	parityTimeoutSec := flag.Int("parity-timeout-sec", 120, "bound for each parity check")
	resetTimeoutSec := flag.Int("reset-timeout-sec", 120, "bound for a queue reset")
	seedTimeoutSec := flag.Int("seed-timeout-sec", 600, "bound for seeding")
	opTimeoutSec := flag.Int("op-timeout-sec", 10, "bound for a single enqueue/dequeue operation")
	shutdownTimeoutSec := flag.Int("shutdown-timeout-sec", 20, "bound for workers to stop after a phase")
	emptyBackoffMs := flag.Int("empty-backoff-ms", 1, "sleep after an empty dequeue")
	consumerPrefix := flag.String("consumer-prefix", "qbench", "per-worker Redis consumer name prefix")
	gitSHA := flag.String("git-sha", "", "commit under test")
	runner := flag.String("runner", "", "runner label")
	flag.Parse()

	lg := &logger{}
	sum := Summary{
		HarnessVersion: harnessVersion,
		GitSHA:         *gitSHA,
		Runner:         *runner,
		Engine:         *engine,
		SyncMode:       *syncMode,
		Workload:       *workload,
		Producers:      *producers,
		Workers:        *workers,
		SeedCount:      *seedCount,
		WarmupSec:      *warmupSec,
		DurationSec:    *durationSec,
		Timestamp:      time.Now().UTC().Format(time.RFC3339),
	}

	// The report is written on every exit path, including a signal-triggered
	// one, so a killed run still leaves usable partial evidence behind.
	defer func() {
		if sum.Status == "" {
			if sum.TotalOpsErr > 0 {
				sum.Status = "ok_with_errors"
			} else {
				sum.Status = "ok"
			}
		}
		sum.Timeline = lg.Snapshot()
		data, err := json.MarshalIndent(sum, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal summary: %v\n", err)
			return
		}
		if *outJSON != "" {
			if err := os.WriteFile(*outJSON, data, 0o644); err != nil {
				fmt.Fprintf(os.Stderr, "write %s: %v\n", *outJSON, err)
			}
		}
		fmt.Println(string(data))
	}()

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	lg.Log("init", "harness=%s engine=%s sync=%s workload=%s sha=%s",
		harnessVersion, *engine, *syncMode, *workload, *gitSHA)

	be, err := NewBackend(rootCtx, *engine, *dsn, *syncMode, sec(*initTimeoutSec))
	if err != nil {
		sum.Status = "error"
		sum.Error = "backend init: " + err.Error()
		lg.Log("init", "FAILED: %v", err)
		return 1
	}
	defer be.Close()
	lg.Log("init", "connected to %s", be.Kind())

	// Parity runs before any measurement, on every invocation, so a run can
	// never publish numbers produced by a queue implementation that is broken
	// in a way the load generator would hide.
	parity := runParitySuite(rootCtx, be, *syncMode, *consumerPrefix, sec(*parityTimeoutSec))
	sum.Parity = parity
	lg.Log("parity", "suite %s in %.3fs", passWord(parity.Passed), parity.ElapsedSec)
	for _, c := range parity.Checks {
		lg.Log("parity", "[%s] %s :: %s", markWord(c.Passed), c.Name, c.Detail)
	}
	for _, n := range parity.Notes {
		lg.Log("parity", "note: %s", n)
	}
	if !parity.Passed {
		sum.ParityOK = false
		sum.Status = "parity_failed"
		sum.Error = "functional parity suite failed; refusing to measure"
		lg.Log("parity", "ABORT: %s", sum.Error)
		return 2
	}
	sum.ParityOK = true

	if *mode == "parity" {
		sum.Status = "ok"
		lg.Log("parity", "parity-only mode; no measurement performed")
		return 0
	}

	resetTimeout := sec(*resetTimeoutSec)
	doReset := func(label string) error {
		t0 := time.Now()
		err := withTimeout(rootCtx, resetTimeout, be.Reset)
		if err != nil {
			lg.Log(label, "reset FAILED after %.3fs: %v", time.Since(t0).Seconds(), err)
			return err
		}
		lg.Log(label, "reset complete in %.3fs", time.Since(t0).Seconds())
		return nil
	}

	if err := doReset("reset"); err != nil {
		sum.Status = "error"
		sum.Error = "reset: " + err.Error()
		return 1
	}

	// --- seeding ---------------------------------------------------------
	var seededReady int64
	if *seedCount > 0 {
		lg.Log("seed", "seeding %d jobs (bound %s)", *seedCount, sec(*seedTimeoutSec))
		t0 := time.Now()
		err := withTimeout(rootCtx, sec(*seedTimeoutSec), func(c context.Context) error {
			return be.SeedBatch(c, *seedCount)
		})
		sum.SeedElapsedSec = round3(time.Since(t0).Seconds())
		if err != nil {
			sum.Status = "error"
			sum.Error = "seed: " + err.Error()
			lg.Log("seed", "FAILED after %.3fs: %v", sum.SeedElapsedSec, err)
			return 1
		}
		d, derr := depthBounded(rootCtx, be, sec(*initTimeoutSec))
		if derr != nil {
			sum.Status = "error"
			sum.Error = "depth after seed: " + derr.Error()
			lg.Log("seed", "FAILED to read depth: %v", derr)
			return 1
		}
		seededReady = d.Ready
		lg.Log("seed", "complete in %.3fs; engine ready=%d retained=%d", sum.SeedElapsedSec, d.Ready, d.Retained)
		if d.Ready == 0 {
			sum.Status = "error"
			sum.Error = "seeding reported success but the engine has no ready jobs"
			lg.Log("seed", "ABORT: %s", sum.Error)
			return 1
		}
	}

	// --- warm-up (discarded) ---------------------------------------------
	if *warmupSec > 0 {
		wp, werr := runPhase(rootCtx, be, PhaseConfig{
			Label:             "warmup",
			Producers:         *producers,
			Workers:           *workers,
			Duration:          sec(*warmupSec),
			OpTimeout:         sec(*opTimeoutSec),
			ShutdownTimeout:   sec(*shutdownTimeoutSec),
			EmptyBackoff:      time.Duration(*emptyBackoffMs) * time.Millisecond,
			EmptyStreakFactor: 2,
			ConsumerPrefix:    *consumerPrefix + "-warmup",
			Logf:              lg.Log,
		})
		sum.Warmup = &WarmupDigest{
			ElapsedSec: wp.ElapsedSec,
			EnqueueOK:  wp.EnqueueOK,
			DequeueOK:  wp.DequeueOK,
			Errors:     wp.EnqueueErr + wp.DequeueErr,
			Discarded:  true,
		}
		if werr != nil {
			sum.Status = "error"
			sum.Error = "warmup: " + werr.Error()
			lg.Log("warmup", "FAILED: %v", werr)
			return 1
		}
		// The warm-up window must not colour the measurement.
		if err := doReset("reset"); err != nil {
			sum.Status = "error"
			sum.Error = "post-warmup reset: " + err.Error()
			return 1
		}
	}

	// --- measurement ------------------------------------------------------
	drainTarget := int64(0)
	if *workload == "backlog" {
		drainTarget = seededReady
		lg.Log("measure", "backlog drain target = %d jobs", drainTarget)
	}

	mp, merr := runPhase(rootCtx, be, PhaseConfig{
		Label:             "measure",
		Producers:         *producers,
		Workers:           *workers,
		Duration:          sec(*durationSec),
		OpTimeout:         sec(*opTimeoutSec),
		ShutdownTimeout:   sec(*shutdownTimeoutSec),
		EmptyBackoff:      time.Duration(*emptyBackoffMs) * time.Millisecond,
		EmptyStreakFactor: 8,
		ConsumerPrefix:    *consumerPrefix,
		StopWhenEmpty:     *workload == "backlog",
		DrainTarget:       drainTarget,
		Logf:              lg.Log,
	})

	sum.ActualElapsedSec = mp.ElapsedSec
	sum.StopReason = mp.StopReason
	sum.ShutdownBounded = mp.ShutdownOK
	sum.ShutdownWaitMs = mp.ShutdownWaitMs
	sum.OpTimeouts = mp.OpTimeouts
	sum.GoroutinesAfter = mp.Goroutines
	sum.EnqueueOK, sum.EnqueueErr = mp.EnqueueOK, mp.EnqueueErr
	sum.DequeueOK, sum.DequeueErr, sum.DequeueEmpty = mp.DequeueOK, mp.DequeueErr, mp.DequeueEmpty
	sum.TotalOpsOK = mp.EnqueueOK + mp.DequeueOK
	sum.TotalOpsErr = mp.EnqueueErr + mp.DequeueErr

	elSec := mp.ElapsedSec
	if elSec <= 0 {
		elSec = 1e-9
	}
	sort.Float64s(mp.EnqueueLat)
	sort.Float64s(mp.DequeueLat)
	sum.EnqueueRPS = round2(float64(mp.EnqueueOK) / elSec)
	sum.DequeueRPS = round2(float64(mp.DequeueOK) / elSec)
	sum.TotalRPS = round2(float64(sum.TotalOpsOK) / elSec)
	sum.EnqueueP50Ms = percentile(mp.EnqueueLat, 50)
	sum.EnqueueP95Ms = percentile(mp.EnqueueLat, 95)
	sum.EnqueueP99Ms = percentile(mp.EnqueueLat, 99)
	sum.DequeueP50Ms = percentile(mp.DequeueLat, 50)
	sum.DequeueP95Ms = percentile(mp.DequeueLat, 95)
	sum.DequeueP99Ms = percentile(mp.DequeueLat, 99)
	if n := len(mp.EnqueueLat); n > 0 {
		sum.EnqueueMaxMs = round3(mp.EnqueueLat[n-1])
	}
	if n := len(mp.DequeueLat); n > 0 {
		sum.DequeueMaxMs = round3(mp.DequeueLat[n-1])
	}

	if merr != nil {
		sum.Status = "error"
		sum.Error = merr.Error()
		lg.Log("measure", "FAILED: %v", merr)
	}

	// --- reconciliation ---------------------------------------------------
	d, derr := depthBounded(rootCtx, be, sec(*initTimeoutSec))
	if derr != nil {
		lg.Log("reconcile", "depth unavailable: %v", derr)
		if merr == nil {
			sum.Status = "error"
			sum.Error = "depth after measurement: " + derr.Error()
			return 1
		}
	} else {
		rec := &Reconcile{
			Workload:        *workload,
			SeedRequested:   int64(*seedCount),
			SeededReady:     seededReady,
			Processed:       mp.DequeueOK,
			EngineProcessed: d.Processed,
			EngineReadyLeft: d.Ready,
			EngineClaimed:   d.Claimed,
			EngineRetained:  d.Retained,
			Note:            d.Note,
		}
		rec.Drained = d.Ready == 0 && d.Claimed == 0
		if *workload == "backlog" {
			// Everything that was ready after seeding is either processed or
			// still outstanding; those two must add up exactly.
			rec.Reconciled = seededReady == rec.EngineProcessed+rec.EngineReadyLeft+rec.EngineClaimed &&
				rec.Processed == rec.EngineProcessed
		} else {
			// Steady/contention have no seed to reconcile against; report
			// agreement between the two independent process counts instead.
			rec.Reconciled = rec.Processed == rec.EngineProcessed
		}
		sum.Reconcile = rec
		lg.Log("reconcile",
			"workload=%s seeded=%d observed_processed=%d engine_processed=%d ready_left=%d claimed_left=%d retained=%d drained=%v reconciled=%v",
			*workload, seededReady, rec.Processed, rec.EngineProcessed, rec.EngineReadyLeft,
			rec.EngineClaimed, rec.EngineRetained, rec.Drained, rec.Reconciled)
		if *workload == "backlog" && !rec.Reconciled {
			lg.Log("reconcile", "WARNING: backlog counts do not reconcile")
			sum.Status = "error"
			sum.Error = "backlog reconciliation failed"
			return 1
		}
		if *workload == "backlog" && !rec.Drained {
			lg.Log("reconcile", "WARNING: backlog not fully drained within %ds", *durationSec)
		}
	}

	if merr != nil {
		return 1
	}
	lg.Log("done", "measurement complete: total_rps=%.2f deq_rps=%.2f elapsed=%.3fs errors=%d",
		sum.TotalRPS, sum.DequeueRPS, sum.ActualElapsedSec, sum.TotalOpsErr)
	return 0
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func sec(n int) time.Duration { return time.Duration(n) * time.Second }

func round2(f float64) float64 { return float64(int64(f*100+0.5)) / 100 }

func withTimeout(parent context.Context, d time.Duration, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(parent, d)
	defer cancel()
	return fn(ctx)
}

func depthBounded(parent context.Context, b QueueBackend, d time.Duration) (Depth, error) {
	var out Depth
	err := withTimeout(parent, d, func(ctx context.Context) error {
		var e error
		out, e = b.Depth(ctx)
		return e
	})
	return out, err
}

func passWord(ok bool) string {
	if ok {
		return "PASSED"
	}
	return "FAILED"
}

func markWord(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}
