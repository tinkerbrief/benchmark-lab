package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// ParityCheck is one named, independently reported assertion.
type ParityCheck struct {
	Name      string  `json:"name"`
	Passed    bool    `json:"passed"`
	Detail    string  `json:"detail"`
	ElapsedMs float64 `json:"elapsed_ms"`
}

// ParityReport records whether the two engines are functionally equivalent as
// queues (each job dequeued once, acknowledged once, nothing lost) and lists
// the delivery-semantics differences that are real and not benchmark artefacts.
type ParityReport struct {
	Engine     string        `json:"engine"`
	SyncMode   string        `json:"sync_mode"`
	Passed     bool          `json:"passed"`
	ElapsedSec float64       `json:"elapsed_sec"`
	Checks     []ParityCheck `json:"checks"`
	Notes      []string      `json:"notes"`
}

type parityRunner struct {
	report   ParityReport
	started  time.Time
	opTime   time.Duration
	consumer string
}

func (p *parityRunner) check(parent context.Context, name string, fn func(ctx context.Context) (bool, string)) {
	cctx, cancel := context.WithTimeout(parent, p.opTime)
	defer cancel()
	t0 := time.Now()
	passed, detail := fn(cctx)
	p.report.Checks = append(p.report.Checks, ParityCheck{
		Name:      name,
		Passed:    passed,
		Detail:    detail,
		ElapsedMs: round3(float64(time.Since(t0).Microseconds()) / 1000.0),
	})
}

func runParitySuite(ctx context.Context, b QueueBackend, syncMode, consumerPrefix string, opTimeout time.Duration) ParityReport {
	r := &parityRunner{
		opTime:   opTimeout,
		consumer: consumerPrefix + "-parity",
		started:  time.Now(),
		report: ParityReport{
			Engine:   b.Kind(),
			SyncMode: syncMode,
		},
	}

	// 1. A reset must leave a genuinely empty queue.
	r.check(ctx, "reset_yields_empty_queue", func(ctx context.Context) (bool, string) {
		if err := b.Reset(ctx); err != nil {
			return false, "reset failed: " + err.Error()
		}
		d, err := b.Depth(ctx)
		if err != nil {
			return false, "depth failed: " + err.Error()
		}
		ok := d.Ready == 0 && d.Retained == 0
		return ok, fmt.Sprintf("ready=%d retained=%d", d.Ready, d.Retained)
	})

	// 2. THE regression check for the d90f5b6 hang.
	//
	// A dequeue against an empty queue must return promptly and report "empty".
	// With XREADGROUP BLOCK 0 and a context that carries no deadline this call
	// never returned at all (see evidence/failed-run-48536419367 and
	// evidence/repro-block-semantics). The bound here is deliberately far
	// looser than the observed sub-millisecond return so it tests "terminates",
	// not "is fast".
	r.check(ctx, "empty_dequeue_is_non_blocking", func(ctx context.Context) (bool, string) {
		t0 := time.Now()
		_, ok, err := b.DequeueAndAck(ctx, r.consumer)
		el := time.Since(t0)
		if err != nil {
			return false, fmt.Sprintf("errored after %.1fms: %v", ms(el), err)
		}
		if ok {
			return false, fmt.Sprintf("dequeued a job from an empty queue after %.1fms", ms(el))
		}
		bound := 2000 * time.Millisecond
		if r.opTime < bound {
			bound = r.opTime
		}
		if el > bound {
			return false, fmt.Sprintf("returned empty but took %.1fms (bound %v)", ms(el), bound)
		}
		return true, fmt.Sprintf("returned empty in %.1fms (bound %v)", ms(el), bound)
	})

	// 3. Payload integrity across the wire.
	r.check(ctx, "roundtrip_payload_matches", func(ctx context.Context) (bool, string) {
		if err := b.Reset(ctx); err != nil {
			return false, "reset failed: " + err.Error()
		}
		want := `{"parity":"roundtrip"}`
		if err := b.Enqueue(ctx, want); err != nil {
			return false, "enqueue failed: " + err.Error()
		}
		got, ok, err := b.DequeueAndAck(ctx, r.consumer)
		if err != nil {
			return false, "dequeue failed: " + err.Error()
		}
		if !ok {
			return false, "queue reported empty after one enqueue"
		}
		if got != want {
			return false, fmt.Sprintf("payload mismatch: got %q want %q", got, want)
		}
		return true, "payload byte-identical after enqueue/dequeue/ack"
	})

	// 4. Acknowledgement must be final: no redelivery of a completed job.
	r.check(ctx, "acked_job_is_not_redelivered", func(ctx context.Context) (bool, string) {
		got, ok, err := b.DequeueAndAck(ctx, r.consumer)
		if err != nil {
			return false, "dequeue failed: " + err.Error()
		}
		if ok {
			return false, fmt.Sprintf("redelivered %q after it was acked", got)
		}
		d, derr := b.Depth(ctx)
		if derr != nil {
			return false, "depth failed: " + derr.Error()
		}
		if d.Claimed != 0 {
			return false, fmt.Sprintf("still %d claimed entries after ack", d.Claimed)
		}
		return true, fmt.Sprintf("no redelivery; claimed=%d", d.Claimed)
	})

	// 5. Bulk no-loss / no-duplicate test.
	const bulk = 200
	r.check(ctx, "bulk_no_loss_no_duplicates", func(ctx context.Context) (bool, string) {
		if err := b.Reset(ctx); err != nil {
			return false, "reset failed: " + err.Error()
		}
		want := make(map[string]bool, bulk)
		for i := 0; i < bulk; i++ {
			p := fmt.Sprintf(`{"parity":"bulk","n":%d}`, i)
			want[p] = true
			if err := b.Enqueue(ctx, p); err != nil {
				return false, fmt.Sprintf("enqueue %d failed: %v", i, err)
			}
		}
		seen := make(map[string]int, bulk)
		empty := 0
		for i := 0; i < bulk*3+50; i++ {
			got, ok, err := b.DequeueAndAck(ctx, r.consumer)
			if err != nil {
				return false, fmt.Sprintf("dequeue %d failed: %v", i, err)
			}
			if !ok {
				empty++
				if empty > 3 {
					break
				}
				continue
			}
			empty = 0
			seen[got]++
		}
		dupes := 0
		for _, n := range seen {
			if n > 1 {
				dupes++
			}
		}
		lost := 0
		for p := range want {
			if seen[p] == 0 {
				lost++
			}
		}
		extra := 0
		for p := range seen {
			if !want[p] {
				extra++
			}
		}
		d, derr := b.Depth(ctx)
		detail := fmt.Sprintf("enqueued=%d dequeued=%d distinct=%d lost=%d duplicated=%d unexpected=%d",
			bulk, len(seen), len(seen), lost, dupes, extra)
		if derr == nil {
			detail += fmt.Sprintf(" engine_processed=%d engine_ready=%d", d.Processed, d.Ready)
		}
		if lost != 0 || dupes != 0 || extra != 0 || len(seen) != bulk {
			return false, detail
		}
		return true, detail
	})

	// 6. Client-side and server-side counts must agree.
	r.check(ctx, "depth_reconciles_with_observed", func(ctx context.Context) (bool, string) {
		d, err := b.Depth(ctx)
		if err != nil {
			return false, "depth failed: " + err.Error()
		}
		ok := d.Ready == 0 && d.Claimed == 0 && d.Processed == bulk
		return ok, fmt.Sprintf("engine processed=%d ready=%d claimed=%d (expected processed=%d ready=0 claimed=0)",
			d.Processed, d.Ready, d.Claimed, bulk)
	})

	// Engine-specific observations.
	if rb, ok := b.(*RedisBackend); ok {
		// 7. An unacknowledged entry stays in the PEL and is recoverable, which
		// is what makes the Redis path at-least-once.
		r.check(ctx, "unacked_entry_is_recoverable_via_xautoclaim", func(ctx context.Context) (bool, string) {
			if err := b.Reset(ctx); err != nil {
				return false, "reset failed: " + err.Error()
			}
			if err := b.Enqueue(ctx, `{"parity":"pel"}`); err != nil {
				return false, "enqueue failed: " + err.Error()
			}
			_, id, found, err := rb.readNoAck(ctx, consumerPrefix+"-a")
			if err != nil || !found {
				return false, fmt.Sprintf("read without ack failed: found=%v err=%v", found, err)
			}
			pend, err := rb.pendingCount(ctx)
			if err != nil {
				return false, "xpending failed: " + err.Error()
			}
			if pend != 1 {
				return false, fmt.Sprintf("expected 1 pending entry before ack, got %d", pend)
			}
			claimed, err := rb.autoClaim(ctx, consumerPrefix+"-b", 0)
			if err != nil {
				return false, "xautoclaim failed: " + err.Error()
			}
			if claimed != 1 {
				// XAUTOCLAIM can return an entry with an empty field list in
				// some cases; JUSTID counts the reclaimed IDs directly.
				ids, _, jerr := rb.client.XAutoClaimJustID(ctx, &redis.XAutoClaimArgs{
					Stream:   rb.stream,
					Group:    rb.group,
					Consumer: consumerPrefix + "-b",
					Start:    "0-0",
					Count:    10,
				}).Result()
				if jerr == nil && len(ids) > 0 {
					claimed = len(ids)
				}
			}
			if err := rb.ack(ctx, id); err != nil {
				return false, "xack failed: " + err.Error()
			}
			after, err := rb.pendingCount(ctx)
			if err != nil {
				return false, "xpending after ack failed: " + err.Error()
			}
			ok := claimed == 1 && after == 0
			return ok, fmt.Sprintf("pending before ack=%d, xautoclaim delivered=%d, pending after ack=%d", pend, claimed, after)
		})

		// 8. XACK empties the PEL but leaves the entry in the stream, so a
		// Streams queue grows unless it is trimmed or deleted.
		r.check(ctx, "xack_does_not_reclaim_stream_memory", func(ctx context.Context) (bool, string) {
			d, err := b.Depth(ctx)
			if err != nil {
				return false, "depth failed: " + err.Error()
			}
			// Check 5 acked `bulk` entries in a previous reset generation, so
			// measure inside a fresh generation instead.
			if err := b.Reset(ctx); err != nil {
				return false, "reset failed: " + err.Error()
			}
			for i := 0; i < 50; i++ {
				if err := b.Enqueue(ctx, fmt.Sprintf(`{"parity":"trim","n":%d}`, i)); err != nil {
					return false, "enqueue failed: " + err.Error()
				}
			}
			for i := 0; i < 50; i++ {
				if _, ok, err := b.DequeueAndAck(ctx, r.consumer); err != nil || !ok {
					return false, fmt.Sprintf("drain stopped at %d (ok=%v err=%v)", i, ok, err)
				}
			}
			d, err = b.Depth(ctx)
			if err != nil {
				return false, "depth failed: " + err.Error()
			}
			ok := d.Claimed == 0 && d.Retained == 50
			return ok, fmt.Sprintf("after acking 50 entries: pel=%d retained_entries=%d (XACK does not delete entries)", d.Claimed, d.Retained)
		})

		r.report.Notes = append(r.report.Notes,
			"Redis Streams with XREADGROUP + XACK is at-least-once: an entry stays in the consumer pending entries list until XACK and can be reclaimed with XAUTOCLAIM after a worker dies.",
			"XACK clears the pending entries list but does not remove the entry from the stream; reclaiming memory needs XDEL or XTRIM.",
		)
	} else {
		r.report.Notes = append(r.report.Notes,
			"PostgreSQL FOR UPDATE SKIP LOCKED with UPDATE ... SET status='done' in the same statement is at-most-once: the row lock is released at commit, and a worker that dies after committing has no lease to hand the job back.",
			"Exactly-once semantics on PostgreSQL require holding the claim transaction open for the length of the work, or adding a lease column (locked_at/locked_by) plus a visibility timeout.",
		)
	}

	for _, c := range r.report.Checks {
		if !c.Passed {
			r.report.Passed = false
			r.report.ElapsedSec = round3(time.Since(r.started).Seconds())
			return r.report
		}
	}
	r.report.Passed = true
	r.report.ElapsedSec = round3(time.Since(r.started).Seconds())
	return r.report
}

func (r ParityReport) Summary() string {
	var b strings.Builder
	for _, c := range r.Checks {
		mark := "PASS"
		if !c.Passed {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "  [%s] %-48s %s\n", mark, c.Name, c.Detail)
	}
	return b.String()
}
