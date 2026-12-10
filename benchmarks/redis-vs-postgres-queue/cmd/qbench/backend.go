package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// ---------------------------------------------------------------------------
// Common surface
// ---------------------------------------------------------------------------

// Depth is the engine's own server-side view of queue state. It exists so a run
// cannot be declared "finished" from the client side alone: the harness
// reconciles what it observed against what the engine believes.
type Depth struct {
	Ready     int64  `json:"ready"`
	Claimed   int64  `json:"claimed"`
	Processed int64  `json:"processed"`
	Retained  int64  `json:"retained"`
	Note      string `json:"note,omitempty"`
}

// QueueBackend is the surface used by both queue implementations.
//
// Consumer identity is passed per dequeue rather than fixed at construction:
// giving every worker the same consumer name collapses their pending-entry
// bookkeeping into one shared bucket and makes redelivery forensics
// meaningless. Each worker therefore gets its own identity.
type QueueBackend interface {
	Kind() string
	Reset(ctx context.Context) error
	Enqueue(ctx context.Context, payload string) error
	SeedBatch(ctx context.Context, count int) error
	DequeueAndAck(ctx context.Context, consumer string) (string, bool, error)
	Depth(ctx context.Context) (Depth, error)
	Close()
}

// NewBackend connects to the engine, retrying within initTimeout.
//
// A single connect attempt is not enough. The postgres image starts a
// temporary server on a Unix socket while it runs initdb, stops it, and only
// then starts the real server with TCP listening. A probe that succeeds
// against the temporary server therefore proves nothing, and a first-connect
// failure is expected rather than exceptional. Any backend that is not yet
// accepting connections is retried until the bound expires, so a slow container
// start produces a slower run instead of a failed cell.
func NewBackend(ctx context.Context, engine, dsn, syncMode string, initTimeout time.Duration) (QueueBackend, error) {
	deadline := time.Now().Add(initTimeout)
	backoff := 250 * time.Millisecond
	var lastErr error

	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		b, err := dialBackend(attemptCtx, engine, dsn, syncMode)
		cancel()
		if err == nil {
			return b, nil
		}
		lastErr = err

		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, fmt.Errorf("could not connect to %s after %d attempt(s) in %s: %w",
				engine, attempt, initTimeout, lastErr)
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return nil, lastErr
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}

func dialBackend(ctx context.Context, engine, dsn, syncMode string) (QueueBackend, error) {
	switch engine {
	case "redis":
		b := NewRedisBackend(dsn)
		if err := b.Ping(ctx); err != nil {
			b.Close()
			return nil, err
		}
		return b, nil
	case "postgres":
		return NewPostgresBackend(ctx, dsn, syncMode)
	default:
		return nil, fmt.Errorf("unknown engine %q", engine)
	}
}

// ---------------------------------------------------------------------------
// Redis Streams
// ---------------------------------------------------------------------------

type RedisBackend struct {
	client *redis.Client
	stream string
	group  string
}

func NewRedisBackend(addr string) *RedisBackend {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		PoolSize:     128,
		MinIdleConns: 32,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		MaxRetries:   2,
	})
	return &RedisBackend{client: rdb, stream: "bench:jobs", group: "bench:workers"}
}

func (r *RedisBackend) Kind() string { return "redis" }

func (r *RedisBackend) Ping(ctx context.Context) error { return r.client.Ping(ctx).Err() }

func (r *RedisBackend) Close() { _ = r.client.Close() }

// Reset drops all keys and recreates the consumer group at the stream start.
//
// The group is created at "0" rather than "$" on purpose: the backlog workload
// seeds entries *after* the reset, and a group anchored at "$" would treat
// every pre-seeded entry as already-delivered and never hand any of them out.
func (r *RedisBackend) Reset(ctx context.Context) error {
	if err := r.client.FlushDB(ctx).Err(); err != nil {
		return fmt.Errorf("flushdb: %w", err)
	}
	if err := r.client.XGroupCreateMkStream(ctx, r.stream, r.group, "0").Err(); err != nil {
		return fmt.Errorf("xgroup create: %w", err)
	}
	return nil
}

func (r *RedisBackend) Enqueue(ctx context.Context, payload string) error {
	return r.client.XAdd(ctx, &redis.XAddArgs{
		Stream: r.stream,
		Values: map[string]any{"payload": payload},
	}).Err()
}

// SeedBatch writes pre-seeded entries in pipelined batches. The context bounds
// the whole operation: a stalled server must not be able to hang seeding.
func (r *RedisBackend) SeedBatch(ctx context.Context, count int) error {
	const batchSize = 1000
	for i := 0; i < count; i += batchSize {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("seed cancelled after %d/%d: %w", i, count, err)
		}
		end := i + batchSize
		if end > count {
			end = count
		}
		pipe := r.client.Pipeline()
		for j := i; j < end; j++ {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: r.stream,
				Values: map[string]any{"payload": makePayload(j)},
			})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("seed pipeline %d..%d: %w", i, end, err)
		}
	}
	return nil
}

// DequeueAndAck performs XREADGROUP followed by XACK.
//
// Block MUST be -1, not 0.
//
// go-redis v9 emits the BLOCK argument only when Block >= 0
// (stream_commands.go:245, `if a.Block >= 0`). Block: 0 therefore emits
// `XREADGROUP ... BLOCK 0`, and Redis reads BLOCK 0 as "wait forever". On an
// empty stream that never returns, and because the same build also calls
// cmd.setReadTimeout(0) (stream_commands.go:260) the client installs no read
// deadline either, so nothing rescues the call. Block: -1 omits BLOCK, making
// the call non-blocking and returning redis.Nil immediately when no
// undelivered entry exists.
func (r *RedisBackend) DequeueAndAck(ctx context.Context, consumer string) (string, bool, error) {
	streams, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    r.group,
		Consumer: consumer,
		Streams:  []string{r.stream, ">"},
		Count:    1,
		Block:    -1,
		NoAck:    false,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", false, nil
		}
		return "", false, err
	}
	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return "", false, nil
	}
	msg := streams[0].Messages[0]
	payload, _ := msg.Values["payload"].(string)
	if err := r.client.XAck(ctx, r.stream, r.group, msg.ID).Err(); err != nil {
		return "", false, fmt.Errorf("xack %s: %w", msg.ID, err)
	}
	return payload, true, nil
}

func (r *RedisBackend) Depth(ctx context.Context) (Depth, error) {
	d := Depth{
		Note: "ready=group lag, claimed=PEL size, processed=entries_read-pending, " +
			"retained=XLEN; XACK clears the PEL but does not delete stream entries",
	}
	groups, err := r.client.XInfoGroups(ctx, r.stream).Result()
	switch {
	case err == nil:
		for _, g := range groups {
			if g.Name != r.group {
				continue
			}
			d.Ready = g.Lag
			if g.Lag < 0 {
				d.Ready = 0
			}
			d.Claimed = g.Pending
			if processed := g.EntriesRead - g.Pending; processed > 0 {
				d.Processed = processed
			}
		}
	case errors.Is(err, redis.Nil):
		// Stream or group not created yet: report zeroes.
	default:
		return d, fmt.Errorf("xinfo groups: %w", err)
	}
	if length, lerr := r.client.XLen(ctx, r.stream).Result(); lerr == nil {
		d.Retained = length
	}
	return d, nil
}

// --- Redis-only surface used by the parity suite ---------------------------

// readNoAck delivers one entry to a consumer without acknowledging it, leaving
// it in the pending entries list. Returns payload, entry ID, found, error.
func (r *RedisBackend) readNoAck(ctx context.Context, consumer string) (string, string, bool, error) {
	streams, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    r.group,
		Consumer: consumer,
		Streams:  []string{r.stream, ">"},
		Count:    1,
		Block:    -1,
		NoAck:    false,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", "", false, nil
		}
		return "", "", false, err
	}
	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return "", "", false, nil
	}
	msg := streams[0].Messages[0]
	payload, _ := msg.Values["payload"].(string)
	return payload, msg.ID, true, nil
}

func (r *RedisBackend) pendingCount(ctx context.Context) (int64, error) {
	p, err := r.client.XPending(ctx, r.stream, r.group).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, err
	}
	return p.Count, nil
}

func (r *RedisBackend) autoClaim(ctx context.Context, consumer string, minIdle time.Duration) (int, error) {
	res, _, err := r.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   r.stream,
		Group:    r.group,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    10,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, err
	}
	return len(res), nil
}

func (r *RedisBackend) ack(ctx context.Context, ids ...string) error {
	return r.client.XAck(ctx, r.stream, r.group, ids...).Err()
}

// ---------------------------------------------------------------------------
// PostgreSQL: FOR UPDATE SKIP LOCKED
// ---------------------------------------------------------------------------

type PostgresBackend struct {
	pool *pgxpool.Pool
}

func NewPostgresBackend(ctx context.Context, dsn, syncMode string) (*PostgresBackend, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 96
	cfg.MinConns = 8
	// synchronous_commit is a per-session setting, so it is applied on every
	// new pooled connection rather than once for the pool.
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		mode := "on"
		if syncMode == "off" {
			mode = "off"
		}
		_, err := conn.Exec(ctx, "SET synchronous_commit = "+mode)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &PostgresBackend{pool: pool}, nil
}

func (p *PostgresBackend) Kind() string { return "postgres" }

func (p *PostgresBackend) Close() { p.pool.Close() }

func (p *PostgresBackend) Reset(ctx context.Context) error {
	_, err := p.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS jobs (
			id BIGSERIAL PRIMARY KEY,
			status TEXT NOT NULL DEFAULT 'pending',
			payload TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		);
		CREATE INDEX IF NOT EXISTS idx_jobs_pending ON jobs (id) WHERE status = 'pending';
		TRUNCATE TABLE jobs RESTART IDENTITY;
	`)
	if err != nil {
		return fmt.Errorf("reset: %w", err)
	}
	return nil
}

func (p *PostgresBackend) Enqueue(ctx context.Context, payload string) error {
	_, err := p.pool.Exec(ctx, `INSERT INTO jobs (status, payload) VALUES ('pending', $1)`, payload)
	return err
}

func (p *PostgresBackend) SeedBatch(ctx context.Context, count int) error {
	const chunk = 10000
	for i := 0; i < count; i += chunk {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("seed cancelled after %d/%d: %w", i, count, err)
		}
		end := i + chunk
		if end > count {
			end = count
		}
		rows := make([][]any, 0, end-i)
		for j := i; j < end; j++ {
			rows = append(rows, []any{"pending", makePayload(j)})
		}
		if _, err := p.pool.CopyFrom(
			ctx,
			pgx.Identifier{"jobs"},
			[]string{"status", "payload"},
			pgx.CopyFromRows(rows),
		); err != nil {
			return fmt.Errorf("copyfrom %d..%d: %w", i, end, err)
		}
	}
	// Planner statistics matter for the partial index after a bulk load.
	_, err := p.pool.Exec(ctx, `ANALYZE jobs`)
	return err
}

// DequeueAndAck claims and completes a job in a single statement.
//
// This is the "optimistic completion" form of the SKIP LOCKED pattern: the row
// is marked done and the row lock is released when the implicit transaction
// commits. It is at-most-once without a lease column, because a worker that
// dies between the commit and finishing its work has no way to hand the job
// back. The Redis path, by contrast, leaves the entry in the pending entries
// list until XACK, which is at-least-once. See lab/report.md.
const pgDequeueSQL = `
WITH next_job AS (
	SELECT id
	FROM jobs
	WHERE status = 'pending'
	ORDER BY id
	LIMIT 1
	FOR UPDATE SKIP LOCKED
)
UPDATE jobs
SET status = 'done'
FROM next_job
WHERE jobs.id = next_job.id
RETURNING jobs.payload;
`

func (p *PostgresBackend) DequeueAndAck(ctx context.Context, _ string) (string, bool, error) {
	var payload string
	err := p.pool.QueryRow(ctx, pgDequeueSQL).Scan(&payload)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	return payload, true, nil
}

func (p *PostgresBackend) Depth(ctx context.Context) (Depth, error) {
	d := Depth{
		Note: "ready=pending rows, claimed=0 (single-statement claim has no lease), " +
			"processed=done rows, retained=all rows",
	}
	err := p.pool.QueryRow(ctx, `
		SELECT
			COALESCE(count(*) FILTER (WHERE status = 'pending'), 0),
			COALESCE(count(*) FILTER (WHERE status = 'done'), 0),
			COALESCE(count(*), 0)
		FROM jobs
	`).Scan(&d.Ready, &d.Processed, &d.Retained)
	if err != nil {
		return d, fmt.Errorf("depth: %w", err)
	}
	return d, nil
}

// ---------------------------------------------------------------------------

// makePayload returns a fixed-shape ~230 byte job body so both engines move
// comparable bytes per operation.
func makePayload(seq int) string {
	return fmt.Sprintf(`{"job_id":%d,"type":"email_receipt","priority":1,"pad":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`, seq)
}
