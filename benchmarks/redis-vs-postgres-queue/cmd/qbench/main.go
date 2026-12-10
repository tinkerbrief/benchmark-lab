package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type Summary struct {
	Engine           string  `json:"engine"`
	SyncMode         string  `json:"sync_mode"`
	Workload         string  `json:"workload"`
	Producers        int     `json:"producers"`
	Workers          int     `json:"workers"`
	SeedCount        int     `json:"seed_count"`
	SeedElapsedSec   float64 `json:"seed_elapsed_sec"`
	WarmupSec        int     `json:"warmup_sec"`
	DurationSec      int     `json:"duration_sec"`
	ActualElapsedSec float64 `json:"actual_elapsed_sec"`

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
}

type QueueBackend interface {
	Reset(ctx context.Context) error
	Enqueue(ctx context.Context, payload string) error
	SeedBatch(ctx context.Context, count int) error
	DequeueAndAck(ctx context.Context) (string, bool, error)
	Close()
}

// --- Redis Streams Backend ---

type RedisBackend struct {
	client *redis.Client
	stream string
	group  string
}

func NewRedisBackend(addr string) *RedisBackend {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		PoolSize:     64,
		MinIdleConns: 16,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	})
	return &RedisBackend{
		client: rdb,
		stream: "bench:jobs",
		group:  "bench:workers",
	}
}

func (r *RedisBackend) Reset(ctx context.Context) error {
	if err := r.client.FlushDB(ctx).Err(); err != nil {
		return err
	}
	return r.client.XGroupCreateMkStream(ctx, r.stream, r.group, "0").Err()
}

func (r *RedisBackend) Enqueue(ctx context.Context, payload string) error {
	return r.client.XAdd(ctx, &redis.XAddArgs{
		Stream: r.stream,
		Values: map[string]any{"payload": payload},
	}).Err()
}

func (r *RedisBackend) SeedBatch(ctx context.Context, count int) error {
	const batchSize = 1000
	for i := 0; i < count; i += batchSize {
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
			return err
		}
	}
	return nil
}

func (r *RedisBackend) DequeueAndAck(ctx context.Context) (string, bool, error) {
	streams, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    r.group,
		Consumer: "worker",
		Streams:  []string{r.stream, ">"},
		Count:    1,
		Block:    0,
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
		return "", false, err
	}
	return payload, true, nil
}

func (r *RedisBackend) Close() {
	_ = r.client.Close()
}

// --- PostgreSQL SKIP LOCKED Backend ---

type PostgresBackend struct {
	pool *pgxpool.Pool
}

func NewPostgresBackend(ctx context.Context, dsn string, syncMode string) (*PostgresBackend, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 64
	cfg.MinConns = 16
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if syncMode == "off" {
			_, err := conn.Exec(ctx, "SET synchronous_commit = off")
			return err
		}
		_, err := conn.Exec(ctx, "SET synchronous_commit = on")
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
	return err
}

func (p *PostgresBackend) Enqueue(ctx context.Context, payload string) error {
	_, err := p.pool.Exec(ctx, `INSERT INTO jobs (status, payload) VALUES ('pending', $1)`, payload)
	return err
}

func (p *PostgresBackend) SeedBatch(ctx context.Context, count int) error {
	rows := make([][]any, 0, count)
	for i := 0; i < count; i++ {
		rows = append(rows, []any{"pending", makePayload(i)})
	}
	_, err := p.pool.CopyFrom(
		ctx,
		pgx.Identifier{"jobs"},
		[]string{"status", "payload"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		return err
	}
	_, err = p.pool.Exec(ctx, `ANALYZE jobs`)
	return err
}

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

func (p *PostgresBackend) DequeueAndAck(ctx context.Context) (string, bool, error) {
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

func (p *PostgresBackend) Close() {
	p.pool.Close()
}

func makePayload(seq int) string {
	return fmt.Sprintf(`{"job_id":%d,"type":"email_receipt","priority":1,"pad":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`, seq)
}

func verifyParity(ctx context.Context, b QueueBackend) error {
	if err := b.Reset(ctx); err != nil {
		return fmt.Errorf("reset failed: %w", err)
	}
	testPayload := `{"parity":"check-1"}`
	if err := b.Enqueue(ctx, testPayload); err != nil {
		return fmt.Errorf("parity enqueue failed: %w", err)
	}
	got, ok, err := b.DequeueAndAck(ctx)
	if err != nil || !ok || got != testPayload {
		return fmt.Errorf("parity dequeue mismatch: ok=%v got=%q err=%v", ok, got, err)
	}
	_, ok2, err2 := b.DequeueAndAck(ctx)
	if err2 != nil || ok2 {
		return fmt.Errorf("parity empty-check failed: ok=%v err=%v", ok2, err2)
	}
	return b.Reset(ctx)
}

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
	return math.Round(sorted[idx]*1000) / 1000
}

func runPhase(ctx context.Context, b QueueBackend, producers, workers int, dur time.Duration, stopWhenEmpty bool) (
	enqOK, enqErr int64, enqLat []float64,
	deqOK, deqErr, deqEmpty int64, deqLat []float64,
	elapsed time.Duration,
) {
	phaseCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	var wg sync.WaitGroup
	var muEnq, muDeq sync.Mutex
	var seqCounter atomic.Int64
	var emptyStreak atomic.Int64

	start := time.Now()

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localLat := make([]float64, 0, 4096)
			for {
				if phaseCtx.Err() != nil {
					break
				}
				id := int(seqCounter.Add(1))
				t0 := time.Now()
				err := b.Enqueue(phaseCtx, makePayload(id))
				ms := float64(time.Since(t0).Microseconds()) / 1000.0
				if err != nil {
					if phaseCtx.Err() != nil {
						break
					}
					atomic.AddInt64(&enqErr, 1)
				} else {
					atomic.AddInt64(&enqOK, 1)
					localLat = append(localLat, ms)
				}
			}
			muEnq.Lock()
			enqLat = append(enqLat, localLat...)
			muEnq.Unlock()
		}()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localLat := make([]float64, 0, 4096)
			for {
				if phaseCtx.Err() != nil {
					break
				}
				t0 := time.Now()
				_, ok, err := b.DequeueAndAck(phaseCtx)
				ms := float64(time.Since(t0).Microseconds()) / 1000.0
				if err != nil {
					if phaseCtx.Err() != nil {
						break
					}
					atomic.AddInt64(&deqErr, 1)
					continue
				}
				if !ok {
					atomic.AddInt64(&deqEmpty, 1)
					if stopWhenEmpty {
						if emptyStreak.Add(1) >= int64(workers*2) {
							cancel()
							break
						}
					}
					time.Sleep(1 * time.Millisecond)
					continue
				}
				emptyStreak.Store(0)
				atomic.AddInt64(&deqOK, 1)
				localLat = append(localLat, ms)
			}
			muDeq.Lock()
			deqLat = append(deqLat, localLat...)
			muDeq.Unlock()
		}()
	}

	wg.Wait()
	elapsed = time.Since(start)
	return
}

func main() {
	engine := flag.String("engine", "redis", "redis or postgres")
	dsn := flag.String("dsn", "127.0.0.1:6379", "Redis addr or Postgres DSN")
	syncMode := flag.String("sync-mode", "everysec", "everysec|always for redis; on|off for postgres")
	workload := flag.String("workload", "steady", "steady|contention|backlog")
	producers := flag.Int("producers", 16, "concurrent producers")
	workers := flag.Int("workers", 16, "concurrent workers")
	seedCount := flag.Int("seed-count", 0, "pre-seed jobs for backlog")
	warmupSec := flag.Int("warmup-sec", 10, "warmup seconds")
	durationSec := flag.Int("duration-sec", 20, "measured seconds")
	outJSON := flag.String("out-json", "", "output JSON path")
	flag.Parse()

	ctx := context.Background()
	var backend QueueBackend
	var err error

	switch *engine {
	case "redis":
		backend = NewRedisBackend(*dsn)
	case "postgres":
		backend, err = NewPostgresBackend(ctx, *dsn, *syncMode)
		if err != nil {
			log.Fatalf("postgres init: %v", err)
		}
	default:
		log.Fatalf("unknown engine: %s", *engine)
	}
	defer backend.Close()

	if err := verifyParity(ctx, backend); err != nil {
		log.Fatalf("parity check failed: %v", err)
	}

	var seedElapsed float64
	if *seedCount > 0 {
		t0 := time.Now()
		if err := backend.SeedBatch(ctx, *seedCount); err != nil {
			log.Fatalf("seed failed: %v", err)
		}
		seedElapsed = time.Since(t0).Seconds()
	}

	if *warmupSec > 0 {
		runPhase(ctx, backend, *producers, *workers, time.Duration(*warmupSec)*time.Second, false)
		if err := backend.Reset(ctx); err != nil {
			log.Fatalf("post-warmup reset failed: %v", err)
		}
	}

	stopWhenEmpty := *workload == "backlog"
	enqOK, enqErr, enqLat, deqOK, deqErr, deqEmpty, deqLat, elapsed := runPhase(
		ctx, backend, *producers, *workers, time.Duration(*durationSec)*time.Second, stopWhenEmpty,
	)

	sort.Float64s(enqLat)
	sort.Float64s(deqLat)
	elSec := elapsed.Seconds()

	var enqMax, deqMax float64
	if len(enqLat) > 0 {
		enqMax = math.Round(enqLat[len(enqLat)-1]*1000) / 1000
	}
	if len(deqLat) > 0 {
		deqMax = math.Round(deqLat[len(deqLat)-1]*1000) / 1000
	}

	summary := Summary{
		Engine:           *engine,
		SyncMode:         *syncMode,
		Workload:         *workload,
		Producers:        *producers,
		Workers:          *workers,
		SeedCount:        *seedCount,
		SeedElapsedSec:   math.Round(seedElapsed*1000) / 1000,
		WarmupSec:        *warmupSec,
		DurationSec:      *durationSec,
		ActualElapsedSec: math.Round(elSec*1000) / 1000,
		EnqueueOK:        enqOK,
		EnqueueErr:       enqErr,
		EnqueueRPS:       math.Round((float64(enqOK)/elSec)*100) / 100,
		EnqueueP50Ms:     percentile(enqLat, 50),
		EnqueueP95Ms:     percentile(enqLat, 95),
		EnqueueP99Ms:     percentile(enqLat, 99),
		EnqueueMaxMs:     enqMax,
		DequeueOK:        deqOK,
		DequeueErr:       deqErr,
		DequeueEmpty:     deqEmpty,
		DequeueRPS:       math.Round((float64(deqOK)/elSec)*100) / 100,
		DequeueP50Ms:     percentile(deqLat, 50),
		DequeueP95Ms:     percentile(deqLat, 95),
		DequeueP99Ms:     percentile(deqLat, 99),
		DequeueMaxMs:     deqMax,
		TotalOpsOK:       enqOK + deqOK,
		TotalOpsErr:      enqErr + deqErr,
		TotalRPS:         math.Round((float64(enqOK+deqOK)/elSec)*100) / 100,
		ParityOK:         true,
		Timestamp:        time.Now().UTC().Format(time.RFC3339),
	}

	data, _ := json.MarshalIndent(summary, "", "  ")
	fmt.Println(string(data))
	if *outJSON != "" {
		if err := os.WriteFile(*outJSON, data, 0644); err != nil {
			log.Fatalf("write json: %v", err)
		}
	}
	if summary.TotalOpsErr > 0 {
		log.Fatalf("errors observed: enq=%d deq=%d", enqErr, deqErr)
	}
}
