// Command jobs-async runs the async job processor: a PostgreSQL-backed job
// store, a Redis Streams + ZSET transport, a live-resize worker supervisor, a
// due-job scheduler, and the REST/SSE/metrics HTTP surface serving the
// embedded dashboard. SIGINT/SIGTERM trigger a graceful shutdown that drains
// the worker pool before closing the hub and the backing stores.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"

	"jobs-async/internal/config"
	"jobs-async/internal/httpapi"
	"jobs-async/internal/jobs"
	"jobs-async/internal/metrics"
	"jobs-async/internal/queue"
	"jobs-async/internal/scheduler"
	"jobs-async/internal/sse"
	"jobs-async/internal/store"
	"jobs-async/internal/web"
	"jobs-async/internal/worker"
)

// version is injected at build time via -ldflags "-X main.version=vX.Y.Z".
var version = "dev"

const (
	// schedulerInterval and schedulerBatchSize bound the ZSET promotion loop.
	schedulerInterval  = time.Second
	schedulerBatchSize = 100

	// reconciliationInterval bounds how often the publish-gap and stale-lease
	// loops scan the store for jobs that need recovery.
	reconciliationInterval = 10 * time.Second

	// connectTimeout bounds the initial PostgreSQL and Redis connectivity
	// checks.
	connectTimeout = 10 * time.Second
	// supervisorDrainWait bounds how long main waits for the worker pool to
	// drain after cancellation (the supervisor itself bounds at 30s).
	supervisorDrainWait = 35 * time.Second
	// serverShutdownTimeout bounds the HTTP graceful shutdown.
	serverShutdownTimeout = 10 * time.Second

	// readTimeout and idleTimeout bound the HTTP server. WriteTimeout stays 0:
	// a positive value would terminate long-lived SSE connections.
	readTimeout = 10 * time.Second
	idleTimeout = 60 * time.Second

	maxDBConns = 10
)

// deps carries the backing services run() wires together. Main builds real
// PostgreSQL and Redis implementations; tests inject the in-memory fakes.
type deps struct {
	store store.Store
	queue queue.Queue
}

func main() {
	logger := newLogger()
	cfg, err := config.Load()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	st, pool, err := openStore(cfg)
	if err != nil {
		logger.Error("postgres unavailable", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	q, err := openQueue(cfg)
	if err != nil {
		logger.Error("redis unavailable", "error", err)
		os.Exit(1)
	}
	defer q.Close()

	// Root context canceled by SIGINT/SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, cfg, deps{store: st, queue: q}, nil); err != nil {
		logger.Error("jobs-async exited with error", "error", err)
		os.Exit(1)
	}
}

// newLogger builds the JSON slog logger, with the level taken from LOG_LEVEL
// (debug|info|warn|error; default info).
func newLogger() *slog.Logger {
	level := slog.LevelInfo
	switch strings.ToLower(os.Getenv("LOG_LEVEL")) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}

// openStore builds the PostgreSQL store from a pgx pool and verifies
// connectivity within connectTimeout. The returned pool is the closer.
func openStore(cfg config.Config) (store.Store, *pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("parsing database url: %w", err)
	}
	poolCfg.MaxConns = maxDBConns

	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("creating postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("connecting to postgres: %w", err)
	}
	return store.NewPostgreSQL(stdlib.OpenDBFromPool(pool)), pool, nil
}

// openQueue builds the Redis transport and verifies connectivity within
// connectTimeout. The returned queue is the closer.
func openQueue(cfg config.Config) (*queue.Redis, error) {
	q, err := queue.NewRedisURL(cfg.RedisURL)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	if err := q.Ping(ctx); err != nil {
		q.Close()
		return nil, fmt.Errorf("connecting to redis: %w", err)
	}
	return q, nil
}

// run wires the scheduler, supervisor, SSE hub, and HTTP surface, then blocks
// until ctx is canceled or the server fails. On cancellation it drains the
// worker pool, closes the hub, and shuts down the HTTP server. onReady, when
// non-nil, is called once the server is listening with the bound address (test
// hook that lets callers learn the ephemeral port).
func run(ctx context.Context, logger *slog.Logger, cfg config.Config, d deps, onReady func(addr string)) error {
	// Create the consumer group before any worker starts so reads never race
	// group creation; a failure here is a clean startup error.
	if err := d.queue.EnsureGroup(ctx); err != nil {
		return fmt.Errorf("ensure stream group: %w", err)
	}

	reg := prometheus.NewRegistry()
	met := metrics.New(reg)

	hub := sse.NewHub(d.store, sse.Options{})
	defer hub.Close()

	// Broadcast every durable job transition to the SSE hub so the dashboard
	// updates in real time (not only via the snapshot replay on connect).
	onTransition := func(job *jobs.Job) {
		data, err := json.Marshal(job)
		if err != nil {
			logger.Error("marshal job for SSE event", "job_id", job.ID, "error", err)
			return
		}
		hub.Publish(sse.Event{Kind: "job", Data: string(data)})
	}

	supervisor := worker.NewSupervisor(
		d.store,
		d.queue,
		worker.NewDemoHandler(logger, worker.DemoOptions{}),
		logger,
		worker.SupervisorOptions{
			Worker: worker.Options{OnTransition: onTransition},
		},
	)
	go supervisor.Run(ctx)

	if _, _, err := supervisor.Resize(ctx, int32(cfg.JobWorkers)); err != nil {
		if ctx.Err() == nil {
			return fmt.Errorf("initial worker resize: %w", err)
		}
	}
	met.SetWorkersActive(float64(cfg.JobWorkers))

	sched := scheduler.New(d.queue, logger)
	go sched.Run(ctx, schedulerInterval, schedulerBatchSize)

	// Reconciliation loops: republish jobs stranded by the non-atomic
	// DB-commit → Redis-publish gap, and reset running jobs whose lease
	// (heartbeat) expired. These keep the system self-healing in production.
	go runReconciliation(ctx, logger, d.store, d.queue, cfg)

	api := httpapi.New(httpapi.Options{
		Store:             d.store,
		Queue:             d.queue,
		Hub:               hub,
		Metrics:           met,
		Logger:            logger,
		DefaultMaxRetries: &cfg.MaxRetries,
	})

	srv := &http.Server{
		Addr:         cfg.HTTPAddr,
		Handler:      combinedHandler(api.Handler(), web.Handler()),
		ReadTimeout:  readTimeout,
		WriteTimeout: 0, // required for SSE
		IdleTimeout:  idleTimeout,
	}

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	logger.Info("jobs-async started",
		"version", version,
		"http_addr", cfg.HTTPAddr,
		"workers", cfg.JobWorkers,
		"max_retries", cfg.MaxRetries,
		"publish_gap_threshold", cfg.PublishGapThreshold.String(),
		"job_timeout", cfg.JobTimeout.String(),
		"xautoclaim_visibility", cfg.XAutoclaimVisibility.String(),
	)
	if onReady != nil {
		onReady(ln.Addr().String())
	}

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	// Graceful shutdown: drain workers, then close the hub (which releases
	// SSE connections), then shut down the HTTP server.
	select {
	case <-supervisor.Done():
	case <-time.After(supervisorDrainWait):
		logger.Warn("supervisor drain exceeded", "wait", supervisorDrainWait.String())
	}
	hub.Close()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), serverShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http shutdown", "error", err)
	}

	logger.Info("jobs-async stopped")
	return nil
}

// combinedHandler routes API paths to the API handler and everything else to
// the embedded SPA.
func combinedHandler(api http.Handler, static http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isAPIPath(r.URL.Path) {
			api.ServeHTTP(w, r)
			return
		}
		static.ServeHTTP(w, r)
	})
}

// isAPIPath reports whether p belongs to the API surface rather than the SPA.
func isAPIPath(p string) bool {
	return p == "/jobs" || strings.HasPrefix(p, "/jobs/") ||
		strings.HasPrefix(p, "/api/") ||
		p == "/healthz" || p == "/metrics"
}

// runReconciliation periodically scans for jobs that need self-healing and
// repairs them:
//   - ReconcileUnpublished republishes pending jobs that were committed to
//     PostgreSQL but never reached the Redis stream (the publish-gap).
//   - ReconcileStaleRunning resets running jobs whose lease expired (crash or
//     abandoned worker) back to pending so they are retried.
//
// It runs until ctx is canceled.
func runReconciliation(ctx context.Context, logger *slog.Logger, st store.Store, q queue.Queue, cfg config.Config) {
	ticker := time.NewTicker(reconciliationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		// Publish-gap: republish jobs that were committed but never queued.
		ids, err := st.ReconcileUnpublished(ctx, cfg.PublishGapThreshold)
		if err != nil {
			if ctx.Err() == nil {
				logger.Error("publish-gap reconciliation failed", "error", err)
			}
			continue
		}
		for _, id := range ids {
			if err := q.Publish(ctx, id); err != nil {
				if ctx.Err() == nil {
					logger.Error("republish stranded job", "job_id", id, "error", err)
				}
				continue
			}
			logger.Info("republished stranded job", "job_id", id)
		}

		// Stale-lease: reset running jobs with an expired heartbeat to pending.
		ids, err = st.ReconcileStaleRunning(ctx, cfg.JobTimeout)
		if err != nil {
			if ctx.Err() == nil {
				logger.Error("stale-lease reconciliation failed", "error", err)
			}
			continue
		}
		for _, id := range ids {
			if err := q.Publish(ctx, id); err != nil {
				if ctx.Err() == nil {
					logger.Error("republish recovered job", "job_id", id, "error", err)
				}
				continue
			}
			logger.Info("recovered stale running job", "job_id", id)
		}
	}
}
