package main

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"jobs-async/internal/config"
	"jobs-async/internal/queue"
	"jobs-async/internal/store"
)

func testConfig() config.Config {
	return config.Config{
		RedisURL:             "redis://127.0.0.1:6379",
		DatabaseURL:          "postgres://127.0.0.1/jobs",
		JobWorkers:           2,
		MaxRetries:           3,
		PublishGapThreshold:  5 * time.Second,
		JobTimeout:           30 * time.Second,
		XAutoclaimVisibility: 90 * time.Second,
		HTTPAddr:             "127.0.0.1:0",
	}
}

func testLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return logger, &buf
}

// TestRunStartsAndShutsDownWithFakes proves the wiring boots the scheduler,
// supervisor, and HTTP server against in-memory fakes and drains gracefully
// on cancellation, without touching real Redis or PostgreSQL.
func TestRunStartsAndShutsDownWithFakes(t *testing.T) {
	st := store.NewFake()
	q := queue.NewFake()
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}

	logger, logBuf := testLogger()
	cfg := testConfig()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ready := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- run(runCtx, logger, cfg, deps{store: st, queue: q}, func() { close(ready) })
	}()

	select {
	case <-ready:
	case err := <-errCh:
		t.Fatalf("run returned before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not become ready within 5s")
	}

	// Startup must log version and redacted config, never the connection URLs.
	if !strings.Contains(logBuf.String(), version) {
		t.Errorf("startup log missing version %q", version)
	}
	if strings.Contains(logBuf.String(), cfg.RedisURL) || strings.Contains(logBuf.String(), cfg.DatabaseURL) {
		t.Errorf("startup log leaked connection URLs")
	}

	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("run returned error after cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit within 5s of cancellation")
	}
}

// TestLoadFromEnv exercises the environment-based config path used by main:
// valid values parse and invalid workers are rejected.
func TestLoadFromEnv(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://localhost:6379")
	t.Setenv("DATABASE_URL", "postgres://localhost/jobs")
	t.Setenv("JOB_WORKERS", "8")
	t.Setenv("MAX_RETRIES", "2")
	t.Setenv("HTTP_ADDR", ":9091")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load() error: %v", err)
	}
	if cfg.JobWorkers != 8 || cfg.MaxRetries != 2 || cfg.HTTPAddr != ":9091" {
		t.Errorf("cfg = %+v, want workers=8 retries=2 addr=:9091", cfg)
	}

	t.Setenv("JOB_WORKERS", "999")
	if _, err := config.Load(); err == nil {
		t.Fatal("config.Load() with JOB_WORKERS=999 must fail")
	}
}
