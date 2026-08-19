package main

import (
	"bufio"
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
		errCh <- run(runCtx, logger, cfg, deps{store: st, queue: q}, func(_ string) { close(ready) })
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

// TestIsAPIPath verifies the SPA/API routing split.
func TestIsAPIPath(t *testing.T) {
	api := []string{"/jobs", "/jobs/abc", "/api/jobs/stream", "/healthz", "/metrics"}
	spa := []string{"/", "/dashboard", "/jobs-extra", "/jobsx"}
	for _, p := range api {
		if !isAPIPath(p) {
			t.Errorf("isAPIPath(%q) = false, want true", p)
		}
	}
	for _, p := range spa {
		if isAPIPath(p) {
			t.Errorf("isAPIPath(%q) = true, want false", p)
		}
	}
}

// TestCombinedHandlerRoutesAPIPaths verifies the combined handler sends API
// paths to the API handler and everything else to the SPA.
func TestCombinedHandlerRoutesAPIPaths(t *testing.T) {
	var apiHits, spaHits int
	api := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { apiHits++ })
	static := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { spaHits++ })
	h := combinedHandler(api, static)

	for _, p := range []string{"/healthz", "/metrics", "/jobs", "/api/jobs/stream"} {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	if apiHits != 4 {
		t.Errorf("api handler hits = %d, want 4", apiHits)
	}
	if spaHits != 0 {
		t.Errorf("spa handler hits = %d, want 0", spaHits)
	}

	req := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)
	if spaHits != 1 {
		t.Errorf("spa handler hits = %d, want 1", spaHits)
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

// TestSSELiveEventWiring proves the full wiring that the earlier verify flagged
// as missing: a durable job transition (processed by the worker through the
// supervisor) is broadcast to the SSE hub, so a connected dashboard client
// receives a live "job" event — not only the snapshot replay on connect.
func TestSSELiveEventWiring(t *testing.T) {
	st := store.NewFake()
	q := queue.NewFake()
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}

	logger, _ := testLogger()
	cfg := testConfig()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- run(runCtx, logger, cfg, deps{store: st, queue: q}, func(addr string) { addrCh <- addr })
	}()

	var baseURL string
	select {
	case baseURL = <-addrCh:
	case err := <-errCh:
		t.Fatalf("run failed before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not become ready within 5s")
	}

	// Open an SSE client first so it is subscribed before the job transitions.
	ssURL := "http://" + baseURL + "/api/jobs/stream"
	req, err := http.NewRequest(http.MethodGet, ssURL, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE connect: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}

	// Enqueue a job via the API; the fake worker processes it to succeeded.
	createBody := `{"type":"demo","payload":{"kind":"wiring-test"}}`
	presp, err := http.Post("http://"+baseURL+"/jobs", "application/json", strings.NewReader(createBody))
	if err != nil {
		t.Fatalf("POST /jobs: %v", err)
	}
	presp.Body.Close()
	if presp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /jobs status = %d, want 201", presp.StatusCode)
	}

	// Read SSE frames until we observe a live "job" event (kind job) for the
	// processed job. The snapshot replay happens on connect and may be seen
	// first; we specifically wait for an event: job line.
	reader := bufio.NewReader(resp.Body)
	deadline := time.After(5 * time.Second)
	seenLive := false
	for !seenLive {
		select {
		case <-deadline:
			t.Fatal("timed out waiting for a live SSE 'job' event")
		default:
		}
		line, rerr := reader.ReadString('\n')
		if rerr != nil {
			t.Fatalf("read SSE frame: %v", rerr)
		}
		if strings.HasPrefix(line, "event: job") {
			// Consume the following data: line to complete the frame.
			_, _ = reader.ReadString('\n')
			seenLive = true
		}
	}
}
