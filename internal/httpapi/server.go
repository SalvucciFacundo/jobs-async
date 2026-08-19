// Package httpapi exposes the HTTP surface: the jobs REST API, the live SSE
// stream, health, and Prometheus metrics.
package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"time"

	"jobs-async/internal/metrics"
	"jobs-async/internal/queue"
	"jobs-async/internal/sse"
	"jobs-async/internal/store"
)

const (
	// defaultMaxRetries is the retry budget for jobs created through the API
	// when Options.DefaultMaxRetries is nil.
	defaultMaxRetries = 5

	// ssePingInterval keeps idle SSE connections alive.
	ssePingInterval = 15 * time.Second
	// readHeaderTimeout bounds header parsing time.
	readHeaderTimeout = 10 * time.Second
	// idleTimeout bounds keep-alive connections between requests.
	idleTimeout = 60 * time.Second
)

// Options wires the server to its dependencies. Store and Queue are required;
// Hub, Metrics, and Logger are optional.
type Options struct {
	Store store.Store
	Queue queue.Queue
	Hub   *sse.Hub
	// Metrics exposes the /metrics endpoint; when nil the route is skipped.
	Metrics *metrics.Metrics
	Logger  *slog.Logger
	// DefaultMaxRetries is the retry budget for new jobs; nil falls back to 5.
	DefaultMaxRetries *int
}

// Server owns the HTTP handler and its dependencies.
type Server struct {
	store             store.Store
	queue             queue.Queue
	hub               *sse.Hub
	metrics           *metrics.Metrics
	logger            *slog.Logger
	defaultMaxRetries int

	handler http.Handler
}

// New creates the server and its HTTP handler.
func New(opts Options) *Server {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	maxRetries := defaultMaxRetries
	if opts.DefaultMaxRetries != nil {
		maxRetries = *opts.DefaultMaxRetries
	}
	s := &Server{
		store:             opts.Store,
		queue:             opts.Queue,
		hub:               opts.Hub,
		metrics:           opts.Metrics,
		logger:            logger,
		defaultMaxRetries: maxRetries,
	}
	s.handler = s.withRequestLog(s.routes())
	return s
}

// Handler returns the configured HTTP handler.
func (s *Server) Handler() http.Handler { return s.handler }

// HTTPServer returns the http.Server for this handler. WriteTimeout is
// intentionally 0: a positive value would terminate long-lived SSE streams
// mid-connection (the same bug the P2 pipeline hit).
func (s *Server) HTTPServer() *http.Server {
	return &http.Server{
		Handler:           s.handler,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		WriteTimeout:      0, // required for SSE
	}
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", s.handleCreateJob)
	mux.HandleFunc("GET /jobs/{id}", s.handleGetJob)
	mux.HandleFunc("GET /jobs", s.handleListJobs)
	mux.HandleFunc("POST /jobs/{id}/fail", s.handleFailJob)
	mux.HandleFunc("GET /api/jobs/stream", s.handleSSE)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	if s.metrics != nil {
		mux.Handle("GET /metrics", s.metrics.Handler())
	}
	return mux
}

// requestIDKey is the unexported context key for the per-request ID.
type requestIDKey struct{}

// statusRecorder captures the response status while passing through writes and
// flushes (so SSE works through the middleware).
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// withRequestLog injects a request ID, mirrors it in the X-Request-ID header,
// and logs one structured line per request.
func (s *Server) withRequestLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := randHex(8)
		w.Header().Set("X-Request-ID", id)
		ctx := context.WithValue(r.Context(), requestIDKey{}, id)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r.WithContext(ctx))
		s.logger.Info("request",
			"request_id", id,
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func randHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		panic(err) // crypto/rand failure is unrecoverable
	}
	return hex.EncodeToString(buf)
}
