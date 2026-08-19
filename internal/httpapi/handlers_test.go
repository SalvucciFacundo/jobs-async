package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"jobs-async/internal/jobs"
	"jobs-async/internal/metrics"
	"jobs-async/internal/queue"
	"jobs-async/internal/sse"
	"jobs-async/internal/store"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newServer(t *testing.T, st store.Store, q queue.Queue, hub *sse.Hub, m *metrics.Metrics) *Server {
	t.Helper()
	return New(Options{Store: st, Queue: q, Hub: hub, Metrics: m, Logger: discardLogger()})
}

func newTestMetrics(t *testing.T) *metrics.Metrics {
	t.Helper()
	return metrics.New(prometheus.NewRegistry())
}

func doJSON(t *testing.T, s *Server, method, path, body string, hdr map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func decodeJob(t *testing.T, rec *httptest.ResponseRecorder) *jobs.Job {
	t.Helper()
	var j jobs.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &j); err != nil {
		t.Fatalf("decode job: %v\nbody: %s", err, rec.Body.String())
	}
	return &j
}

func mustCreate(t *testing.T, st store.Store, ctx context.Context) *jobs.Job {
	t.Helper()
	j := &jobs.Job{ID: uuid.New(), Status: jobs.Pending, MaxRetries: 5, Payload: []byte(`{"type":"seed"}`)}
	got, created, err := st.CreateJob(ctx, j)
	if err != nil || !created {
		t.Fatalf("seed create: created=%v err=%v", created, err)
	}
	return got
}

// failQueue is a queue.Queue whose Ping always fails, for health tests.
type failQueue struct {
	queue.Queue
}

func (failQueue) Ping(context.Context) error { return errors.New("queue down") }

func TestCreateJobSuccess(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	s := newServer(t, st, q, nil, nil)

	rec := doJSON(t, s, http.MethodPost, "/jobs", `{"type":"email","payload":{"to":"a@b.c"}}`, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201\nbody: %s", rec.Code, rec.Body.String())
	}
	job := decodeJob(t, rec)
	if job.ID == uuid.Nil {
		t.Error("job id is nil")
	}
	if job.Status != jobs.Pending {
		t.Errorf("status = %s, want pending", job.Status)
	}
	if job.MaxRetries != 5 {
		t.Errorf("max_retries = %d, want 5", job.MaxRetries)
	}

	var payload map[string]any
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		t.Fatalf("payload not JSON: %v", err)
	}
	if payload["type"] != "email" {
		t.Errorf("payload.type = %v, want email", payload["type"])
	}
	if payload["to"] != "a@b.c" {
		t.Errorf("payload.to = %v, want a@b.c", payload["to"])
	}

	// The create flow must publish to the queue and mark the job published.
	got, err := st.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.PublishedAt == nil {
		t.Error("published_at is nil; publish/mark chain did not run")
	}
}

func TestCreateJobIdempotent(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	s := newServer(t, st, q, nil, nil)

	body := `{"type":"email","payload":{"to":"a@b.c"},"idempotency_key":"k1"}`
	rec1 := doJSON(t, s, http.MethodPost, "/jobs", body, nil)
	rec2 := doJSON(t, s, http.MethodPost, "/jobs", body, nil)

	if rec1.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", rec1.Code)
	}
	if rec2.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200 (idempotent)", rec2.Code)
	}
	j1 := decodeJob(t, rec1)
	j2 := decodeJob(t, rec2)
	if j1.ID != j2.ID {
		t.Errorf("idempotent ids differ: %s vs %s", j1.ID, j2.ID)
	}
	if got := st.Len(); got != 1 {
		t.Errorf("store has %d jobs, want 1", got)
	}
}

func TestCreateJobValidation(t *testing.T) {
	st := store.NewFake()
	q := queue.NewFake()
	s := newServer(t, st, q, nil, nil)

	tests := []struct {
		name string
		body string
	}{
		{"empty body", ""},
		{"missing type", `{"payload":{"a":1}}`},
		{"empty type", `{"type":"","payload":{"a":1}}`},
		{"missing payload", `{"type":"x"}`},
		{"payload not an object", `{"type":"x","payload":[1,2]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := doJSON(t, s, http.MethodPost, "/jobs", tt.body, nil)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			var e struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
				t.Fatalf("error body not JSON: %v", err)
			}
			if e.Error == "" {
				t.Error("error message empty")
			}
		})
	}
}

func TestCreateJobPublishFailure(t *testing.T) {
	st := store.NewFake()
	q := queue.NewFake() // EnsureGroup NOT called, so Publish errors
	s := newServer(t, st, q, nil, nil)

	rec := doJSON(t, s, http.MethodPost, "/jobs", `{"type":"x","payload":{"a":1}}`, nil)
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500; body=%s", rec.Code, rec.Body.String())
	}
	var e struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
		t.Fatalf("error body not JSON: %v", err)
	}
	if e.Error == "" {
		t.Error("error message empty")
	}
}

func TestGetJob(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	s := newServer(t, st, q, nil, nil)

	job := mustCreate(t, st, ctx)

	rec := doJSON(t, s, http.MethodGet, "/jobs/"+job.ID.String(), "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	got := decodeJob(t, rec)
	if got.ID != job.ID {
		t.Errorf("id = %s, want %s", got.ID, job.ID)
	}

	rec = doJSON(t, s, http.MethodGet, "/jobs/"+uuid.NewString(), "", nil)
	if rec.Code != http.StatusNotFound {
		t.Errorf("missing status = %d, want 404", rec.Code)
	}

	rec = doJSON(t, s, http.MethodGet, "/jobs/not-a-uuid", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("bad id status = %d, want 400", rec.Code)
	}
}

func TestListJobsFilter(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	s := newServer(t, st, q, nil, nil)

	mustCreate(t, st, ctx) // pending
	r := mustCreate(t, st, ctx)
	suc := mustCreate(t, st, ctx)
	if ok, err := st.Transition(ctx, r.ID, jobs.Pending, jobs.Running, store.TransitionMeta{}); err != nil || !ok {
		t.Fatalf("to running: ok=%v err=%v", ok, err)
	}
	if ok, err := st.Transition(ctx, suc.ID, jobs.Pending, jobs.Succeeded, store.TransitionMeta{}); err != nil || !ok {
		t.Fatalf("to succeeded: ok=%v err=%v", ok, err)
	}

	rec := doJSON(t, s, http.MethodGet, "/jobs?status=succeeded", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var got []*jobs.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != suc.ID {
		t.Errorf("succeeded list has %d jobs, want only %s", len(got), suc.ID)
	}

	rec = doJSON(t, s, http.MethodGet, "/jobs?status=bogus", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("invalid status = %d, want 400", rec.Code)
	}

	rec = doJSON(t, s, http.MethodGet, "/jobs", "", nil)
	var all []*jobs.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Errorf("unfiltered list has %d jobs, want 3", len(all))
	}
}

func TestListJobsEmptyReturnsArray(t *testing.T) {
	st := store.NewFake()
	q := queue.NewFake()
	s := newServer(t, st, q, nil, nil)

	rec := doJSON(t, s, http.MethodGet, "/jobs", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if body := strings.TrimSpace(rec.Body.String()); body != "[]" {
		t.Errorf("body = %q, want []", body)
	}
}

func TestFailJob(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	s := newServer(t, st, q, nil, nil)

	job := mustCreate(t, st, ctx)
	rec := doJSON(t, s, http.MethodPost, "/jobs/"+job.ID.String()+"/fail", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	got := decodeJob(t, rec)
	if !got.ForceFail {
		t.Error("force_fail not set on the job")
	}

	// A pending job must be re-enqueued so the forced failure is processed.
	fromStore, err := st.Get(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if fromStore.PublishedAt == nil {
		t.Error("pending job not re-enqueued after force fail")
	}

	rec = doJSON(t, s, http.MethodPost, "/jobs/"+uuid.NewString()+"/fail", "", nil)
	if rec.Code != http.StatusNotFound {
		t.Errorf("missing job = %d, want 404", rec.Code)
	}

	rec = doJSON(t, s, http.MethodPost, "/jobs/not-a-uuid/fail", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("bad id = %d, want 400", rec.Code)
	}
}

func TestFailJobTerminalConflict(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	s := newServer(t, st, q, nil, nil)

	job := mustCreate(t, st, ctx)
	if ok, err := st.Transition(ctx, job.ID, jobs.Pending, jobs.Succeeded, store.TransitionMeta{}); err != nil || !ok {
		t.Fatalf("to succeeded: ok=%v err=%v", ok, err)
	}

	rec := doJSON(t, s, http.MethodPost, "/jobs/"+job.ID.String()+"/fail", "", nil)
	if rec.Code != http.StatusConflict {
		t.Errorf("terminal fail = %d, want 409; body=%s", rec.Code, rec.Body.String())
	}
}

func TestHealthzHealthy(t *testing.T) {
	st := store.NewFake()
	q := queue.NewFake()
	s := newServer(t, st, q, nil, nil)

	rec := doJSON(t, s, http.MethodGet, "/healthz", "", nil)
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}

func TestHealthzUnhealthy(t *testing.T) {
	st := store.NewFake()
	q := &failQueue{Queue: queue.NewFake()}
	s := newServer(t, st, q, nil, nil)

	rec := doJSON(t, s, http.MethodGet, "/healthz", "", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
	var e struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
		t.Fatal(err)
	}
	if e.Error == "" {
		t.Error("error message empty")
	}
}

func TestMetricsServed(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	m := newTestMetrics(t)
	s := newServer(t, st, q, nil, m)

	doJSON(t, s, http.MethodPost, "/jobs", `{"type":"email","payload":{"a":1}}`, nil)

	rec := doJSON(t, s, http.MethodGet, "/metrics", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := testutil.ToFloat64(m.JobsTotal.WithLabelValues("pending")); got != 1 {
		t.Errorf("pending counter = %v, want 1", got)
	}
}

func TestRequestIDHeader(t *testing.T) {
	st := store.NewFake()
	q := queue.NewFake()
	s := newServer(t, st, q, nil, nil)

	rec := doJSON(t, s, http.MethodGet, "/healthz", "", nil)
	if id := rec.Header().Get("X-Request-ID"); id == "" {
		t.Error("X-Request-ID header not set")
	}
}

// waitForEvent scans SSE lines until it finds an event of the given kind whose
// data line contains wantSubstr.
func waitForEvent(t *testing.T, sc *bufio.Scanner, kind, wantSubstr string) bool {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for sc.Scan() {
		if sc.Text() == "event: "+kind {
			if !sc.Scan() {
				return false
			}
			if strings.Contains(sc.Text(), wantSubstr) {
				return true
			}
		}
		select {
		case <-deadline:
			return false
		default:
		}
	}
	return false
}

func TestSSEStreamDeliversReplayAndLive(t *testing.T) {
	ctx := context.Background()
	st := store.NewFake()
	q := queue.NewFake()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}

	seed := &jobs.Job{ID: uuid.New(), Status: jobs.Pending, MaxRetries: 5, Payload: []byte(`{"type":"seed"}`)}
	if _, created, err := st.CreateJob(ctx, seed); err != nil || !created {
		t.Fatalf("seed create: created=%v err=%v", created, err)
	}

	hub := sse.NewHub(st, sse.Options{})
	s := newServer(t, st, q, hub, nil)

	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, ts.URL+"/api/jobs/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content-type = %q, want text/event-stream", ct)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	// The initial snapshot replay must deliver the seeded job.
	if !waitForEvent(t, scanner, "snapshot", seed.ID.String()) {
		t.Fatal("no snapshot replay event for seeded job")
	}

	// A live job status change must be fanned out to the connected client.
	seed.Status = jobs.Running
	data, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	hub.Publish(sse.Event{Kind: "job", Data: string(data)})

	if !waitForEvent(t, scanner, "job", seed.ID.String()) {
		t.Fatal("no live job event")
	}

	cancel()
}
