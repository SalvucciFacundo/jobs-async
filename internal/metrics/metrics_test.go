package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func newTestMetrics(t *testing.T) *Metrics {
	t.Helper()
	return New(prometheus.NewRegistry())
}

func TestJobStatusCounter(t *testing.T) {
	m := newTestMetrics(t)

	m.JobStatus("pending")
	m.JobStatus("pending")
	m.JobStatus("running")
	m.JobStatus("succeeded")
	m.JobStatus("failed")
	m.JobStatus("dlq")

	if got := testutil.ToFloat64(m.JobsTotal.WithLabelValues("pending")); got != 2 {
		t.Errorf("pending = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.JobsTotal.WithLabelValues("running")); got != 1 {
		t.Errorf("running = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.JobsTotal.WithLabelValues("succeeded")); got != 1 {
		t.Errorf("succeeded = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.JobsTotal.WithLabelValues("failed")); got != 1 {
		t.Errorf("failed = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.JobsTotal.WithLabelValues("dlq")); got != 1 {
		t.Errorf("dlq = %v, want 1", got)
	}
}

func TestWorkersActiveGauge(t *testing.T) {
	m := newTestMetrics(t)

	m.SetWorkersActive(4)
	if got := testutil.ToFloat64(m.WorkersActive); got != 4 {
		t.Errorf("workers_active = %v, want 4", got)
	}

	m.SetWorkersActive(2)
	if got := testutil.ToFloat64(m.WorkersActive); got != 2 {
		t.Errorf("workers_active = %v, want 2", got)
	}
}

func TestJobProcessingCounter(t *testing.T) {
	m := newTestMetrics(t)

	m.JobProcessing()
	m.JobProcessing()

	if got := testutil.ToFloat64(m.JobsProcessingTotal); got != 2 {
		t.Errorf("jobs_processing_total = %v, want 2", got)
	}
}

func TestHandlerServesPrometheusText(t *testing.T) {
	m := newTestMetrics(t)
	m.JobStatus("dlq")
	m.JobProcessing()
	m.SetWorkersActive(4)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("handler status = %d, want %d", rec.Code, http.StatusOK)
	}
	body, err := io.ReadAll(rec.Result().Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	text := string(body)
	for _, want := range []string{
		"jobs_total",
		"workers_active",
		"jobs_processing_total",
		// Standard collectors must be registered alongside the app metrics.
		"go_goroutines",
		"process_cpu_seconds_total",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics output missing %q\n%s", want, text)
		}
	}
}
