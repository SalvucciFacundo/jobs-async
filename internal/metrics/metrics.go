// Package metrics exposes low-cardinality Prometheus metrics for the async
// job processor: job status counters, worker utilization, processing
// throughput, and the standard Go and process collectors.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Status labels are bounded by construction to the job lifecycle statuses
// (pending/running/succeeded/failed/dlq). Never label by job ID, payload, or
// other unbounded values.
const labelStatus = "status"

// Metrics bundles the service's Prometheus collectors behind one registry.
type Metrics struct {
	registry *prometheus.Registry

	// JobsTotal counts jobs by lifecycle status.
	JobsTotal *prometheus.CounterVec
	// WorkersActive is the current number of running workers.
	WorkersActive prometheus.Gauge
	// JobsProcessingTotal counts processing attempts started.
	JobsProcessingTotal prometheus.Counter
}

// New creates a Metrics with a fresh registry and registers the app
// collectors plus the standard Go runtime and process collectors. The caller
// must not share the registry with another Metrics instance.
func New(registry *prometheus.Registry) *Metrics {
	m := &Metrics{
		registry: registry,
		JobsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "jobs_total",
				Help: "Total jobs by lifecycle status.",
			},
			[]string{labelStatus},
		),
		WorkersActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "workers_active",
			Help: "Current number of running workers.",
		}),
		JobsProcessingTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "jobs_processing_total",
			Help: "Total job processing attempts started.",
		}),
	}

	registry.MustRegister(
		m.JobsTotal,
		m.WorkersActive,
		m.JobsProcessingTotal,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	return m
}

// JobStatus increments the status counter for the given status.
func (m *Metrics) JobStatus(status string) {
	m.JobsTotal.WithLabelValues(status).Inc()
}

// JobProcessing increments the processing-attempt counter.
func (m *Metrics) JobProcessing() {
	m.JobsProcessingTotal.Inc()
}

// SetWorkersActive records the current number of running workers.
func (m *Metrics) SetWorkersActive(n float64) {
	m.WorkersActive.Set(n)
}

// Handler returns the Prometheus text exposition handler for /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
