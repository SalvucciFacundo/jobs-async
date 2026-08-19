package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"jobs-async/internal/jobs"
)

// Handler processes a claimed job. A non-nil error means the job failed and
// the worker decides between retry and DLQ based on the retry budget.
type Handler interface {
	Process(ctx context.Context, j *jobs.Job) error
}

const (
	// defaultMinDelay and defaultMaxDelay bound the simulated processing time.
	defaultMinDelay = 50 * time.Millisecond
	defaultMaxDelay = 200 * time.Millisecond
)

// DemoOptions configures the simulated processing duration.
type DemoOptions struct {
	// MinDelay is the shortest simulated processing time.
	MinDelay time.Duration
	// MaxDelay is the longest simulated processing time.
	MaxDelay time.Duration
}

// DemoHandler simulates job processing with a short sleep, succeeding unless
// the job requests failure via force_fail or a {"fail": true} payload. It
// honors context cancellation and returns context.Canceled when canceled.
type DemoHandler struct {
	logger   *slog.Logger
	minDelay time.Duration
	maxDelay time.Duration
}

var _ Handler = (*DemoHandler)(nil)

// NewDemoHandler returns a DemoHandler. Zero durations fall back to a
// 50-200ms simulated processing window.
func NewDemoHandler(logger *slog.Logger, opts DemoOptions) *DemoHandler {
	minDelay, maxDelay := opts.MinDelay, opts.MaxDelay
	if minDelay <= 0 {
		minDelay = defaultMinDelay
	}
	if maxDelay <= 0 {
		maxDelay = defaultMaxDelay
	}
	if maxDelay < minDelay {
		maxDelay = minDelay
	}
	return &DemoHandler{logger: logger, minDelay: minDelay, maxDelay: maxDelay}
}

// Process simulates a short processing run and reports success or failure.
func (h *DemoHandler) Process(ctx context.Context, j *jobs.Job) error {
	if shouldFail(j) {
		return errDemoFailure
	}
	select {
	case <-time.After(h.delay()):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// errDemoFailure is the failure reported for jobs that request failure.
var errDemoFailure = errors.New("demo processing failed")

// delay returns a random duration within the configured window.
func (h *DemoHandler) delay() time.Duration {
	span := h.maxDelay - h.minDelay
	return h.minDelay + time.Duration(rand.Int64N(int64(span)+1))
}

// shouldFail reports whether the job requests a simulated failure.
func shouldFail(j *jobs.Job) bool {
	if j.ForceFail {
		return true
	}
	var hint struct {
		Fail bool `json:"fail"`
	}
	if err := json.Unmarshal(j.Payload, &hint); err != nil {
		return false
	}
	return hint.Fail
}
