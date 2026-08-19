package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/queue"
)

// recordingQueue wraps the fake to record every PromoteDue batch argument.
type recordingQueue struct {
	*queue.Fake
	mu      sync.Mutex
	batches []int
}

func (r *recordingQueue) PromoteDue(ctx context.Context, now time.Time, batch int) ([]uuid.UUID, error) {
	r.mu.Lock()
	r.batches = append(r.batches, batch)
	r.mu.Unlock()
	return r.Fake.PromoteDue(ctx, now, batch)
}

func (r *recordingQueue) recordedBatches() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]int, len(r.batches))
	copy(out, r.batches)
	return out
}

func newScheduler(t *testing.T) (*Scheduler, *recordingQueue) {
	t.Helper()
	q := queue.NewFake()
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	rq := &recordingQueue{Fake: q}
	s := New(rq, slog.New(slog.DiscardHandler))
	return s, rq
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met within", timeout)
}

func TestRunPromotesDueJobs(t *testing.T) {
	s, rq := newScheduler(t)
	ctx := context.Background()
	jobID := uuid.New()
	if err := rq.ScheduleRetry(ctx, jobID, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("ScheduleRetry error: %v", err)
	}

	rctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(rctx, 5*time.Millisecond, 10)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitFor(t, 2*time.Second, func() bool { return rq.ScheduledCount() == 0 })

	entries, err := rq.ReadGroup(context.Background(), "checker", 10, time.Millisecond)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 1 || entries[0].JobID != jobID {
		t.Fatalf("ready entries = %v, want [%v]", entries, jobID)
	}
}

func TestRunPromotesInBoundedBatches(t *testing.T) {
	s, rq := newScheduler(t)
	ctx := context.Background()
	const total = 5
	for i := 0; i < total; i++ {
		if err := rq.ScheduleRetry(ctx, uuid.New(), time.Now().Add(-time.Second)); err != nil {
			t.Fatalf("ScheduleRetry %d error: %v", i, err)
		}
	}

	rctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(rctx, 5*time.Millisecond, 2)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitFor(t, 2*time.Second, func() bool { return rq.ScheduledCount() == 0 })

	for _, batch := range rq.recordedBatches() {
		if batch != 2 {
			t.Errorf("promote batch = %d, want 2 (bounded)", batch)
		}
	}
}

func TestRunStopsOnCancellation(t *testing.T) {
	s, rq := newScheduler(t)
	rctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(rctx, 5*time.Millisecond, 10)
	}()

	waitFor(t, 2*time.Second, func() bool { return len(rq.recordedBatches()) > 0 })
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

func TestRunRejectsInvalidInterval(t *testing.T) {
	s, _ := newScheduler(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.Run(ctx, 0, 10)
}

func TestRunRejectsInvalidBatchSize(t *testing.T) {
	s, _ := newScheduler(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.Run(ctx, time.Millisecond, 0)
}
