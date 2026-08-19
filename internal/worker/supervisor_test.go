package worker

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"jobs-async/internal/jobs"
	"jobs-async/internal/queue"
	"jobs-async/internal/store"
)

func testSupervisorOptions() SupervisorOptions {
	return SupervisorOptions{
		NamePrefix:       "test",
		RecoveryInterval: 20 * time.Millisecond,
		ShutdownTimeout:  time.Second,
		Worker: Options{
			BatchSize:     10,
			BlockDuration: 50 * time.Millisecond,
			ClaimMinIdle:  time.Millisecond,
		},
	}
}

func newSupervisorFixture(t *testing.T, h Handler) (*store.Fake, *queue.Fake, *Supervisor) {
	t.Helper()
	st := store.NewFake()
	q := queue.NewFake()
	s := NewSupervisor(st, q, h, slog.New(slog.DiscardHandler), testSupervisorOptions())
	return st, q, s
}

func runSupervisor(t *testing.T, s *Supervisor) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	go s.Run(ctx)
	t.Cleanup(func() {
		cancel()
		select {
		case <-s.Done():
		case <-time.After(2 * time.Second):
			t.Error("supervisor did not drain within cleanup timeout")
		}
	})
	return cancel
}

func TestSupervisorScaleUp(t *testing.T) {
	st, q, s := newSupervisorFixture(t, newTestHandler(t))
	_ = st
	_ = q
	runSupervisor(t, s)

	desired, active, err := s.Resize(context.Background(), 3)
	if err != nil {
		t.Fatalf("Resize(3) error: %v", err)
	}
	if desired != 3 || active != 3 {
		t.Errorf("after scale up: desired=%d active=%d, want 3/3", desired, active)
	}
	if names := s.WorkerNames(); len(names) != 3 {
		t.Errorf("active workers = %v, want 3", names)
	}
}

func TestSupervisorScaleDown(t *testing.T) {
	_, _, s := newSupervisorFixture(t, newTestHandler(t))
	runSupervisor(t, s)

	if _, _, err := s.Resize(context.Background(), 4); err != nil {
		t.Fatalf("Resize(4) error: %v", err)
	}
	desired, active, err := s.Resize(context.Background(), 1)
	if err != nil {
		t.Fatalf("Resize(1) error: %v", err)
	}
	if desired != 1 || active != 1 {
		t.Errorf("after scale down: desired=%d active=%d, want 1/1", desired, active)
	}
	if names := s.WorkerNames(); len(names) != 1 {
		t.Errorf("active workers = %v, want 1", names)
	}
}

func TestSupervisorRejectsInvalidTarget(t *testing.T) {
	_, _, s := newSupervisorFixture(t, newTestHandler(t))
	runSupervisor(t, s)

	for _, target := range []int32{0, 65, -1} {
		if _, _, err := s.Resize(context.Background(), target); err == nil {
			t.Errorf("Resize(%d) expected an error, got nil", target)
		}
	}
}

func TestSupervisorWorkersProcessJobs(t *testing.T) {
	st, q, s := newSupervisorFixture(t, newTestHandler(t))
	runSupervisor(t, s)
	if _, _, err := s.Resize(context.Background(), 3); err != nil {
		t.Fatalf("Resize error: %v", err)
	}

	job := createPending(t, st, `{"kind":"demo"}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}

	waitFor(t, 2*time.Second, func() bool {
		got, err := st.Get(context.Background(), job.ID)
		return err == nil && got.Status == jobs.Succeeded
	})
}

func TestSupervisorGracefulDrain(t *testing.T) {
	st, q, s := newSupervisorFixture(t, newTestHandler(t))
	cancel := runSupervisor(t, s)
	if _, _, err := s.Resize(context.Background(), 2); err != nil {
		t.Fatalf("Resize error: %v", err)
	}

	job := createPending(t, st, `{"kind":"demo"}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		got, err := st.Get(context.Background(), job.ID)
		return err == nil && got.Status == jobs.Succeeded
	})

	cancel()
	select {
	case <-s.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not drain on shutdown")
	}
	if got := s.Active(); got != 0 {
		t.Errorf("active workers after drain = %d, want 0", got)
	}
}

func TestSupervisorShutdownCancelsInFlight(t *testing.T) {
	st, q := store.NewFake(), queue.NewFake()
	handler := newBlockingHandler()
	s := NewSupervisor(st, q, handler, slog.New(slog.DiscardHandler), testSupervisorOptions())
	cancel := runSupervisor(t, s)
	if _, _, err := s.Resize(context.Background(), 1); err != nil {
		t.Fatalf("Resize error: %v", err)
	}

	job := createPending(t, st, `{}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	select {
	case <-handler.started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start processing the job")
	}

	cancel()
	select {
	case <-s.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not drain while a job was in flight")
	}

	got, err := st.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.Status != jobs.Running {
		t.Errorf("status = %q, want running (in-flight job not finalized)", got.Status)
	}
	if got.Error != nil {
		t.Errorf("error = %v, want nil (cancellation is not a failure)", *got.Error)
	}
	// The in-flight entry must NOT be acked; it stays for recovery.
	entries, err := q.ReadGroup(context.Background(), "verifier", 10, time.Millisecond)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("expected no acked residual check; verifier saw %d entries", len(entries))
	}
}

func TestSupervisorPeriodicRecovery(t *testing.T) {
	st, q := store.NewFake(), queue.NewFake()
	s := NewSupervisor(st, q, newTestHandler(t), slog.New(slog.DiscardHandler), testSupervisorOptions())
	runSupervisor(t, s)
	// EnsureGroup is idempotent; the test publishes before Run's own setup may
	// have reached it.
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}

	job := createPending(t, st, `{"kind":"demo"}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	// A dead consumer owns the entry and never acks.
	if _, err := q.ReadGroup(context.Background(), "dead-consumer", 10, time.Millisecond); err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}

	// No workers are resized; only the supervisor's periodic XAUTOCLAIM runs.
	waitFor(t, 2*time.Second, func() bool {
		got, err := st.Get(context.Background(), job.ID)
		return err == nil && got.Status == jobs.Succeeded
	})

	entries, err := q.ReadGroup(context.Background(), "verifier", 10, time.Millisecond)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("recovered entry must be acked, got %d residual entries", len(entries))
	}
}
