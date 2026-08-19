package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
)

func newTestJob(t *testing.T, key string) *jobs.Job {
	t.Helper()
	j := &jobs.Job{
		ID:         uuid.New(),
		Status:     jobs.Pending,
		Attempts:   0,
		MaxRetries: 5,
		Payload:    []byte(`{"kind":"demo"}`),
	}
	if key != "" {
		k := key
		j.IdempotencyKey = &k
	}
	return j
}

func TestCreateJobNew(t *testing.T) {
	s := NewFake()
	j := newTestJob(t, "k1")
	got, created, err := s.CreateJob(context.Background(), j)
	if err != nil {
		t.Fatalf("CreateJob error: %v", err)
	}
	if !created {
		t.Fatal("expected created=true")
	}
	if got == nil || got.ID != j.ID {
		t.Fatal("expected returned job to match created job")
	}
}

func TestCreateJobDuplicateKeyReturnsExisting(t *testing.T) {
	s := NewFake()
	ctx := context.Background()

	orig := newTestJob(t, "k1")
	first, created, err := s.CreateJob(ctx, orig)
	if err != nil || !created {
		t.Fatalf("first create: created=%v err=%v", created, err)
	}

	// A second POST with the same key returns the existing job, not a new one.
	dup := newTestJob(t, "k1")
	second, created, err := s.CreateJob(ctx, dup)
	if err != nil {
		t.Fatalf("duplicate create error: %v", err)
	}
	if created {
		t.Fatal("duplicate key must not create a new job")
	}
	if second.ID != first.ID {
		t.Fatalf("duplicate key returned job %v, want existing %v", second.ID, first.ID)
	}
	if got := s.Len(); got != 1 {
		t.Fatalf("store length = %d, want 1 (no insert on duplicate)", got)
	}
}

func TestCreateJobNoKeyEachDistinct(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	s.CreateJob(ctx, newTestJob(t, ""))
	s.CreateJob(ctx, newTestJob(t, ""))
	if got := s.Len(); got != 2 {
		t.Fatalf("store length = %d, want 2", got)
	}
}

func TestGetNotFound(t *testing.T) {
	s := NewFake()
	_, err := s.Get(context.Background(), uuid.New())
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get error = %v, want ErrNotFound", err)
	}
}

func TestGetFound(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	j := newTestJob(t, "")
	created, _, _ := s.CreateJob(ctx, j)
	got, err := s.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.ID != created.ID {
		t.Fatalf("Get returned id %v, want %v", got.ID, created.ID)
	}
}

func TestClaimPendingSuccess(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	j := newTestJob(t, "")
	created, _, _ := s.CreateJob(ctx, j)

	ok, err := s.Claim(ctx, created.ID, "worker-1")
	if err != nil {
		t.Fatalf("Claim error: %v", err)
	}
	if !ok {
		t.Fatal("expected claim to succeed")
	}
	got, _ := s.Get(ctx, created.ID)
	if got.Status != jobs.Running {
		t.Errorf("status = %q, want running", got.Status)
	}
	if got.Attempts != 1 {
		t.Errorf("attempts = %d, want 1", got.Attempts)
	}
	if got.WorkerName == nil || *got.WorkerName != "worker-1" {
		t.Errorf("worker_name = %v, want worker-1", got.WorkerName)
	}
	if got.StartedAt == nil || got.LastHeartbeatAt == nil {
		t.Error("started_at and last_heartbeat_at must be set on claim")
	}
}

func TestClaimAlreadyRunningRejected(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	s.Claim(ctx, created.ID, "worker-1")

	ok, err := s.Claim(ctx, created.ID, "worker-2")
	if err != nil {
		t.Fatalf("Claim error: %v", err)
	}
	if ok {
		t.Fatal("second claim on a running job must be rejected")
	}
}

func TestClaimWhenAttemptsExhaustedRejected(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	j := newTestJob(t, "")
	j.MaxRetries = 2
	created, _, _ := s.CreateJob(ctx, j)
	s.Claim(ctx, created.ID, "w1") // attempts 1
	s.Claim(ctx, created.ID, "w1") // attempts 2 == maxRetries
	ok, err := s.Claim(ctx, created.ID, "w1")
	if err != nil {
		t.Fatalf("Claim error: %v", err)
	}
	if ok {
		t.Fatal("claim must be rejected when attempts >= max_retries")
	}
}

func TestTransitionValid(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	s.Claim(ctx, created.ID, "w1")

	ok, err := s.Transition(ctx, created.ID, jobs.Running, jobs.Succeeded, TransitionMeta{})
	if err != nil {
		t.Fatalf("Transition error: %v", err)
	}
	if !ok {
		t.Fatal("valid transition should affect a row")
	}
	got, _ := s.Get(ctx, created.ID)
	if got.Status != jobs.Succeeded {
		t.Errorf("status = %q, want succeeded", got.Status)
	}
}

func TestTransitionInvalidRejected(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	s.Claim(ctx, created.ID, "w1")
	s.Transition(ctx, created.ID, jobs.Running, jobs.Succeeded, TransitionMeta{})

	ok, err := s.Transition(ctx, created.ID, jobs.Succeeded, jobs.Running, TransitionMeta{})
	if err != nil {
		t.Fatalf("Transition error: %v", err)
	}
	if ok {
		t.Fatal("invalid transition must affect zero rows")
	}
	got, _ := s.Get(ctx, created.ID)
	if got.Status != jobs.Succeeded {
		t.Errorf("status changed to %q, want unchanged succeeded", got.Status)
	}
}

func TestFailRetry(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	s.Claim(ctx, created.ID, "w1")

	action, err := s.Fail(ctx, created.ID, jobs.Running, "boom")
	if err != nil {
		t.Fatalf("Fail error: %v", err)
	}
	if !action.Retry {
		t.Fatal("expected retry action (attempts 1 < max 5)")
	}
	if action.NextRun.IsZero() {
		t.Fatal("expected a next_run time for retry")
	}
	got, _ := s.Get(ctx, created.ID)
	if got.Status != jobs.Pending {
		t.Errorf("status = %q, want pending (released for retry)", got.Status)
	}
	if got.Error == nil || *got.Error != "boom" {
		t.Errorf("error = %v, want boom", got.Error)
	}
	if got.NextRunAt == nil || got.NextRunAt.IsZero() {
		t.Error("next_run_at must be set for retry")
	}
}

func TestFailDLQOnExhaustion(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	j := newTestJob(t, "")
	j.MaxRetries = 2
	created, _, _ := s.CreateJob(ctx, j)

	// attempts 1
	s.Claim(ctx, created.ID, "w1")
	s.Fail(ctx, created.ID, jobs.Running, "e1")
	// attempts 2 == maxRetries
	s.Claim(ctx, created.ID, "w1")
	action, err := s.Fail(ctx, created.ID, jobs.Running, "e2")
	if err != nil {
		t.Fatalf("Fail error: %v", err)
	}
	if action.Retry {
		t.Fatal("expected no retry once attempts exhausted")
	}
	got, _ := s.Get(ctx, created.ID)
	if got.Status != jobs.DLQ {
		t.Errorf("status = %q, want dlq", got.Status)
	}
	if got.Error == nil || *got.Error != "e2" {
		t.Errorf("final error = %v, want e2", got.Error)
	}
}

func TestFailInvalidFrom(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	// Status is pending; failing from running must affect zero rows.
	_, err := s.Fail(ctx, created.ID, jobs.Running, "boom")
	if err == nil {
		t.Fatal("expected error when failing from an invalid source status")
	}
}

func TestMarkPublished(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	if err := s.MarkPublished(ctx, created.ID); err != nil {
		t.Fatalf("MarkPublished error: %v", err)
	}
	got, _ := s.Get(ctx, created.ID)
	if got.PublishedAt == nil || got.PublishedAt.IsZero() {
		t.Error("published_at must be set")
	}
}

func TestReconcileUnpublished(t *testing.T) {
	s := NewFake()
	ctx := context.Background()

	fresh, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	s.MarkPublished(ctx, fresh.ID) // fresh, published -> excluded

	stale := newTestJob(t, "")
	stale.CreatedAt = time.Now().Add(-time.Minute)
	stale, _, _ = s.CreateJob(ctx, stale) // pending, unpublished, old -> included

	ids, err := s.ReconcileUnpublished(ctx, 5*time.Second)
	if err != nil {
		t.Fatalf("ReconcileUnpublished error: %v", err)
	}
	if len(ids) != 1 || ids[0] != stale.ID {
		t.Fatalf("reconciled ids = %v, want [%v]", ids, stale.ID)
	}
	got, _ := s.Get(ctx, stale.ID)
	if got.PublishedAt == nil {
		t.Error("reconciled job must be marked published")
	}
}

func TestReconcileStaleRunning(t *testing.T) {
	s := NewFake()
	ctx := context.Background()

	// Job with stale heartbeat -> recovered to pending.
	stale := newTestJob(t, "")
	stale, _, _ = s.CreateJob(ctx, stale)
	s.Claim(ctx, stale.ID, "w1")
	s.SetLastHeartbeat(stale.ID, time.Now().Add(-2*time.Minute))

	// Fresh running job -> untouched.
	fresh, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	s.Claim(ctx, fresh.ID, "w1")

	ids, err := s.ReconcileStaleRunning(ctx, 90*time.Second)
	if err != nil {
		t.Fatalf("ReconcileStaleRunning error: %v", err)
	}
	if len(ids) != 1 || ids[0] != stale.ID {
		t.Fatalf("recovered ids = %v, want [%v]", ids, stale.ID)
	}
	got, err := s.Get(ctx, stale.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.Status != jobs.Pending {
		t.Errorf("stale running status = %q, want pending", got.Status)
	}
	if got.PublishedAt != nil {
		t.Error("recovered job's published_at must be cleared for republish")
	}
}

func TestForceFail(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))

	ok, err := s.ForceFail(ctx, created.ID)
	if err != nil {
		t.Fatalf("ForceFail error: %v", err)
	}
	if !ok {
		t.Fatal("expected force_fail to affect a row")
	}
	got, _ := s.Get(ctx, created.ID)
	if !got.ForceFail {
		t.Error("force_fail must be true")
	}
}

func TestForceFailNotFound(t *testing.T) {
	s := NewFake()
	ok, err := s.ForceFail(context.Background(), uuid.New())
	if err != nil {
		t.Fatalf("ForceFail error: %v", err)
	}
	if ok {
		t.Fatal("force_fail on missing job must affect zero rows")
	}
}

func TestListStatusFilter(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	created, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	s.Claim(ctx, created.ID, "w1")

	got, err := s.List(ctx, ListFilter{Status: jobs.Running, Limit: 10})
	if err != nil {
		t.Fatalf("List error: %v", err)
	}
	if len(got) != 1 || got[0].ID != created.ID {
		t.Fatalf("list running = %v, want [%v]", got, created.ID)
	}
}

func TestRecentJobsOrdered(t *testing.T) {
	s := NewFake()
	ctx := context.Background()
	j1, _, _ := s.CreateJob(ctx, newTestJob(t, ""))
	j2, _, _ := s.CreateJob(ctx, newTestJob(t, ""))

	recent, err := s.RecentJobs(ctx, 10)
	if err != nil {
		t.Fatalf("RecentJobs error: %v", err)
	}
	if len(recent) != 2 {
		t.Fatalf("recent len = %d, want 2", len(recent))
	}
	// Newest first.
	if recent[0].ID != j2.ID || recent[1].ID != j1.ID {
		t.Errorf("recent order = [%v, %v], want newest first", recent[0].ID, recent[1].ID)
	}
}
