package worker

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
	"jobs-async/internal/queue"
	"jobs-async/internal/store"
)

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

func newWorkerFixture(t *testing.T, h Handler) (*store.Fake, *queue.Fake, *Worker) {
	t.Helper()
	st := store.NewFake()
	q := queue.NewFake()
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	w := NewWorker(st, q, h, "test-worker", slog.New(slog.DiscardHandler), Options{
		BatchSize:     10,
		BlockDuration: 50 * time.Millisecond,
		ClaimMinIdle:  time.Millisecond,
	})
	return st, q, w
}

func createPending(t *testing.T, st *store.Fake, payload string, maxRetries int) *jobs.Job {
	t.Helper()
	j := &jobs.Job{
		ID:         uuid.New(),
		Status:     jobs.Pending,
		MaxRetries: maxRetries,
		Payload:    []byte(payload),
	}
	created, _, err := st.CreateJob(context.Background(), j)
	if err != nil {
		t.Fatalf("CreateJob error: %v", err)
	}
	return created
}

func readOne(t *testing.T, q *queue.Fake) queue.StreamEntry {
	t.Helper()
	entries, err := q.ReadGroup(context.Background(), "reader", 10, time.Millisecond)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	return entries[0]
}

func TestProcessEntrySuccess(t *testing.T) {
	st, q, w := newWorkerFixture(t, newTestHandler(t))
	job := createPending(t, st, `{"kind":"demo"}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	entry := readOne(t, q)

	if !w.processEntry(context.Background(), entry) {
		t.Fatal("processEntry returned false")
	}
	got, err := st.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.Status != jobs.Succeeded {
		t.Errorf("status = %q, want succeeded", got.Status)
	}
	if got.FinishedAt == nil {
		t.Error("finished_at must be set on success")
	}
	if !q.IsAcked(entry.EntryID) {
		t.Error("entry must be acked after the durable transition")
	}
}

func TestProcessEntryFailureSchedulesRetry(t *testing.T) {
	st, q, w := newWorkerFixture(t, newTestHandler(t))
	job := createPending(t, st, `{"fail": true}`, 3)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	entry := readOne(t, q)

	if !w.processEntry(context.Background(), entry) {
		t.Fatal("processEntry returned false")
	}
	got, err := st.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.Status != jobs.Pending {
		t.Errorf("status = %q, want pending for retry", got.Status)
	}
	if got.Error == nil {
		t.Error("error must be recorded on the job")
	}
	if got.NextRunAt == nil || got.NextRunAt.IsZero() {
		t.Error("next_run_at must be set for the retry")
	}
	if got := q.ScheduledCount(); got != 1 {
		t.Errorf("scheduled retries = %d, want 1", got)
	}
	if !q.IsAcked(entry.EntryID) {
		t.Error("entry must be acked after the failure is recorded")
	}
}

func TestProcessEntryFailureExhaustsToDLQ(t *testing.T) {
	st, q, w := newWorkerFixture(t, newTestHandler(t))
	job := createPending(t, st, `{"fail": true}`, 1)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	entry := readOne(t, q)

	if !w.processEntry(context.Background(), entry) {
		t.Fatal("processEntry returned false")
	}
	got, err := st.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.Status != jobs.DLQ {
		t.Errorf("status = %q, want dlq after attempts exhausted", got.Status)
	}
	if got := q.ScheduledCount(); got != 0 {
		t.Errorf("scheduled retries = %d, want 0 for dlq", got)
	}
	if !q.IsAcked(entry.EntryID) {
		t.Error("entry must be acked after moving to dlq")
	}
}

func TestProcessEntryClaimRejectedAcksAndSkips(t *testing.T) {
	st, q, w := newWorkerFixture(t, newTestHandler(t))
	job := createPending(t, st, `{}`, 5)
	if ok, err := st.Claim(context.Background(), job.ID, "other-worker"); err != nil || !ok {
		t.Fatalf("Claim: ok=%v err=%v", ok, err)
	}
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	entry := readOne(t, q)

	if !w.processEntry(context.Background(), entry) {
		t.Fatal("processEntry returned false")
	}
	got, err := st.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.Status != jobs.Running {
		t.Errorf("status = %q, want unchanged running", got.Status)
	}
	if got.WorkerName == nil || *got.WorkerName != "other-worker" {
		t.Errorf("worker_name = %v, want other-worker (must not be re-claimed)", got.WorkerName)
	}
	if !q.IsAcked(entry.EntryID) {
		t.Error("rejected entry must be acked and skipped")
	}
}

type blockingHandler struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingHandler() *blockingHandler {
	return &blockingHandler{started: make(chan struct{}), release: make(chan struct{})}
}

func (h *blockingHandler) Process(ctx context.Context, _ *jobs.Job) error {
	h.once.Do(func() { close(h.started) })
	select {
	case <-h.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestProcessEntryCancellationNoAck(t *testing.T) {
	st, q := store.NewFake(), queue.NewFake()
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	handler := newBlockingHandler()
	w := NewWorker(st, q, handler, "test-worker", slog.New(slog.DiscardHandler), Options{
		BatchSize:     10,
		BlockDuration: 50 * time.Millisecond,
		ClaimMinIdle:  time.Millisecond,
	})
	job := createPending(t, st, `{}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	entry := readOne(t, q)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)
	go func() {
		done <- w.processEntry(ctx, entry)
	}()

	select {
	case <-handler.started:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}
	cancel()

	select {
	case ok := <-done:
		if ok {
			t.Fatal("processEntry must return false when canceled mid-processing")
		}
	case <-time.After(time.Second):
		t.Fatal("processEntry did not return after cancellation")
	}

	got, err := st.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if got.Status != jobs.Running {
		t.Errorf("status = %q, want running (claimed but not finished)", got.Status)
	}
	if got.Error != nil {
		t.Errorf("error = %v, want nil (cancellation is not a failure)", *got.Error)
	}
	if q.IsAcked(entry.EntryID) {
		t.Error("entry must NOT be acked on cancellation; it stays for recovery")
	}
}

func TestRunProcessesPublishedJob(t *testing.T) {
	st, q, w := newWorkerFixture(t, newTestHandler(t))
	job := createPending(t, st, `{"kind":"demo"}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitFor(t, 2*time.Second, func() bool {
		got, err := st.Get(context.Background(), job.ID)
		return err == nil && got.Status == jobs.Succeeded
	})
}

func TestRunRecoversAbandonedEntryAtStartup(t *testing.T) {
	st, q := store.NewFake(), queue.NewFake()
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	job := createPending(t, st, `{"kind":"demo"}`, 5)
	if err := q.Publish(context.Background(), job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	// A dead consumer owns the entry but never acks.
	if _, err := q.ReadGroup(context.Background(), "dead-consumer", 10, time.Millisecond); err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}

	w := NewWorker(st, q, newTestHandler(t), "recovery-worker", slog.New(slog.DiscardHandler), Options{
		BatchSize:     10,
		BlockDuration: 50 * time.Millisecond,
		ClaimMinIdle:  time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitFor(t, 2*time.Second, func() bool {
		got, err := st.Get(context.Background(), job.ID)
		return err == nil && got.Status == jobs.Succeeded
	})

	// The recovered entry must have been acked: a fresh reader sees nothing.
	entries, err := q.ReadGroup(context.Background(), "verifier", 10, time.Millisecond)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("recovered entry must be acked, got %d residual entries", len(entries))
	}
}

// TestOnTransitionSuccess verifies the OnTransition callback fires with the
// job in its post-transition (succeeded) state after a successful process.
func TestOnTransitionSuccess(t *testing.T) {
	st, q, h := store.NewFake(), queue.NewFake(), newTestHandler(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}

	var mu sync.Mutex
	var seen []jobs.Status
	notified := make(chan jobs.Status, 1)
	w := NewWorker(st, q, h, "test-worker", slog.New(slog.DiscardHandler), Options{
		BatchSize:     10,
		BlockDuration: 50 * time.Millisecond,
		ClaimMinIdle:  time.Millisecond,
		OnTransition: func(job *jobs.Job) {
			mu.Lock()
			seen = append(seen, job.Status)
			mu.Unlock()
			notified <- job.Status
		},
	})

	job := createPending(t, st, `{"kind":"demo"}`, 5)
	if err := q.Publish(ctx, job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}

	w.processEntry(ctx, readOne(t, q))

	select {
	case status := <-notified:
		if status != jobs.Succeeded {
			t.Errorf("OnTransition got status %q, want %q", status, jobs.Succeeded)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnTransition was not invoked")
	}
}

// TestOnTransitionDLQ verifies the OnTransition callback fires with the job in
// the DLQ state once retries are exhausted.
func TestOnTransitionDLQ(t *testing.T) {
	st, q, h := store.NewFake(), queue.NewFake(), newTestHandler(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}

	notified := make(chan jobs.Status, 1)
	w := NewWorker(st, q, h, "test-worker", slog.New(slog.DiscardHandler), Options{
		BatchSize:     10,
		BlockDuration: 50 * time.Millisecond,
		ClaimMinIdle:  time.Millisecond,
		OnTransition: func(job *jobs.Job) {
			notified <- job.Status
		},
	})

	job := createPending(t, st, `{"fail":true}`, 1) // first attempt fails → exhausted → DLQ
	if err := q.Publish(ctx, job.ID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}

	w.processEntry(ctx, readOne(t, q))

	select {
	case status := <-notified:
		if status != jobs.DLQ {
			t.Errorf("OnTransition got status %q, want %q", status, jobs.DLQ)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnTransition was not invoked")
	}
}
