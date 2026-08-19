package store

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
)

// Fake is a concurrency-safe in-memory Store used by unit tests. It mirrors
// the semantics of the PostgreSQL implementation: conditional claims and
// transitions affect zero rows when the source state does not match, and
// duplicate idempotency keys resolve to the existing job.
type Fake struct {
	mu    sync.Mutex
	jobs  map[uuid.UUID]*jobs.Job
	byKey map[string]*jobs.Job
	now   func() time.Time
}

// NewFake returns an empty fake store.
func NewFake() *Fake {
	return &Fake{
		jobs:  make(map[uuid.UUID]*jobs.Job),
		byKey: make(map[string]*jobs.Job),
		now:   time.Now,
	}
}

// SetNow overrides the fake's clock for deterministic reconciliation tests.
func (f *Fake) SetNow(n func() time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = n
}

// SetLastHeartbeat sets the last_heartbeat_at of a job (test helper).
func (f *Fake) SetLastHeartbeat(id uuid.UUID, t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if j, ok := f.jobs[id]; ok {
		j.LastHeartbeatAt = &t
	}
}

// Len reports the number of jobs stored (test helper).
func (f *Fake) Len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.jobs)
}

// CreateJob inserts a new job. When an idempotency key is set and already
// exists, it returns the existing job with created=false and no side effects.
func (f *Fake) CreateJob(_ context.Context, j *jobs.Job) (*jobs.Job, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if j.IdempotencyKey != nil {
		if existing, ok := f.byKey[*j.IdempotencyKey]; ok {
			return cloneJob(existing), false, nil
		}
	}
	now := f.now()
	if j.CreatedAt.IsZero() {
		j.CreatedAt = now
	}
	j.UpdatedAt = now
	cp := cloneJob(j)
	f.jobs[cp.ID] = cp
	if cp.IdempotencyKey != nil {
		f.byKey[*cp.IdempotencyKey] = cp
	}
	// Return a defensive copy so the caller never shares the live map entry
	// that workers mutate concurrently (data race otherwise).
	return cloneJob(cp), true, nil
}

// Get returns a job by id.
func (f *Fake) Get(_ context.Context, id uuid.UUID) (*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneJob(j), nil
}

// List returns jobs matching the filter, newest created first.
func (f *Fake) List(_ context.Context, filter ListFilter) ([]*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*jobs.Job
	for _, j := range f.jobs {
		if filter.Status != "" && j.Status != filter.Status {
			continue
		}
		out = append(out, cloneJob(j))
	}
	sort.Slice(out, func(i, k int) bool {
		return out[i].CreatedAt.After(out[k].CreatedAt)
	})
	if filter.Offset > 0 && filter.Offset < len(out) {
		out = out[filter.Offset:]
	}
	if filter.Limit > 0 && filter.Limit < len(out) {
		out = out[:filter.Limit]
	}
	return out, nil
}

// Claim conditionally transitions a pending job to running: increments
// attempts, sets worker/start/heartbeat. Rejected when status is not pending
// or attempts have been exhausted.
func (f *Fake) Claim(_ context.Context, id uuid.UUID, worker string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return false, nil
	}
	if j.Status != jobs.Pending || j.Attempts >= j.MaxRetries {
		return false, nil
	}
	now := f.now()
	j.Status = jobs.Running
	j.Attempts++
	w := worker
	j.WorkerName = &w
	j.StartedAt = &now
	j.LastHeartbeatAt = &now
	j.UpdatedAt = now
	return true, nil
}

// Transition applies a conditional state change from -> to.
func (f *Fake) Transition(_ context.Context, id uuid.UUID, from, to jobs.Status, meta TransitionMeta) (bool, error) {
	if err := jobs.ValidateTransition(from, to); err != nil {
		// An invalid transition affects zero rows, matching the conditional
		// update semantics of the PostgreSQL implementation.
		return false, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return false, nil
	}
	if j.Status != from {
		return false, nil
	}
	j.Status = to
	if meta.WorkerName != nil {
		j.WorkerName = meta.WorkerName
	}
	if meta.StartedAt != nil {
		j.StartedAt = meta.StartedAt
	}
	if meta.FinishedAt != nil {
		j.FinishedAt = meta.FinishedAt
	}
	if meta.LastHeartbeatAt != nil {
		j.LastHeartbeatAt = meta.LastHeartbeatAt
	}
	if meta.Error != nil {
		j.Error = meta.Error
	}
	if meta.NextRunAt != nil {
		j.NextRunAt = meta.NextRunAt
	}
	if meta.PublishedAt != nil {
		j.PublishedAt = meta.PublishedAt
	}
	j.UpdatedAt = f.now()
	return true, nil
}

// Fail records a failure. If attempts remain, the job returns to pending with
// a scheduled next_run_at; otherwise it moves to dlq.
func (f *Fake) Fail(_ context.Context, id uuid.UUID, from jobs.Status, errMsg string) (*jobs.NextAction, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return nil, ErrNotFound
	}
	if j.Status != from {
		return nil, errFromMismatch(from, j.Status)
	}
	now := f.now()
	j.Error = &errMsg
	j.FinishedAt = &now
	j.UpdatedAt = now

	if j.Attempts < j.MaxRetries {
		next := now.Add(jobs.RetryDelay(j.Attempts))
		j.Status = jobs.Pending
		j.NextRunAt = &next
		return &jobs.NextAction{Retry: true, NextRun: next}, nil
	}
	j.Status = jobs.DLQ
	return &jobs.NextAction{Retry: false}, nil
}

// MarkPublished sets published_at on a job.
func (f *Fake) MarkPublished(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return ErrNotFound
	}
	now := f.now()
	j.PublishedAt = &now
	j.UpdatedAt = now
	return nil
}

// ReconcileUnpublished returns pending, unpublished jobs older than threshold
// and marks them published.
func (f *Fake) ReconcileUnpublished(_ context.Context, threshold time.Duration) ([]uuid.UUID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cutoff := f.now().Add(-threshold)
	var ids []uuid.UUID
	for _, j := range f.jobs {
		if j.Status != jobs.Pending || j.PublishedAt != nil {
			continue
		}
		if j.CreatedAt.After(cutoff) {
			continue
		}
		now := f.now()
		j.PublishedAt = &now
		ids = append(ids, j.ID)
	}
	return ids, nil
}

// ReconcileStaleRunning resets running jobs with a stale heartbeat back to
// pending and clears published_at so they are republished.
func (f *Fake) ReconcileStaleRunning(_ context.Context, timeout time.Duration) ([]uuid.UUID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cutoff := f.now().Add(-timeout)
	var ids []uuid.UUID
	for _, j := range f.jobs {
		if j.Status != jobs.Running {
			continue
		}
		if j.LastHeartbeatAt == nil || j.LastHeartbeatAt.After(cutoff) {
			continue
		}
		now := f.now()
		j.Status = jobs.Pending
		j.PublishedAt = nil
		j.UpdatedAt = now
		ids = append(ids, j.ID)
	}
	return ids, nil
}

// ForceFail sets the force_fail flag on a job.
func (f *Fake) ForceFail(_ context.Context, id uuid.UUID) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	if !ok {
		return false, nil
	}
	j.ForceFail = true
	j.UpdatedAt = f.now()
	return true, nil
}

// RecentJobs returns the most recently updated jobs, newest first.
func (f *Fake) RecentJobs(_ context.Context, limit int) ([]*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*jobs.Job
	for _, j := range f.jobs {
		out = append(out, cloneJob(j))
	}
	sort.Slice(out, func(i, k int) bool {
		return out[i].UpdatedAt.After(out[k].UpdatedAt)
	})
	if limit > 0 && limit < len(out) {
		out = out[:limit]
	}
	return out, nil
}

// Ping always succeeds for the fake.
func (f *Fake) Ping(context.Context) error { return nil }

func cloneJob(j *jobs.Job) *jobs.Job {
	c := *j
	return &c
}

func errFromMismatch(expected, actual jobs.Status) error {
	return &ErrTransitionMismatch{Expected: expected, Actual: actual}
}
