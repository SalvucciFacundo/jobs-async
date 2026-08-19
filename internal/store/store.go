// Package store defines the persistence contract for job state and provides
// a PostgreSQL implementation. PostgreSQL is the source of truth; Redis is
// transport.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
)

// Sentinel errors returned by the Store contract.
var (
	// ErrNotFound is returned when a job does not exist.
	ErrNotFound = errors.New("job not found")
	// ErrDuplicateKey is returned when a create violates a uniqueness
	// constraint that could not be resolved to an existing job.
	ErrDuplicateKey = errors.New("duplicate idempotency key")
)

// ErrTransitionMismatch is returned when a state-changing operation expects
// the job to be in one status but finds another.
type ErrTransitionMismatch struct {
	Expected jobs.Status
	Actual   jobs.Status
}

func (e *ErrTransitionMismatch) Error() string {
	return "store: expected status " + string(e.Expected) + ", found " + string(e.Actual)
}

// ListFilter filters the jobs returned by List.
type ListFilter struct {
	Status   jobs.Status
	Limit    int
	Offset   int
	OrderBy  string
	OrderDir string
}

// TransitionMeta carries the mutable fields updated by a state transition.
type TransitionMeta struct {
	WorkerName      *string
	StartedAt       *time.Time
	FinishedAt      *time.Time
	LastHeartbeatAt *time.Time
	Error           *string
	NextRunAt       *time.Time
	PublishedAt     *time.Time
}

// Store is the persistence contract for job state. It is implemented by the
// PostgreSQL repository and by an in-memory fake used in unit tests.
type Store interface {
	CreateJob(ctx context.Context, j *jobs.Job) (job *jobs.Job, created bool, err error)
	Get(ctx context.Context, id uuid.UUID) (*jobs.Job, error)
	List(ctx context.Context, filter ListFilter) ([]*jobs.Job, error)
	Claim(ctx context.Context, id uuid.UUID, worker string) (bool, error)
	Transition(ctx context.Context, id uuid.UUID, from, to jobs.Status, meta TransitionMeta) (bool, error)
	Fail(ctx context.Context, id uuid.UUID, from jobs.Status, errMsg string) (*jobs.NextAction, error)
	MarkPublished(ctx context.Context, id uuid.UUID) error
	ReconcileUnpublished(ctx context.Context, threshold time.Duration) ([]uuid.UUID, error)
	ReconcileStaleRunning(ctx context.Context, timeout time.Duration) ([]uuid.UUID, error)
	ForceFail(ctx context.Context, id uuid.UUID) (bool, error)
	RecentJobs(ctx context.Context, limit int) ([]*jobs.Job, error)
	Ping(ctx context.Context) error
}
