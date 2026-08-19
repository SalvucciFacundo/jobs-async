package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
)

// PostgreSQL is a Store backed by a database/sql connection to PostgreSQL.
type PostgreSQL struct {
	db *sql.DB
}

var _ Store = (*PostgreSQL)(nil)

// NewPostgreSQL returns a Store backed by the given database handle.
func NewPostgreSQL(db *sql.DB) *PostgreSQL {
	return &PostgreSQL{db: db}
}

// Ping reports database connectivity.
func (s *PostgreSQL) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

// CreateJob inserts a job. On a duplicate idempotency key, the existing job is
// returned with created=false and no insert side effects.
func (s *PostgreSQL) CreateJob(ctx context.Context, j *jobs.Job) (*jobs.Job, bool, error) {
	const q = `
		INSERT INTO jobs (id, status, attempts, max_retries, next_run_at,
		                  idempotency_key, force_fail, payload, error, worker_name)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL
		DO NOTHING
		RETURNING id`
	var id uuid.UUID
	err := s.db.QueryRowContext(ctx, q,
		j.ID, j.Status, j.Attempts, j.MaxRetries, j.NextRunAt,
		j.IdempotencyKey, j.ForceFail, j.Payload, j.Error, j.WorkerName,
	).Scan(&id)
	if err == nil {
		got, getErr := s.Get(ctx, id)
		if getErr != nil {
			return nil, false, getErr
		}
		return got, true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		// Conflict: fetch the existing row by key.
		existing, getErr := s.getByKey(ctx, j.IdempotencyKey)
		if getErr != nil {
			return nil, false, getErr
		}
		return existing, false, nil
	}
	return nil, false, fmt.Errorf("creating job: %w", err)
}

// Get returns a job by id.
func (s *PostgreSQL) Get(ctx context.Context, id uuid.UUID) (*jobs.Job, error) {
	return s.queryOne(ctx, "WHERE id = $1", id)
}

// List returns jobs matching the filter, ordered newest-first by created_at.
func (s *PostgreSQL) List(ctx context.Context, filter ListFilter) ([]*jobs.Job, error) {
	where := ""
	args := []any{}
	if filter.Status != "" {
		where = "WHERE status = $1"
		args = append(args, string(filter.Status))
	}
	orderBy := "created_at DESC"
	if filter.OrderBy != "" {
		dir := "DESC"
		if filter.OrderDir != "" {
			dir = filter.OrderDir
		}
		orderBy = filter.OrderBy + " " + dir
	}
	q := fmt.Sprintf("SELECT %s FROM jobs %s ORDER BY %s", jobColumns, where, orderBy)
	if filter.Limit > 0 {
		q += fmt.Sprintf(" LIMIT %d", filter.Limit)
	}
	if filter.Offset > 0 {
		q += fmt.Sprintf(" OFFSET %d", filter.Offset)
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("listing jobs: %w", err)
	}
	defer rows.Close()
	return scanJobs(rows)
}

// Claim conditionally transitions a pending job to running, incrementing
// attempts. Returns false when the job is not pending or attempts are
// exhausted.
func (s *PostgreSQL) Claim(ctx context.Context, id uuid.UUID, worker string) (bool, error) {
	const q = `
		UPDATE jobs
		SET status = 'running',
		    attempts = attempts + 1,
		    worker_name = $2,
		    started_at = now(),
		    last_heartbeat_at = now(),
		    updated_at = now()
		WHERE id = $1 AND status = 'pending' AND attempts < max_retries`
	res, err := s.db.ExecContext(ctx, q, id, worker)
	if err != nil {
		return false, fmt.Errorf("claiming job %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("claim rows affected: %w", err)
	}
	return n == 1, nil
}

// Transition applies a conditional status change from -> to.
func (s *PostgreSQL) Transition(ctx context.Context, id uuid.UUID, from, to jobs.Status, meta TransitionMeta) (bool, error) {
	if err := jobs.ValidateTransition(from, to); err != nil {
		// An invalid transition affects zero rows, matching the conditional
		// update semantics required by the job-lifecycle spec.
		return false, nil
	}
	const q = `
		UPDATE jobs
		SET status = $3,
		    worker_name = COALESCE($4, worker_name),
		    started_at = COALESCE($5, started_at),
		    finished_at = COALESCE($6, finished_at),
		    last_heartbeat_at = COALESCE($7, last_heartbeat_at),
		    error = COALESCE($8, error),
		    next_run_at = COALESCE($9, next_run_at),
		    published_at = COALESCE($10, published_at),
		    updated_at = now()
		WHERE id = $1 AND status = $2`
	res, err := s.db.ExecContext(ctx, q,
		id, string(from), string(to),
		meta.WorkerName, meta.StartedAt, meta.FinishedAt, meta.LastHeartbeatAt,
		meta.Error, meta.NextRunAt, meta.PublishedAt,
	)
	if err != nil {
		return false, fmt.Errorf("transitioning job %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("transition rows affected: %w", err)
	}
	return n == 1, nil
}

// Fail records a failure. If attempts remain, the job returns to pending with
// a scheduled next_run_at; otherwise it moves to dlq. It runs atomically so
// the retry decision and state change cannot diverge.
func (s *PostgreSQL) Fail(ctx context.Context, id uuid.UUID, from jobs.Status, errMsg string) (*jobs.NextAction, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin fail tx: %w", err)
	}
	defer tx.Rollback()

	// Lock the row and read the current state.
	var current jobs.Status
	var attempts, maxRetries int
	err = tx.QueryRowContext(ctx,
		`SELECT status, attempts, max_retries FROM jobs WHERE id = $1 FOR UPDATE`,
		id,
	).Scan(&current, &attempts, &maxRetries)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("reading job %s for fail: %w", id, err)
	}
	if current != from {
		return nil, &ErrTransitionMismatch{Expected: from, Actual: current}
	}

	next := time.Now().Add(jobs.RetryDelay(attempts))
	var action *jobs.NextAction
	var nextStatus jobs.Status
	var nextRunAt any
	if attempts < maxRetries {
		action = &jobs.NextAction{Retry: true, NextRun: next}
		nextStatus = jobs.Pending
		nextRunAt = next
	} else {
		action = &jobs.NextAction{Retry: false}
		nextStatus = jobs.DLQ
	}

	_, err = tx.ExecContext(ctx,
		`UPDATE jobs
		 SET status = $2, error = $3, finished_at = now(), next_run_at = $4, updated_at = now()
		 WHERE id = $1`,
		id, string(nextStatus), errMsg, nextRunAt,
	)
	if err != nil {
		return nil, fmt.Errorf("failing job %s: %w", id, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit fail tx: %w", err)
	}
	return action, nil
}

// MarkPublished sets published_at on a job.
func (s *PostgreSQL) MarkPublished(ctx context.Context, id uuid.UUID) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE jobs SET published_at = now(), updated_at = now() WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("marking job %s published: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("mark published rows: %w", err)
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// ReconcileUnpublished returns pending, unpublished jobs older than the
// threshold and marks them published so callers republish to Redis.
func (s *PostgreSQL) ReconcileUnpublished(ctx context.Context, threshold time.Duration) ([]uuid.UUID, error) {
	const q = `
		UPDATE jobs
		SET published_at = now(), updated_at = now()
		WHERE id IN (
			SELECT id FROM jobs
			WHERE status = 'pending' AND published_at IS NULL
			  AND created_at < now() - $1::interval
			LIMIT 1000
		)
		RETURNING id`
	rows, err := s.db.QueryContext(ctx, q, threshold.String())
	if err != nil {
		return nil, fmt.Errorf("reconciling unpublished: %w", err)
	}
	defer rows.Close()
	return scanUUIDs(rows)
}

// ReconcileStaleRunning resets running jobs with a stale heartbeat back to
// pending and clears published_at for republish.
func (s *PostgreSQL) ReconcileStaleRunning(ctx context.Context, timeout time.Duration) ([]uuid.UUID, error) {
	const q = `
		UPDATE jobs
		SET status = 'pending', published_at = NULL, updated_at = now()
		WHERE id IN (
			SELECT id FROM jobs
			WHERE status = 'running'
			  AND last_heartbeat_at < now() - $1::interval
			LIMIT 1000
		)
		RETURNING id`
	rows, err := s.db.QueryContext(ctx, q, timeout.String())
	if err != nil {
		return nil, fmt.Errorf("reconciling stale running: %w", err)
	}
	defer rows.Close()
	return scanUUIDs(rows)
}

// ForceFail sets the force_fail flag on a job.
func (s *PostgreSQL) ForceFail(ctx context.Context, id uuid.UUID) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE jobs SET force_fail = TRUE, updated_at = now() WHERE id = $1`, id)
	if err != nil {
		return false, fmt.Errorf("force failing job %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("force fail rows affected: %w", err)
	}
	return n == 1, nil
}

// RecentJobs returns the most recently updated jobs, newest first.
func (s *PostgreSQL) RecentJobs(ctx context.Context, limit int) ([]*jobs.Job, error) {
	q := fmt.Sprintf("SELECT %s FROM jobs ORDER BY updated_at DESC LIMIT %d", jobColumns, limit)
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("querying recent jobs: %w", err)
	}
	defer rows.Close()
	return scanJobs(rows)
}

func (s *PostgreSQL) getByKey(ctx context.Context, key *string) (*jobs.Job, error) {
	return s.queryOne(ctx, "WHERE idempotency_key = $1", *key)
}

func (s *PostgreSQL) queryOne(ctx context.Context, where string, arg any) (*jobs.Job, error) {
	q := fmt.Sprintf("SELECT %s FROM jobs %s", jobColumns, where)
	var j jobs.Job
	row := s.db.QueryRowContext(ctx, q, arg)
	if err := scanJob(row, &j); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("querying job: %w", err)
	}
	return &j, nil
}
