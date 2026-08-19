package store

import (
	"database/sql"
	"fmt"

	"github.com/google/uuid"

	"jobs-async/internal/jobs"
)

// jobColumns is the SELECT column list for scanning a jobs.Job.
const jobColumns = `id, status, attempts, max_retries, next_run_at,
	idempotency_key, force_fail, payload, error, worker_name,
	created_at, updated_at, started_at, finished_at,
	last_heartbeat_at, published_at`

// scanner abstracts a row that can be scanned into a jobs.Job.
type scanner interface {
	Scan(dest ...any) error
}

// scanJob scans a single row into a jobs.Job.
func scanJob(s scanner, j *jobs.Job) error {
	return s.Scan(
		&j.ID,
		(*string)(&j.Status),
		&j.Attempts,
		&j.MaxRetries,
		&j.NextRunAt,
		&j.IdempotencyKey,
		&j.ForceFail,
		&j.Payload,
		&j.Error,
		&j.WorkerName,
		&j.CreatedAt,
		&j.UpdatedAt,
		&j.StartedAt,
		&j.FinishedAt,
		&j.LastHeartbeatAt,
		&j.PublishedAt,
	)
}

// scanJobs iterates rows into a slice of jobs.Job, closing rows.
func scanJobs(rows *sql.Rows) ([]*jobs.Job, error) {
	defer rows.Close()
	var out []*jobs.Job
	for rows.Next() {
		var j jobs.Job
		if err := scanJob(rows, &j); err != nil {
			return nil, fmt.Errorf("scanning job row: %w", err)
		}
		out = append(out, &j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating job rows: %w", err)
	}
	return out, nil
}

// scanUUIDs iterates rows that return a single UUID column.
func scanUUIDs(rows *sql.Rows) ([]uuid.UUID, error) {
	defer rows.Close()
	var out []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scanning uuid row: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating uuid rows: %w", err)
	}
	return out, nil
}
