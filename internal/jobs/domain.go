// Package jobs defines the async job domain: the Job aggregate, its status
// state machine, retry policy, and validation rules.
package jobs

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Status is the lifecycle state of a job.
type Status string

// Valid job statuses. The PostgreSQL schema constrains the status column to
// exactly these values.
const (
	Pending   Status = "pending"
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	DLQ       Status = "dlq"
)

// AllStatuses lists every valid status, for iteration and validation.
var AllStatuses = []Status{Pending, Running, Succeeded, Failed, DLQ}

// ErrInvalidStatus is returned when a status value is not one of the known
// lifecycle states.
var ErrInvalidStatus = errors.New("invalid job status")

// Valid reports whether s is a known lifecycle status.
func (s Status) Valid() bool {
	for _, known := range AllStatuses {
		if s == known {
			return true
		}
	}
	return false
}

// NextAction tells a caller what to do after a job failure is recorded.
type NextAction struct {
	// Retry is true when the job still has attempts left and should be
	// scheduled for a future run.
	Retry bool
	// NextRun is the time of the next scheduled attempt when Retry is true.
	NextRun time.Time
}

// Job is the persisted state of an async job.
type Job struct {
	ID              uuid.UUID  `json:"id"`
	Status          Status     `json:"status"`
	Attempts        int        `json:"attempts"`
	MaxRetries      int        `json:"max_retries"`
	NextRunAt       *time.Time `json:"next_run_at"`
	IdempotencyKey  *string    `json:"idempotency_key"`
	ForceFail       bool       `json:"force_fail"`
	Payload         []byte     `json:"payload"`
	Error           *string    `json:"error"`
	WorkerName      *string    `json:"worker_name"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
	StartedAt       *time.Time `json:"started_at"`
	FinishedAt      *time.Time `json:"finished_at"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at"`
	PublishedAt     *time.Time `json:"published_at"`
}

// SetAttempts assigns the job's attempt counter.
func (j *Job) SetAttempts(n int) {
	j.Attempts = n
}

// MarshalPayload serializes the job's payload to JSON.
func (j *Job) MarshalPayload(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	j.Payload = b
	return nil
}
