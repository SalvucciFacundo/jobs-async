// Package queue defines the Redis Streams + ZSET transport contract for ready
// jobs and delayed retries. Redis is transport; PostgreSQL is the source of
// truth for job state.
package queue

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// StreamEntry is a single stream entry delivered to a consumer group member.
// The payload carries only the job ID; the worker reads full state from the DB.
type StreamEntry struct {
	// EntryID is the Redis stream ID (used for XACK / XAUTOCLAIM).
	EntryID string
	// JobID is the ID of the job this entry references.
	JobID uuid.UUID
}

// Queue is the transport contract. It is implemented against Redis Streams +
// ZSET and by an in-memory fake used in unit tests.
type Queue interface {
	Publish(ctx context.Context, jobID uuid.UUID) error
	ReadGroup(ctx context.Context, consumer string, batch int, block time.Duration) ([]StreamEntry, error)
	Ack(ctx context.Context, entryID string) error
	Claim(ctx context.Context, consumer string, minIdle time.Duration, batch int) ([]StreamEntry, error)
	ScheduleRetry(ctx context.Context, jobID uuid.UUID, nextRun time.Time) error
	PromoteDue(ctx context.Context, now time.Time, batch int) ([]uuid.UUID, error)
	RemoveScheduled(ctx context.Context, jobID uuid.UUID) error
	EnsureGroup(ctx context.Context) error
	Ping(ctx context.Context) error
}
