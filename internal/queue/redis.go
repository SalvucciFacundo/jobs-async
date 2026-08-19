package queue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	// streamName is the Redis Stream holding ready jobs for the consumer group.
	streamName = "jobs:ready"
	// groupName is the consumer group every worker belongs to.
	groupName = "jobs-workers"
	// scheduledKey is the ZSET of delayed retries scored by next_run_at.
	scheduledKey = "jobs:scheduled"
	// fieldJobID is the single payload field of a stream entry: the job ID.
	fieldJobID = "job_id"
)

// Redis is a Queue backed by Redis Streams (ready jobs) and a ZSET (delayed
// retries). PostgreSQL remains the source of truth; stream entries carry only
// the job ID and the worker reads full state from the store.
type Redis struct {
	client *redis.Client
}

var _ Queue = (*Redis)(nil)

// NewRedis returns a Queue using the given go-redis client. The caller owns
// the client's lifecycle and should Close it on shutdown.
func NewRedis(client *redis.Client) *Redis {
	return &Redis{client: client}
}

// NewRedisURL parses a redis:// URL and creates a ready-to-use Queue backed
// by a client owned by the returned value. Close releases the client.
func NewRedisURL(redisURL string) (*Redis, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parsing redis url: %w", err)
	}
	return &Redis{client: redis.NewClient(opts)}, nil
}

// Close releases the underlying client connection pool.
func (r *Redis) Close() error {
	return r.client.Close()
}

// Ping reports connectivity to Redis.
func (r *Redis) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Publish adds a ready entry for the job to the stream. The payload is the
// job ID only; the worker reads full state from PostgreSQL after claiming.
func (r *Redis) Publish(ctx context.Context, jobID uuid.UUID) error {
	_, err := r.client.XAdd(ctx, &redis.XAddArgs{
		Stream: streamName,
		Values: map[string]any{fieldJobID: jobID.String()},
	}).Result()
	return err
}

// ReadGroup reads new entries for consumer via XREADGROUP ">", blocking for
// block when the stream is empty. Malformed entries (missing or invalid job
// ID) are acknowledged immediately so they cannot loop forever in the PEL.
func (r *Redis) ReadGroup(ctx context.Context, consumer string, batch int, block time.Duration) ([]StreamEntry, error) {
	if batch <= 0 {
		batch = 1
	}
	streams, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    groupName,
		Consumer: consumer,
		Streams:  []string{streamName, ">"},
		Count:    int64(batch),
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, fmt.Errorf("read group %s: %w", consumer, err)
	}

	var out []StreamEntry
	for _, stream := range streams {
		for _, msg := range stream.Messages {
			id, ok := parseJobID(msg.Values)
			if !ok {
				// Poison entry: drop it so it never redelivers forever.
				r.ack(ctx, msg.ID)
				continue
			}
			out = append(out, StreamEntry{EntryID: msg.ID, JobID: id})
		}
	}
	return out, nil
}

// Ack acknowledges a stream entry for the group, removing it from the PEL.
func (r *Redis) Ack(ctx context.Context, entryID string) error {
	return r.client.XAck(ctx, streamName, groupName, entryID).Err()
}

// Claim reclaims abandoned entries via XAUTOCLAIM: entries idle longer than
// minIdle are reassigned to consumer and returned for reprocessing.
func (r *Redis) Claim(ctx context.Context, consumer string, minIdle time.Duration, batch int) ([]StreamEntry, error) {
	if batch <= 0 {
		batch = 1
	}
	messages, _, err := r.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   streamName,
		Group:    groupName,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    int64(batch),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("autoclaim for %s: %w", consumer, err)
	}

	var out []StreamEntry
	for _, msg := range messages {
		id, ok := parseJobID(msg.Values)
		if !ok {
			// The entry was claimed to us; drop it rather than keep it in PEL.
			r.ack(ctx, msg.ID)
			continue
		}
		out = append(out, StreamEntry{EntryID: msg.ID, JobID: id})
	}
	return out, nil
}

// ScheduleRetry stores a job in the delayed-retry ZSET scored by next_run_at
// (milliseconds since the Unix epoch).
func (r *Redis) ScheduleRetry(ctx context.Context, jobID uuid.UUID, nextRun time.Time) error {
	return r.client.ZAdd(ctx, scheduledKey, redis.Z{
		Score:  float64(nextRun.UnixMilli()),
		Member: jobID.String(),
	}).Err()
}

// PromoteDue moves up to batch due scheduled jobs into the ready stream and
// removes them from the ZSET. Each job is published before it is removed so a
// mid-loop failure leaves the rest scheduled for the next tick. Malformed ZSET
// members are evicted rather than promoted.
func (r *Redis) PromoteDue(ctx context.Context, now time.Time, batch int) ([]uuid.UUID, error) {
	if batch <= 0 {
		batch = 1
	}
	members, err := r.client.ZRangeByScore(ctx, scheduledKey, &redis.ZRangeBy{
		Min:   "-inf",
		Max:   strconv.FormatInt(now.UnixMilli(), 10),
		Count: int64(batch),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("range due jobs: %w", err)
	}

	var due []uuid.UUID
	for _, member := range members {
		id, err := uuid.Parse(member)
		if err != nil {
			_ = r.client.ZRem(ctx, scheduledKey, member).Err()
			continue
		}
		if err := r.Publish(ctx, id); err != nil {
			return due, fmt.Errorf("publishing due job %s: %w", id, err)
		}
		if err := r.RemoveScheduled(ctx, id); err != nil {
			return due, fmt.Errorf("removing scheduled job %s: %w", id, err)
		}
		due = append(due, id)
	}
	return due, nil
}

// RemoveScheduled removes a job from the delayed-retry ZSET.
func (r *Redis) RemoveScheduled(ctx context.Context, jobID uuid.UUID) error {
	return r.client.ZRem(ctx, scheduledKey, jobID.String()).Err()
}

// EnsureGroup creates the consumer group for the ready stream if it does not
// exist yet. Idempotent: an existing group is a no-op.
func (r *Redis) EnsureGroup(ctx context.Context) error {
	err := r.client.XGroupCreateMkStream(ctx, streamName, groupName, "0").Err()
	if err == nil {
		return nil
	}
	if strings.Contains(err.Error(), "BUSYGROUP") {
		return nil
	}
	return fmt.Errorf("creating group %s on %s: %w", groupName, streamName, err)
}

// ack acknowledges a stream entry without returning the error; used when
// discarding malformed entries.
func (r *Redis) ack(ctx context.Context, entryID string) {
	_ = r.client.XAck(ctx, streamName, groupName, entryID).Err()
}

// parseJobID extracts a valid job ID from a stream entry payload.
func parseJobID(values map[string]interface{}) (uuid.UUID, bool) {
	raw, ok := values[fieldJobID]
	if !ok {
		return uuid.Nil, false
	}
	s, ok := raw.(string)
	if !ok {
		return uuid.Nil, false
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, false
	}
	return id, true
}
