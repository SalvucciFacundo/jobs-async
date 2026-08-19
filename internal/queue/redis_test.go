package queue

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// newRedisQueue starts an embedded Redis server (miniredis, no external
// daemon) and returns a Queue backed by a real go-redis client, plus the
// embedded server for direct state assertions.
func newRedisQueue(t *testing.T) (*Redis, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedis(client), mr
}

func scheduledCount(t *testing.T, mr *miniredis.Miniredis) int {
	t.Helper()
	if !mr.Exists(scheduledKey) {
		return 0
	}
	set, err := mr.SortedSet(scheduledKey)
	if err != nil {
		t.Fatalf("SortedSet error: %v", err)
	}
	return len(set)
}

func TestRedisPublishAndReadGroup(t *testing.T) {
	q, _ := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	jobID := uuid.New()
	if err := q.Publish(ctx, jobID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}

	entries, err := q.ReadGroup(ctx, "consumer-1", 10, time.Second)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1", len(entries))
	}
	if entries[0].JobID != jobID {
		t.Errorf("entry job_id = %v, want %v", entries[0].JobID, jobID)
	}
	if entries[0].EntryID == "" {
		t.Error("entry must carry a stream ID")
	}

	// A second consumer in the same group must not see the already-delivered
	// entry (consumer-group semantics).
	redelivered, err := q.ReadGroup(ctx, "consumer-2", 10, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("second ReadGroup error: %v", err)
	}
	if len(redelivered) != 0 {
		t.Fatalf("second ReadGroup delivered %d entries, want 0", len(redelivered))
	}

	// The entry is ackable; afterwards it leaves the pending list.
	if err := q.Ack(ctx, entries[0].EntryID); err != nil {
		t.Fatalf("Ack error: %v", err)
	}
	pending, err := q.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: streamName,
		Group:  groupName,
		Start:  "-",
		End:    "+",
		Count:  10,
	}).Result()
	if err != nil {
		t.Fatalf("XPendingExt error: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending after ack = %v, want empty", pending)
	}
}

func TestRedisReadGroupEmpty(t *testing.T) {
	q, _ := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	entries, err := q.ReadGroup(ctx, "c", 10, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no entries, got %d", len(entries))
	}
}

func TestRedisClaimRecoversAbandonedEntry(t *testing.T) {
	q, mr := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	// Pin the server clock, deliver the entry, then advance the clock so the
	// entry's idle time exceeds minIdle.
	base := time.Now().UTC()
	mr.SetTime(base)
	jobID := uuid.New()
	if err := q.Publish(ctx, jobID); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	// consumer-1 reads and owns the entry but never acks (simulated crash).
	if _, err := q.ReadGroup(ctx, "consumer-1", 10, time.Second); err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	mr.SetTime(base.Add(2 * time.Millisecond))

	// consumer-2 reclaims it via XAUTOCLAIM once the idle time elapses.
	recovered, err := q.Claim(ctx, "consumer-2", time.Millisecond, 10)
	if err != nil {
		t.Fatalf("Claim error: %v", err)
	}
	if len(recovered) != 1 || recovered[0].JobID != jobID {
		t.Fatalf("claim recovered %v, want [%v]", recovered, jobID)
	}

	// The entry is now owned by consumer-2 in the PEL.
	pending, err := q.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: streamName,
		Group:  groupName,
		Start:  "-",
		End:    "+",
		Count:  10,
	}).Result()
	if err != nil {
		t.Fatalf("XPendingExt error: %v", err)
	}
	if len(pending) != 1 || pending[0].Consumer != "consumer-2" {
		t.Fatalf("pending owner = %v, want consumer-2", pending)
	}
}

func TestRedisScheduleRetryAndPromoteDue(t *testing.T) {
	q, mr := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	jobID := uuid.New()
	if err := q.ScheduleRetry(ctx, jobID, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("ScheduleRetry error: %v", err)
	}
	if got := scheduledCount(t, mr); got != 1 {
		t.Fatalf("scheduled count = %d, want 1", got)
	}

	due, err := q.PromoteDue(ctx, time.Now(), 10)
	if err != nil {
		t.Fatalf("PromoteDue error: %v", err)
	}
	if len(due) != 1 || due[0] != jobID {
		t.Fatalf("promoted = %v, want [%v]", due, jobID)
	}
	// Promoted jobs leave the ZSET and appear in the ready stream.
	if got := scheduledCount(t, mr); got != 0 {
		t.Fatalf("scheduled after promote = %d, want 0", got)
	}
	entries, err := q.ReadGroup(ctx, "c", 10, time.Second)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 1 || entries[0].JobID != jobID {
		t.Fatalf("stream entries = %v, want [%v]", entries, jobID)
	}
}

func TestRedisPromoteDueExcludesFuture(t *testing.T) {
	q, _ := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	due := uuid.New()
	future := uuid.New()
	if err := q.ScheduleRetry(ctx, due, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("ScheduleRetry error: %v", err)
	}
	if err := q.ScheduleRetry(ctx, future, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("ScheduleRetry error: %v", err)
	}

	promoted, err := q.PromoteDue(ctx, time.Now(), 10)
	if err != nil {
		t.Fatalf("PromoteDue error: %v", err)
	}
	if len(promoted) != 1 || promoted[0] != due {
		t.Fatalf("promoted = %v, want [%v]", promoted, due)
	}
}

func TestRedisPromoteDueBatchLimit(t *testing.T) {
	q, mr := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	const total = 5
	ids := make([]uuid.UUID, total)
	for i := range ids {
		ids[i] = uuid.New()
		if err := q.ScheduleRetry(ctx, ids[i], time.Now().Add(-time.Second)); err != nil {
			t.Fatalf("ScheduleRetry %d error: %v", i, err)
		}
	}

	due, err := q.PromoteDue(ctx, time.Now(), 3)
	if err != nil {
		t.Fatalf("PromoteDue error: %v", err)
	}
	if len(due) != 3 {
		t.Fatalf("promoted batch = %d, want 3", len(due))
	}
	if got := scheduledCount(t, mr); got != 2 {
		t.Fatalf("remaining scheduled = %d, want 2", got)
	}
}

func TestRedisPromoteDueIdempotent(t *testing.T) {
	q, _ := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup error: %v", err)
	}
	jobID := uuid.New()
	if err := q.ScheduleRetry(ctx, jobID, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("ScheduleRetry error: %v", err)
	}
	if _, err := q.PromoteDue(ctx, time.Now(), 10); err != nil {
		t.Fatalf("first PromoteDue error: %v", err)
	}
	second, err := q.PromoteDue(ctx, time.Now(), 10)
	if err != nil {
		t.Fatalf("second PromoteDue error: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("second promote = %v, want empty (idempotent)", second)
	}
}

func TestRedisRemoveScheduled(t *testing.T) {
	q, mr := newRedisQueue(t)
	ctx := context.Background()
	jobID := uuid.New()
	if err := q.ScheduleRetry(ctx, jobID, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("ScheduleRetry error: %v", err)
	}
	if err := q.RemoveScheduled(ctx, jobID); err != nil {
		t.Fatalf("RemoveScheduled error: %v", err)
	}
	if got := scheduledCount(t, mr); got != 0 {
		t.Fatalf("scheduled after remove = %d, want 0", got)
	}
}

func TestRedisEnsureGroupIdempotent(t *testing.T) {
	q, _ := newRedisQueue(t)
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("first EnsureGroup error: %v", err)
	}
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("second EnsureGroup should be a no-op, got: %v", err)
	}
}

func TestRedisPing(t *testing.T) {
	q, _ := newRedisQueue(t)
	if err := q.Ping(context.Background()); err != nil {
		t.Fatalf("Ping error: %v", err)
	}
}
