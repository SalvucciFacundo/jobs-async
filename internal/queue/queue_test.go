package queue

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestPublishAndReadGroup(t *testing.T) {
	q := NewFake()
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
}

func TestReadGroupEmpty(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	q.EnsureGroup(ctx)
	entries, err := q.ReadGroup(ctx, "c", 10, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("ReadGroup error: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no entries, got %d", len(entries))
	}
}

func TestReadGroupNoGroup(t *testing.T) {
	q := NewFake()
	_, err := q.ReadGroup(context.Background(), "c", 10, 10*time.Millisecond)
	if err == nil {
		t.Fatal("ReadGroup before EnsureGroup must error")
	}
}

func TestAck(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	q.EnsureGroup(ctx)
	jobID := uuid.New()
	q.Publish(ctx, jobID)
	entries, _ := q.ReadGroup(ctx, "c", 10, time.Second)

	if err := q.Ack(ctx, entries[0].EntryID); err != nil {
		t.Fatalf("Ack error: %v", err)
	}
	if !q.IsAcked(entries[0].EntryID) {
		t.Error("entry should be acked")
	}
}

func TestClaimRecoversOwnedEntries(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	q.EnsureGroup(ctx)
	jobID := uuid.New()
	q.Publish(ctx, jobID)
	// consumer-1 reads and owns the entry but never acks.
	_, _ = q.ReadGroup(ctx, "consumer-1", 10, time.Second)

	// consumer-2 claims it via XAUTOCLAIM-like semantics.
	recovered, err := q.Claim(ctx, "consumer-2", time.Millisecond, 10)
	if err != nil {
		t.Fatalf("Claim error: %v", err)
	}
	if len(recovered) != 1 || recovered[0].JobID != jobID {
		t.Fatalf("claim recovered %v, want [%v]", recovered, jobID)
	}
	if q.OwnerOf(recovered[0].EntryID) != "consumer-2" {
		t.Errorf("entry should now be owned by consumer-2")
	}
}

func TestScheduleRetryAndPromoteDue(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	q.EnsureGroup(ctx)

	jobID := uuid.New()
	if err := q.ScheduleRetry(ctx, jobID, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("ScheduleRetry error: %v", err)
	}
	due, err := q.PromoteDue(ctx, time.Now(), 10)
	if err != nil {
		t.Fatalf("PromoteDue error: %v", err)
	}
	if len(due) != 1 || due[0] != jobID {
		t.Fatalf("promoted = %v, want [%v]", due, jobID)
	}
	// The promoted job is now in the ready stream.
	entries, _ := q.ReadGroup(ctx, "c", 10, time.Second)
	if len(entries) != 1 || entries[0].JobID != jobID {
		t.Fatalf("stream entries = %v, want [%v]", entries, jobID)
	}
}

func TestPromoteDueBatchLimit(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	q.EnsureGroup(ctx)
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()}
	for _, id := range ids {
		if err := q.ScheduleRetry(ctx, id, time.Now().Add(-time.Second)); err != nil {
			t.Fatalf("ScheduleRetry error: %v", err)
		}
	}
	due, err := q.PromoteDue(ctx, time.Now(), 3)
	if err != nil {
		t.Fatalf("PromoteDue error: %v", err)
	}
	if len(due) != 3 {
		t.Fatalf("promoted batch = %d, want 3", len(due))
	}
	if got := q.ScheduledCount(); got != 2 {
		t.Fatalf("remaining scheduled = %d, want 2", got)
	}
}

func TestPromoteDueExcludesFuture(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	q.EnsureGroup(ctx)
	due := uuid.New()
	future := uuid.New()
	q.ScheduleRetry(ctx, due, time.Now().Add(-time.Second))
	q.ScheduleRetry(ctx, future, time.Now().Add(time.Hour))

	promoted, err := q.PromoteDue(ctx, time.Now(), 10)
	if err != nil {
		t.Fatalf("PromoteDue error: %v", err)
	}
	if len(promoted) != 1 || promoted[0] != due {
		t.Fatalf("promoted = %v, want [%v]", promoted, due)
	}
}

func TestPromoteDueIdempotent(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	q.EnsureGroup(ctx)
	jobID := uuid.New()
	q.ScheduleRetry(ctx, jobID, time.Now().Add(-time.Second))

	q.PromoteDue(ctx, time.Now(), 10)
	// Second promote must find nothing new (already removed from ZSET).
	second, err := q.PromoteDue(ctx, time.Now(), 10)
	if err != nil {
		t.Fatalf("PromoteDue error: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("second promote = %v, want empty (idempotent)", second)
	}
}

func TestEnsureGroupIdempotent(t *testing.T) {
	q := NewFake()
	ctx := context.Background()
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("first EnsureGroup error: %v", err)
	}
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatalf("second EnsureGroup should be a no-op, got: %v", err)
	}
}
