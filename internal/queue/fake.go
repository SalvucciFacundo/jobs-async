package queue

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Fake is a deterministic, concurrency-safe in-memory Queue used by unit
// tests. It mirrors Redis Streams (ready) + ZSET (scheduled) semantics.
type Fake struct {
	mu        sync.Mutex
	ready     []StreamEntry
	scheduled map[uuid.UUID]time.Time
	acked     map[string]bool
	owners    map[string]string
	group     bool
	seq       int
	notify    chan struct{}
}

// NewFake returns an empty fake queue.
func NewFake() *Fake {
	return &Fake{
		scheduled: map[uuid.UUID]time.Time{},
		acked:     map[string]bool{},
		owners:    map[string]string{},
		notify:    make(chan struct{}),
	}
}

// EnsureGroup is idempotent; reads require a group to exist first.
func (f *Fake) EnsureGroup(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.group = true
	return nil
}

// Publish adds a ready entry to the stream.
func (f *Fake) Publish(_ context.Context, jobID uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.group {
		return errors.New("queue group not created")
	}
	f.seq++
	id := fmt.Sprintf("%d-0", f.seq)
	f.ready = append(f.ready, StreamEntry{EntryID: id, JobID: jobID})
	f.wakeLocked()
	return nil
}

// ReadGroup delivers new (never-delivered) entries to consumer, matching
// XREADGROUP ">" semantics. It blocks briefly when the stream is empty.
func (f *Fake) ReadGroup(ctx context.Context, consumer string, batch int, block time.Duration) ([]StreamEntry, error) {
	var timerC <-chan time.Time
	if block > 0 {
		timer := time.NewTimer(block)
		defer timer.Stop()
		timerC = timer.C
	}

	for {
		f.mu.Lock()
		if !f.group {
			f.mu.Unlock()
			return nil, errors.New("queue group not created")
		}
		var out []StreamEntry
		for _, e := range f.ready {
			if f.acked[e.EntryID] {
				continue
			}
			if _, owned := f.owners[e.EntryID]; owned {
				continue
			}
			out = append(out, e)
			if len(out) == batch {
				break
			}
		}
		if len(out) > 0 {
			for _, e := range out {
				f.owners[e.EntryID] = consumer
			}
			f.mu.Unlock()
			return out, nil
		}
		notify := f.notify
		f.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timerC:
			return nil, nil
		case <-notify:
		}
	}
}

// Ack marks an entry as processed.
func (f *Fake) Ack(_ context.Context, entryID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acked[entryID] = true
	delete(f.owners, entryID)
	return nil
}

// Claim reassigns unacked entries owned by other consumers to consumer,
// mirroring XAUTOCLAIM.
func (f *Fake) Claim(_ context.Context, consumer string, _ time.Duration, batch int) ([]StreamEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []StreamEntry
	for _, e := range f.ready {
		if f.acked[e.EntryID] {
			continue
		}
		owner, owned := f.owners[e.EntryID]
		if owned && owner == consumer {
			continue
		}
		f.owners[e.EntryID] = consumer
		out = append(out, e)
		if len(out) == batch {
			break
		}
	}
	return out, nil
}

// ScheduleRetry stores a job in the scheduled ZSET keyed by next_run.
func (f *Fake) ScheduleRetry(_ context.Context, jobID uuid.UUID, nextRun time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scheduled[jobID] = nextRun
	return nil
}

// PromoteDue publishes due scheduled jobs to the ready stream (up to batch)
// and removes them from the ZSET. Idempotent: already-promoted jobs are gone.
func (f *Fake) PromoteDue(_ context.Context, now time.Time, batch int) ([]uuid.UUID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.group {
		return nil, errors.New("queue group not created")
	}
	var due []uuid.UUID
	for id, at := range f.scheduled {
		if !at.After(now) {
			due = append(due, id)
		}
	}
	sort.Slice(due, func(i, k int) bool { return due[i].String() < due[k].String() })
	if len(due) > batch {
		due = due[:batch]
	}
	for _, id := range due {
		delete(f.scheduled, id)
		f.seq++
		f.ready = append(f.ready, StreamEntry{EntryID: fmt.Sprintf("%d-0", f.seq), JobID: id})
	}
	if len(due) > 0 {
		f.wakeLocked()
	}
	return due, nil
}

// RemoveScheduled removes a job from the scheduled ZSET.
func (f *Fake) RemoveScheduled(_ context.Context, jobID uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.scheduled, jobID)
	return nil
}

// Ping always succeeds for the fake.
func (f *Fake) Ping(context.Context) error { return nil }

// IsAcked reports whether an entry has been acked (test helper).
func (f *Fake) IsAcked(entryID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.acked[entryID]
}

// OwnerOf reports the consumer currently owning an entry (test helper).
func (f *Fake) OwnerOf(entryID string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.owners[entryID]
}

// ScheduledCount reports the number of entries in the scheduled ZSET.
func (f *Fake) ScheduledCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.scheduled)
}

// wakeLocked notifies blocked readers that new data may be available.
func (f *Fake) wakeLocked() {
	close(f.notify)
	f.notify = make(chan struct{})
}
