// Package scheduler promotes due scheduled jobs from the retry ZSET to the
// ready stream in bounded batches on a fixed interval, until canceled.
package scheduler

import (
	"context"
	"log/slog"
	"time"

	"jobs-async/internal/queue"
)

// Scheduler moves due jobs out of the delayed-retry ZSET and into the ready
// stream. It runs a single ticker-driven goroutine and honors context
// cancellation: once canceled it performs no further promotions.
type Scheduler struct {
	queue  queue.Queue
	logger *slog.Logger
}

// New returns a Scheduler that promotes due jobs through q.
func New(q queue.Queue, logger *slog.Logger) *Scheduler {
	return &Scheduler{queue: q, logger: logger}
}

// Run promotes due jobs in batches of batchSize every interval until ctx is
// canceled. A non-positive interval or batch size is invalid and stops the
// scheduler immediately. Errors are logged and the loop continues.
func (s *Scheduler) Run(ctx context.Context, interval time.Duration, batchSize int) {
	if interval <= 0 {
		s.logger.Error("scheduler interval must be positive", "interval", interval)
		return
	}
	if batchSize <= 0 {
		s.logger.Error("scheduler batch size must be positive", "batch", batchSize)
		return
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.promote(ctx, batchSize)
		}
	}
}

// promote moves up to batchSize due jobs from the ZSET to the ready stream.
func (s *Scheduler) promote(ctx context.Context, batchSize int) {
	due, err := s.queue.PromoteDue(ctx, time.Now(), batchSize)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error("promote due failed", "error", err)
		}
		return
	}
	if len(due) > 0 {
		s.logger.Info("promoted due jobs", "count", len(due), "batch", batchSize)
	}
}
