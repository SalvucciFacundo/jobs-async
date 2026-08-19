package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"jobs-async/internal/config"
	"jobs-async/internal/jobs"
	"jobs-async/internal/queue"
	"jobs-async/internal/store"
)

const (
	// defaultBatchSize is the maximum entries read per stream call.
	defaultBatchSize = 10
	// defaultBlockDuration is how long a worker blocks waiting for entries.
	defaultBlockDuration = 5 * time.Second
)

// Options configures the worker loop.
type Options struct {
	// BatchSize caps entries read per stream call.
	BatchSize int
	// BlockDuration is how long ReadGroup blocks on an empty stream.
	BlockDuration time.Duration
	// ClaimMinIdle is the minimum idle time before an abandoned entry is
	// reclaimable via XAUTOCLAIM. Defaults to the configured visibility.
	ClaimMinIdle time.Duration
	// OnTransition, when set, is invoked with the job after each durable
	// state transition (succeeded, retry, or dlq). It lets callers broadcast
	// the live state change (e.g. to the SSE hub). It must not block the
	// worker loop for long.
	OnTransition func(job *jobs.Job)
}

func (o Options) withDefaults() Options {
	if o.BatchSize <= 0 {
		o.BatchSize = defaultBatchSize
	}
	if o.BlockDuration <= 0 {
		o.BlockDuration = defaultBlockDuration
	}
	if o.ClaimMinIdle <= 0 {
		o.ClaimMinIdle = config.DefaultXAutoclaimVisibility
	}
	return o
}

// Worker is one processing loop over the ready stream. It claims jobs with a
// conditional DB update (Redis is transport), processes them through the
// Handler, and acknowledges the stream entry only after the state change is
// durable in the store. On cancellation it stops without ACKing, leaving the
// entry pending for XAUTOCLAIM recovery.
type Worker struct {
	store   store.Store
	queue   queue.Queue
	handler Handler
	name    string
	logger  *slog.Logger
	opts    Options
}

// NewWorker returns a worker with the given consumer name and options.
func NewWorker(st store.Store, q queue.Queue, h Handler, name string, logger *slog.Logger, opts Options) *Worker {
	opts = opts.withDefaults()
	return &Worker{
		store:   st,
		queue:   q,
		handler: h,
		name:    name,
		logger:  logger,
		opts:    opts,
	}
}

// Run executes the worker loop until ctx is canceled. It first reclaims
// abandoned entries (claim-before-read), then reads new entries from the
// stream.
func (w *Worker) Run(ctx context.Context) {
	if !w.recoverClaims(ctx) {
		return
	}
	for {
		entries, err := w.queue.ReadGroup(ctx, w.name, w.opts.BatchSize, w.opts.BlockDuration)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			w.logger.Error("read group failed", "worker", w.name, "error", err)
			continue
		}
		for _, entry := range entries {
			if !w.processEntry(ctx, entry) {
				return
			}
		}
	}
}

// recoverClaims reclaims abandoned stream entries via XAUTOCLAIM semantics
// and processes them. It returns false when the worker must stop.
func (w *Worker) recoverClaims(ctx context.Context) bool {
	entries, err := w.queue.Claim(ctx, w.name, w.opts.ClaimMinIdle, w.opts.BatchSize)
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Warn("recovery claim failed", "worker", w.name, "error", err)
		}
		return ctx.Err() == nil
	}
	for _, entry := range entries {
		if !w.processEntry(ctx, entry) {
			return false
		}
	}
	return true
}

// processEntry handles one stream entry end-to-end. It returns false when the
// worker must stop (context canceled), true otherwise. The entry is acked only
// after a durable store transition; on cancellation it is left for recovery.
func (w *Worker) processEntry(ctx context.Context, entry queue.StreamEntry) bool {
	claimed, err := w.store.Claim(ctx, entry.JobID, w.name)
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("claim failed", "job_id", entry.JobID, "error", err)
		}
		return ctx.Err() == nil
	}
	if !claimed {
		// Already claimed or terminal; the transport entry is obsolete.
		w.ack(ctx, entry.EntryID)
		return true
	}

	job, err := w.store.Get(ctx, entry.JobID)
	if err != nil {
		w.logger.Error("load job failed", "job_id", entry.JobID, "error", err)
		return true // no ack; the entry stays pending for recovery
	}

	if err := w.handler.Process(ctx, job); err != nil {
		if ctx.Err() != nil {
			return false // canceled mid-processing: no ack, recovery owns it
		}
		return w.handleFailure(ctx, entry, job, err)
	}
	if ctx.Err() != nil {
		return false
	}
	return w.handleSuccess(ctx, entry, job)
}

// handleSuccess records the durable succeeded transition before acking.
func (w *Worker) handleSuccess(ctx context.Context, entry queue.StreamEntry, job *jobs.Job) bool {
	now := time.Now()
	ok, err := w.store.Transition(ctx, job.ID, jobs.Running, jobs.Succeeded, store.TransitionMeta{
		FinishedAt: &now,
	})
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("transition to succeeded failed", "job_id", job.ID, "error", err)
		}
		return ctx.Err() == nil
	}
	if !ok {
		// Another path already moved the job; the entry is obsolete.
		w.logger.Warn("transition to succeeded lost race", "job_id", job.ID, "worker", w.name)
		w.ack(ctx, entry.EntryID)
		return true
	}
	w.ack(ctx, entry.EntryID)
	w.notify(ctx, job.ID)
	return true
}

// notify reloads the job from the store after a durable transition and invokes
// the OnTransition callback so live consumers (e.g. the SSE hub) observe the
// resulting state. A failed reload or a nil callback is non-fatal.
func (w *Worker) notify(ctx context.Context, jobID uuid.UUID) {
	if w.opts.OnTransition == nil {
		return
	}
	job, err := w.store.Get(ctx, jobID)
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Warn("reload job for notification failed", "job_id", jobID, "error", err)
		}
		return
	}
	w.opts.OnTransition(job)
}

// handleFailure records the failure durably, schedules a retry or leaves the
// job in the DLQ per NextAction, and ack the entry last.
func (w *Worker) handleFailure(ctx context.Context, entry queue.StreamEntry, job *jobs.Job, err error) bool {
	action, ferr := w.store.Fail(ctx, job.ID, jobs.Running, err.Error())
	if ferr != nil {
		if ctx.Err() == nil {
			w.logger.Error("recording failure failed", "job_id", job.ID, "error", ferr)
		}
		return ctx.Err() == nil
	}
	if action.Retry {
		if serr := w.queue.ScheduleRetry(ctx, job.ID, action.NextRun); serr != nil {
			if ctx.Err() == nil {
				w.logger.Error("scheduling retry failed", "job_id", job.ID, "error", serr)
			}
			// No ack: the entry stays pending so the job is not lost.
			return ctx.Err() == nil
		}
	}
	w.ack(ctx, entry.EntryID)
	w.notify(ctx, job.ID)
	return true
}

// ack acknowledges a stream entry after its durable transition.
func (w *Worker) ack(ctx context.Context, entryID string) {
	if err := w.queue.Ack(ctx, entryID); err != nil && ctx.Err() == nil {
		w.logger.Warn("ack failed", "worker", w.name, "entry_id", entryID, "error", err)
	}
}
