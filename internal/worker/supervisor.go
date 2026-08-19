package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"jobs-async/internal/queue"
	"jobs-async/internal/store"
)

const (
	// MinWorkers and MaxWorkers mirror the config validation bounds.
	MinWorkers = 1
	MaxWorkers = 64

	// defaultRecoveryInterval is how often the supervisor runs XAUTOCLAIM.
	defaultRecoveryInterval = 30 * time.Second
	// defaultShutdownTimeout bounds how long the supervisor waits for workers
	// to drain after cancellation.
	defaultShutdownTimeout = 30 * time.Second
)

// SupervisorOptions configures a Supervisor.
type SupervisorOptions struct {
	// NamePrefix overrides the worker consumer-name prefix. Tests set it to a
	// deterministic value; production defaults to the hostname.
	NamePrefix string
	// RecoveryInterval is how often the supervisor reclaims abandoned stream
	// entries via XAUTOCLAIM.
	RecoveryInterval time.Duration
	// ShutdownTimeout bounds how long the supervisor waits for workers to
	// drain after cancellation.
	ShutdownTimeout time.Duration
	// Worker configures the worker loop of every managed worker.
	Worker Options
}

// Supervisor is the lifecycle owner of the worker pool. It tracks a desired
// target and the actually active count, starts workers until the target is
// reached, and cancels the newest workers (waiting for exit) when the target
// shrinks. All resize requests are serialized through a control channel
// consumed by Run. A dedicated recovery worker periodically reclaims abandoned
// stream entries via XAUTOCLAIM, independent of the pool size.
type Supervisor struct {
	store    store.Store
	queue    queue.Queue
	handler  Handler
	logger   *slog.Logger
	opts     SupervisorOptions
	prefix   string
	recovery *Worker

	target atomic.Int32
	active atomic.Int32
	seq    atomic.Int32

	mu      sync.Mutex
	workers map[string]*managedWorker
	order   []string

	control chan resizeReq
	done    chan struct{}
}

type managedWorker struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type resizeReq struct {
	target int32
	done   chan struct{}
}

// NewSupervisor creates a supervisor with zero workers and a recovery worker
// ready for XAUTOCLAIM. Call Run to start the control loop, then Resize to
// reach the desired pool size.
func NewSupervisor(st store.Store, q queue.Queue, h Handler, logger *slog.Logger, opts SupervisorOptions) *Supervisor {
	prefix := opts.NamePrefix
	if prefix == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "jobs-async"
		}
		prefix = host
	}
	if opts.RecoveryInterval <= 0 {
		opts.RecoveryInterval = defaultRecoveryInterval
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = defaultShutdownTimeout
	}

	return &Supervisor{
		store:    st,
		queue:    q,
		handler:  h,
		logger:   logger,
		opts:     opts,
		prefix:   prefix,
		recovery: NewWorker(st, q, h, prefix+"-recovery", logger, opts.Worker),
		workers:  map[string]*managedWorker{},
		control:  make(chan resizeReq),
		done:     make(chan struct{}),
	}
}

// Run starts the control loop and blocks until ctx is canceled. On
// cancellation it drains the worker pool within ShutdownTimeout. The periodic
// XAUTOCLAIM recovery loop runs alongside the control loop.
func (s *Supervisor) Run(ctx context.Context) {
	defer close(s.done)

	if err := s.queue.EnsureGroup(ctx); err != nil {
		s.logger.Error("ensure stream group failed", "error", err)
		return
	}

	recoveryDone := make(chan struct{})
	go func() {
		defer close(recoveryDone)
		s.recoveryLoop(ctx)
	}()

	for {
		select {
		case <-ctx.Done():
			s.shutdown()
			<-recoveryDone
			return
		case req := <-s.control:
			s.reconcile(ctx, req.target)
			close(req.done)
		}
	}
}

// Done is closed when Run returns.
func (s *Supervisor) Done() <-chan struct{} {
	return s.done
}

// Resize sets a new target and waits until the pool has reconciled to it.
// It returns the desired and active counts. Targets outside the bounds are
// rejected.
func (s *Supervisor) Resize(ctx context.Context, target int32) (int32, int32, error) {
	if target < MinWorkers || target > MaxWorkers {
		return s.target.Load(), s.active.Load(),
			fmt.Errorf("worker target must be within [%d, %d], got %d", MinWorkers, MaxWorkers, target)
	}
	s.target.Store(target)

	req := resizeReq{target: target, done: make(chan struct{})}
	select {
	case s.control <- req:
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
	select {
	case <-req.done:
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
	return s.target.Load(), s.active.Load(), nil
}

// Desired returns the current target count.
func (s *Supervisor) Desired() int32 { return s.target.Load() }

// Active returns the current active count.
func (s *Supervisor) Active() int32 { return s.active.Load() }

// WorkerNames returns the sorted consumer names of the active workers.
func (s *Supervisor) WorkerNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.workers))
	for name := range s.workers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// recoveryLoop reclaims abandoned stream entries on a fixed interval.
func (s *Supervisor) recoveryLoop(ctx context.Context) {
	ticker := time.NewTicker(s.opts.RecoveryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.recovery.recoverClaims(ctx) {
				return
			}
		}
	}
}

func (s *Supervisor) reconcile(ctx context.Context, target int32) {
	for s.active.Load() < target {
		s.startWorker(ctx)
	}
	for s.active.Load() > target {
		s.stopNewest(ctx)
	}
}

func (s *Supervisor) startWorker(ctx context.Context) {
	name := s.nextName()
	wctx, cancel := context.WithCancel(ctx)
	w := &managedWorker{cancel: cancel, done: make(chan struct{})}

	s.mu.Lock()
	s.workers[name] = w
	s.order = append(s.order, name)
	s.mu.Unlock()

	go func() {
		defer close(w.done)
		NewWorker(s.store, s.queue, s.handler, name, s.logger, s.opts.Worker).Run(wctx)
	}()

	select {
	case <-ctx.Done():
		cancel()
		<-w.done
		s.removeWorker(name)
	default:
		s.active.Add(1)
	}
}

func (s *Supervisor) stopNewest(ctx context.Context) {
	s.mu.Lock()
	if len(s.order) == 0 {
		s.mu.Unlock()
		return
	}
	last := len(s.order) - 1
	name := s.order[last]
	w := s.workers[name]
	s.order = s.order[:last]
	delete(s.workers, name)
	s.mu.Unlock()

	w.cancel()
	select {
	case <-w.done:
		s.active.Add(-1)
	case <-ctx.Done():
	}
}

// shutdown cancels every worker and waits for them to exit within
// ShutdownTimeout.
func (s *Supervisor) shutdown() {
	s.mu.Lock()
	workers := make([]*managedWorker, 0, len(s.workers))
	for _, w := range s.workers {
		workers = append(workers, w)
	}
	s.workers = map[string]*managedWorker{}
	s.order = nil
	s.mu.Unlock()

	for _, w := range workers {
		w.cancel()
	}

	timer := time.NewTimer(s.opts.ShutdownTimeout)
	defer timer.Stop()
	for _, w := range workers {
		select {
		case <-w.done:
		case <-timer.C:
			s.logger.Warn("worker drain exceeded shutdown timeout", "remaining", len(workers))
			s.active.Store(0)
			return
		}
	}
	s.active.Store(0)
}

func (s *Supervisor) removeWorker(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workers, name)
	for i, n := range s.order {
		if n == name {
			s.order = append(s.order[:i], s.order[i+1:]...)
			break
		}
	}
}

func (s *Supervisor) nextName() string {
	n := s.seq.Add(1)
	return fmt.Sprintf("%s-%d-%s", s.prefix, n, randHex(4))
}

func randHex(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		panic(err) // crypto/rand failure is unrecoverable
	}
	return hex.EncodeToString(buf)
}
