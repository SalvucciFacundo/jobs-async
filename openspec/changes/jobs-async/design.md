# Design: Async Job Processor

## Technical Approach

PostgreSQL is the source of truth for job state; Redis Streams is the transport for ready jobs; a ZSET holds delayed retries. Workers claim via conditional DB update, not stream read — this inverts P2 (where stream dispatch is the claim) because job state must survive Redis loss. The scheduler promotes due ZSET entries to the stream in bounded batches. A reconciliation loop closes the publish gap between DB commit and XADD. SSE fans out DB-sourced snapshots, not stream entries. Frontend is React+Vite+TS+Tailwind Industrial, embedded via `//go:embed`.

## Architecture Decisions

| Decision | Options | Choice | Rationale |
|---|---|---|---|
| Claim atomicity | Stream-first vs DB-first | **DB-first**: `UPDATE...WHERE status='pending'` is the claim; XACK follows | DB is authoritative; conditional update is naturally idempotent; XAUTOCLAIM recovers transport, not state |
| Publish-gap reconciliation | Threshold | **5s default**, configurable via `PUBLISH_GAP_THRESHOLD` | Balances latency vs reconciliation load; short enough for demo, long enough to avoid false positives |
| XAUTOCLAIM visibility | vs max job duration | **3× max expected job duration** (default 90s with 30s job timeout) | Covers processing + GC pause + network blip; too short causes premature re-claim, too long delays recovery |
| SSE client queue | Size | **256 events** (P2 default), disconnect on overflow | Proven bound; demo has low event rate; overflow = client too slow, reconnect is correct response |
| Retry delay | Formula | **`base * 2^(attempt-1)` + 100ms jitter**, capped at 30s | 1s, 2s, 4s, 8s, 16s, 30s; jitter prevents thundering herd on retries |
| Force-fail flag | Column vs payload | **`force_fail` boolean column** | Cleaner than payload mutation; queryable; scoped to demo |
| Stream entry payload | Full job vs ID-only | **ID-only** (`job_id=<uuid>`) | Avoids dual-write inconsistency; worker reads DB after claim; single source of truth |
| Replay on SSE connect | Redis XRANGE vs DB | **DB query** (last N jobs by `updated_at DESC`) | Stream entries are ACK'd and gone; DB has the full history |

## Data Flow

### Enqueue (POST /jobs)
```
Client → httpapi → store.CreateJob() [INSERT, published_at=NULL]
                  → queue.Publish(ctx, jobID) [XADD jobs:ready * job_id <id>]
                  → store.MarkPublished(ctx, jobID) [UPDATE published_at=now()]
      ← 201 {job}
```

### Worker Claim & Process
```
queue.ReadGroup(ctx) → {streamID, jobID}
store.Claim(ctx, jobID, workerName) [UPDATE SET status='running', attempts+=1,
  started_at=now(), last_heartbeat_at=now(), worker_name=<name>
  WHERE id=<id> AND status='pending' AND attempts < max_retries]
  → affected=0? XACK and skip (already claimed / terminal)
handler.Process(ctx, job) → success or error
  success → store.Transition(ctx, id, 'running', 'succeeded', {finished_at})
            queue.Ack(ctx, streamID)
  error   → store.Fail(ctx, id, 'running', errMsg) → returns NextAction
            retry:    XADD ZSET jobs:scheduled <next_run_at> <id>
            dlq:      no ZSET action
            queue.Ack(ctx, streamID)
```

### Scheduler (ticker, context-aware)
```
ticker fires → queue.PromoteDue(ctx, batchSize)
  [ZRANGEBYSCORE jobs:scheduled -inf <now> LIMIT 0 <batch>]
  for each id: queue.Publish(ctx, id) [XADD jobs:ready]
               queue.RemoveScheduled(ctx, id) [ZREM jobs:scheduled <id>]
```

### Reconciliation (ticker, longer interval)
```
ticker fires →
  publish-gap: store.ReconcileUnpublished(ctx, threshold)
    [UPDATE jobs SET published_at=now()
     WHERE status='pending' AND published_at IS NULL
     AND created_at < now()-threshold RETURNING id]
    → for each: queue.Publish(ctx, id)
  stale-lease: store.ReconcileStaleRunning(ctx, visibilityTimeout)
    [UPDATE jobs SET status='pending', published_at=NULL
     WHERE status='running'
     AND last_heartbeat_at < now()-visibilityTimeout
     RETURNING id]
    → for each: queue.Publish(ctx, id)
```

### XAUTOCLAIM (worker startup + periodic)
```
worker.Run entry → queue.Claim(ctx, consumerName, minIdle, batch)
  → for each recovered entry: store.Claim(ctx, jobID, workerName)
    → affected=1: process normally
    → affected=0: XACK (already handled)
```

## File Changes

| File | Action | Description |
|---|---|---|
| `go.mod` | Create | Module `jobs-async`, Go 1.26.5 |
| `cmd/jobs-async/main.go` | Create | Wiring, signal handling, lifecycle (P2 pattern) |
| `internal/config/config.go` | Create | Env-driven config with validation |
| `internal/jobs/domain.go` | Create | Job struct, Status type, NextAction, retry delay |
| `internal/jobs/transitions.go` | Create | Allowed transitions table, validation |
| `internal/store/store.go` | Create | PostgreSQL repository, all conditional updates |
| `internal/store/scan.go` | Create | Row scanning helpers |
| `internal/queue/queue.go` | Create | Redis Streams + ZSET operations |
| `internal/scheduler/scheduler.go` | Create | Bounded-batch due-job promotion |
| `internal/worker/worker.go` | Create | Worker loop: claim → process → transition → ack |
| `internal/worker/supervisor.go` | Create | Live-resize pool owner (P2 pattern) |
| `internal/worker/handler.go` | Create | Demo processor with force-fail support |
| `internal/sse/hub.go` | Create | Bounded-queue fan-out with DB replay |
| `internal/httpapi/server.go` | Create | REST + SSE + metrics + health routes |
| `internal/httpapi/handlers.go` | Create | Request/response types, validation |
| `internal/metrics/metrics.go` | Create | Prometheus collectors |
| `internal/web/embed.go` | Create | `//go:embed dist` |
| `migrations/001_create_jobs.sql` | Create | Schema DDL |
| `web/` | Create | React Vite+TS+Tailwind dashboard |
| `Dockerfile` | Create | Multi-stage (P2 pattern) |
| `README.md` | Create | Setup, architecture diagram, demo guide |

## Interfaces / Contracts

### PostgreSQL Schema
```sql
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    status            TEXT NOT NULL CHECK (status IN
                      ('pending','running','succeeded','failed','dlq')),
    attempts          INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_retries       INTEGER NOT NULL DEFAULT 5 CHECK (max_retries >= 0),
    next_run_at       TIMESTAMPTZ,
    idempotency_key   TEXT,
    force_fail        BOOLEAN NOT NULL DEFAULT FALSE,
    payload           JSONB NOT NULL,
    error             TEXT,
    worker_name       TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,
    last_heartbeat_at TIMESTAMPTZ,
    published_at      TIMESTAMPTZ
);

CREATE UNIQUE INDEX jobs_idempotency_key_uidx
    ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX jobs_status_next_run_idx ON jobs (status, next_run_at)
    WHERE status IN ('pending', 'running');
CREATE INDEX jobs_status_updated_idx ON jobs (status, updated_at DESC);
CREATE INDEX jobs_created_at_idx ON jobs (created_at DESC);
```

### Package Interfaces
```go
// internal/store
type Store interface {
    CreateJob(ctx context.Context, j *jobs.Job) error
    GetJob(ctx context.Context, id uuid.UUID) (*jobs.Job, error)
    ListJobs(ctx context.Context, filter ListFilter) ([]*jobs.Job, error)
    Claim(ctx context.Context, id uuid.UUID, worker string) (bool, error)
    Transition(ctx context.Context, id uuid.UUID, from, to jobs.Status, meta TransitionMeta) (bool, error)
    FailJob(ctx context.Context, id uuid.UUID, errMsg string, nextAttempt int) (*jobs.NextAction, error)
    MarkPublished(ctx context.Context, id uuid.UUID) error
    ReconcileUnpublished(ctx context.Context, threshold time.Duration) ([]uuid.UUID, error)
    ReconcileStaleRunning(ctx context.Context, timeout time.Duration) ([]uuid.UUID, error)
    MarkForceFail(ctx context.Context, id uuid.UUID) (bool, error)
    RecentJobs(ctx context.Context, limit int) ([]*jobs.Job, error)
    Ping(ctx context.Context) error
}

// internal/queue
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

// internal/worker
type Handler interface {
    Process(ctx context.Context, j *jobs.Job) error
}
type Supervisor interface {
    Run(ctx context.Context)
    Resize(ctx context.Context, target int32) (desired, active int32, err error)
    Desired() int32
    Active() int32
}

// internal/scheduler
type Scheduler struct{} // Run(ctx, interval, batchSize) — single goroutine

// internal/sse
type Event struct {
    Kind string // "job" | "snapshot"
    Data string // JSON-encoded *jobs.Job
}
type Hub struct{} // Subscribe(ctx, lastID), Broadcast(Event), Unsubscribe, Close
```

### SSE Event Envelope
```json
{"kind": "job", "data": {"id": "...", "status": "running", "attempts": 2, "next_run_at": null, "error": null, "updated_at": "..."}}
```

## Testing Strategy

| Layer | What | Approach |
|---|---|---|
| Unit | Domain transitions, retry delay, config validation, request validation | Table-driven, no I/O |
| Unit | Store interface contract | Fake store implementing `Store` interface |
| Unit | Queue interface contract | Fake queue implementing `Queue` interface |
| Unit | Worker loop logic | Fake queue + fake store + fake handler |
| Unit | Supervisor resize | Fake worker function |
| Unit | SSE hub | In-memory subscribe/broadcast |
| Unit | HTTP handlers | `httptest` + fakes |
| Integration | Store against real PostgreSQL | testcontainers-go (disabled in config; separate build tag) |
| Integration | Queue against real Redis | testcontainers-go (disabled in config; separate build tag) |

## Threat Matrix

N/A — no routing, shell, subprocess, VCS/PR automation, executable-file classification, or process-integration boundary.

## Migration / Rollout

No migration required — greenfield project. Schema is additive only. Redis Streams and ZSET are ephemeral; pending jobs reconcile on restart.

## Open Questions

- [ ] `force_fail` column vs payload mutation — design chose column; confirm with user if schema purity matters more than query convenience
- [ ] Integration test build tag naming convention (`//go:build integration`) — confirm alignment with user's testcontainers preference
