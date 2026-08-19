## Exploration: jobs-async

### Current State
The project is new: `spec.md` defines a resilient asynchronous job processor, while `openspec/config.yaml` establishes strict TDD, Go standard testing, Go 1.26.5, Redis, PostgreSQL, React/Vite/Tailwind, SSE, Prometheus metrics, and port 8080. There is no application code or `go.mod` yet.

The P2 Event Pipeline is the relevant implementation reference. It uses `cmd/event-pipeline/main.go` for wiring and graceful shutdown, `internal/worker` for cancellable workers plus a live-resize supervisor, `internal/sse` for bounded client queues and replay/live fan-out, `internal/httpapi` with `http.ServeMux` method routes, and `internal/web` with `//go:embed`. Its Dockerfile builds React, copies the generated assets into the Go embed package, builds with CGO disabled, and runs from `scratch`.

### Affected Areas
- `cmd/jobs-async/main.go` — configuration, signal handling, dependency wiring, HTTP lifecycle, worker/scheduler startup, and graceful shutdown.
- `internal/config/` — `REDIS_URL`, `DATABASE_URL`, `JOB_WORKERS`, `MAX_RETRIES`, port, backoff and visibility settings.
- `internal/jobs/` — domain model, state transitions, retry policy, and failure classification.
- `internal/store/` — PostgreSQL repository, idempotent creation, atomic claims/transitions, and list filtering.
- `internal/queue/` — Redis Streams producer/consumer and a delayed-job ZSET scheduler; Redis Streams is preferred over a custom list protocol.
- `internal/worker/` — cancellable worker loop, bounded concurrency, retry/DLQ handling, and supervisor resize behavior.
- `internal/scheduler/` — promotes due jobs from the ZSET into the ready stream without sleeping inside workers.
- `internal/sse/` — job-event hub based on the P2 bounded queue/replay pattern, with job snapshots/events as the payload.
- `internal/httpapi/` — `POST /jobs`, `GET /jobs/{id}`, filtered `GET /jobs?status=`, `GET /api/jobs/stream`, failure-demo endpoint, `/healthz`, and `/metrics`.
- `web/` and `internal/web/` — React dashboard, EventSource hook, Vite output, and embedded static assets.
- `migrations/` — versioned PostgreSQL schema reviewed separately from application code; the database skill explicitly requires an external migration tool and human review.
- `Dockerfile`, `go.mod`, `README.md` — P2-compatible build, dependency, deployment, and demonstration documentation.

### Approaches
1. **Redis Streams with consumer groups and a delayed ZSET (recommended)** — publish ready jobs to a stream, let workers claim via `XREADGROUP`, recover abandoned work with `XAUTOCLAIM`, acknowledge only after durable state transition, and store future retries in `jobs:scheduled` scored by Unix milliseconds.
   - Pros: matches P2 conventions; native pending-entry recovery; explicit acknowledgement; observable consumer groups; no custom reliable-queue recovery scan; scheduled retries do not occupy workers.
   - Cons: more Redis primitives than a list; requires a scheduler and a clear stream/group naming strategy; Redis/Postgres consistency still needs reconciliation.
   - Effort: Medium

2. **Redis list with `LMOVE` and a processing list (BullMQ-style simple queue)** — move jobs from ready to processing, remove them on acknowledgement, and periodically recover stale processing entries.
   - Pros: small conceptual surface; `LMOVE` supports atomic movement; easy to demonstrate as a reliable queue.
   - Cons: recovery requires leases and list scans or auxiliary indexes; duplicate/recovery races are easier to introduce; weaker observability than pending stream entries; diverges from the already-proven P2 queue machinery.
   - Effort: Medium/High

3. **Worker-local sleep for retries** — after failure, calculate exponential delay and sleep before retrying in the same worker.
   - Pros: simplest implementation and easy demo.
   - Cons: consumes a worker slot during delay, reduces throughput, delays shutdown unless sleep is context-aware, and loses scheduled work locality on restart.
   - Effort: Low

4. **ZSET scheduling for retries (recommended)** — persist `next_run_at`, add the job ID to a ZSET, and have a cancellable scheduler atomically promote due IDs to the ready stream. A worker is released immediately after failure.
   - Pros: workers remain available; restart-safe; `next_run_at` is inspectable through the API; naturally supports jitter and future priorities.
   - Cons: requires scheduler polling/notification and idempotent promotion; Redis and PostgreSQL updates must be designed for crash recovery.
   - Effort: Medium

5. **Fixed workers from `JOB_WORKERS`** — start a static number of goroutines at boot.
   - Pros: minimal lifecycle code and predictable resource use.
   - Cons: no live demo of concurrency control; scale changes require restart; does not reuse P2's supervisor.
   - Effort: Low

6. **Supervisor with live resize (recommended)** — reuse P2's ownership model: supervisor owns worker contexts, serializes resize requests, starts workers up to a target, cancels newest workers when shrinking, and waits for all exits.
   - Pros: proven project convention; demonstrates bounded concurrency and graceful cancellation; supports operational tuning without restart.
   - Cons: extra control-plane and HTTP surface; resize semantics must not interrupt a claimed job without making it recoverable.
   - Effort: Medium

### Recommendation
Use Redis Streams for the ready queue and a ZSET for delayed retries. Streams provide the strongest fit for P2's existing consumer-group, pending-entry, and recovery conventions; `XAUTOCLAIM` gives a first-class answer to worker crashes. The scheduler should use a short context-aware ticker, promote due IDs in bounded batches, and tolerate duplicate promotions because PostgreSQL/Redis operations must be idempotent.

Model the job lifecycle in PostgreSQL as the source of truth. `POST /jobs` should accept an optional `Idempotency-Key`, validate and bound the payload, and insert with a unique constraint. On conflict, return the existing job (or `409` for a conflicting payload, depending on the API contract). The insert and idempotency record are atomic in PostgreSQL, but the subsequent Redis publish is not part of that transaction. Therefore, the design MUST include a reconciliation path (for example, a `queued_at`/`published_at` marker and a periodic outbox-like republisher) so a process crash between commit and `XADD` cannot strand a pending job.

Worker claims and transitions should be conditional updates, for example `UPDATE jobs SET status='running', attempts=attempts+1, ... WHERE id=$1 AND status='pending'`, with the affected-row count determining ownership. Completion/failure transitions must likewise include the expected current status and attempt. A retry records `next_run_at`, status `pending` (or an explicit `scheduled` state if the API needs to distinguish it), and the error; exhausted retries set `status='dlq'` and retain the final error. `failed` should mean a retryable failure awaiting scheduling only if that distinction is intentionally exposed; otherwise keep public states unambiguous.

Proposed PostgreSQL schema (to be reviewed and implemented as a versioned migration):

```sql
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    status            TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'dlq')),
    attempts          INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_retries       INTEGER NOT NULL DEFAULT 5 CHECK (max_retries >= 0),
    next_run_at       TIMESTAMPTZ,
    idempotency_key   TEXT,
    payload           JSONB NOT NULL,
    error             TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,
    last_heartbeat_at TIMESTAMPTZ,
    published_at      TIMESTAMPTZ
);

CREATE UNIQUE INDEX jobs_idempotency_key_uidx
    ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX jobs_status_next_run_idx ON jobs (status, next_run_at);
CREATE INDEX jobs_created_at_idx ON jobs (created_at DESC);
```

The API should expose `POST /jobs`, `GET /jobs/{id}`, `GET /jobs?status=<allowlisted-status>`, `GET /api/jobs/stream`, and a clearly demo-scoped failure endpoint such as `POST /jobs/{id}/fail` that marks the payload as forced-failure before enqueueing. SSE events should contain real job IDs and state/attempt/backoff data only; the frontend must not fabricate rows. The dashboard can follow P2's EventSource hook and connection indicator, with a job table, enqueue form, status filter, retry/DLQ visibility, and a failure button.

For the frontend visual direction, choose the Industrial anchor: pitch-black surface, one semantic signal palette (green success, amber retry, red failure), monospace typography, flat 1px borders, and tabular numerics. The differentiator should be a live attempt/backoff timeline per job rather than decorative content. This is appropriate for an operational resilience dashboard while preserving the frontend skill's requirements: real server data, standard action labels, and no fabricated demo rows.

Recommended package layout:

```text
cmd/jobs-async/main.go
internal/config/
internal/jobs/
internal/store/
internal/queue/
internal/scheduler/
internal/worker/
internal/sse/
internal/httpapi/
internal/metrics/
internal/web/embed.go
web/src/{components,hooks,types}.ts
migrations/
Dockerfile
go.mod
```

Keep `cmd` limited to wiring and lifecycle. Keep database and Redis interfaces small so unit tests can use fakes; add integration tests with testcontainers or equivalent before claiming crash-recovery guarantees, because the current config explicitly has integration tests disabled. Use `context.Context` on every Redis/DB operation, context-aware timers, bounded scheduler/worker channels, and tests with `-race`; every goroutine must have an owner, cancellation path, and wait point.

### Risks
- PostgreSQL commit followed by Redis publish is not atomic; without reconciliation, jobs can remain `pending` forever.
- Redis ZSET promotion and stream publication can be duplicated around crashes; consumers and database transitions must be idempotent.
- A worker crash after processing but before acknowledging can produce duplicate side effects; the demo processor must be idempotent, and real handlers need an idempotency boundary.
- `running` jobs need stale-lease recovery after worker/process failure; `XAUTOCLAIM` handles the stream entry, but PostgreSQL status reconciliation must also be defined.
- Live resize can cancel workers holding claimed jobs; cancellation must leave work recoverable and must not acknowledge incomplete jobs.
- SSE clients are slow consumers; reuse bounded queues and disconnect/reconnect behavior from P2 rather than allowing unbounded memory growth.
- The proposed schema is a design baseline, not production-final DDL; indexes, retention, payload limits, and migration tooling require human review against expected volume and access patterns.
- A full implementation may exceed the 400-line review budget; task planning should forecast this and split delivery into reviewable units if needed.

### Ready for Proposal
Yes. The core architecture is sufficiently constrained: Redis Streams plus a delayed ZSET, PostgreSQL as job-state authority with conditional transitions, a P2-style resizable supervisor, and an embedded Industrial React dashboard. The proposal should explicitly include the publish-gap reconciliation mechanism, stale-running recovery, side-effect idempotency boundary, and the integration-test plan before implementation begins.
