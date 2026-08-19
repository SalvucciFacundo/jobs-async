# Proposal: Async Job Processor

## Intent

Build a resilient asynchronous job processing system that demonstrates retries, exponential backoff, dead-letter queues, idempotency, and bounded concurrency. The system must survive crashes without losing jobs and provide a live operational dashboard. This is P3 in the portfolio, reusing proven patterns from P2 (Event Pipeline).

## Scope

### In Scope
- Redis Streams queue with consumer groups (`XADD`/`XREADGROUP`/`XACK`/`XAUTOCLAIM`)
- Delayed-retry ZSET with `next_run_at` scheduling (workers released immediately on failure)
- PostgreSQL as source of truth: conditional state transitions, idempotency key, attempt tracking
- Publish-gap reconciliation (pending jobs not yet in Redis get republished)
- Supervisor with live-resize worker pool (P2 pattern)
- REST API: `POST /jobs`, `GET /jobs/{id}`, `GET /jobs?status=`, `POST /jobs/{id}/fail`
- SSE endpoint `GET /api/jobs/stream` with bounded client queues (P2 pattern)
- Prometheus metrics: jobs by state, worker utilization
- React Industrial dashboard: live job table, enqueue form, fail button, status filter
- Dockerfile multi-stage (build golang-alpine + runtime scratch), port 8080, Dokploy deploy

### Out of Scope
- Priority queues (`high`/`normal`) — deferred
- Rate limiting (jobs/sec) — deferred
- External migration tooling review — human-reviewed separately
- Integration tests with testcontainers — disabled in config; unit tests with fakes only

## Capabilities

> Contract between proposal and specs phases. Each new capability becomes `openspec/specs/<name>/spec.md`.

### New Capabilities
- `job-lifecycle`: State machine (pending/running/succeeded/failed/dlq), idempotent creation, conditional transitions, retry policy, DLQ promotion, publish-gap and stale-lease reconciliation
- `job-queue`: Redis Streams producer/consumer with consumer groups, delayed-retry ZSET, context-aware scheduler promoting due jobs in bounded batches
- `job-worker`: Cancellable worker loop, bounded concurrency, supervisor with live resize, graceful shutdown, crash-safe claim semantics
- `job-api`: REST endpoints, SSE fan-out hub with bounded queues and replay, Prometheus metrics, `/healthz`, idempotency-key handling
- `job-dashboard`: React Vite+TS+Tailwind Industrial theme, EventSource hook, job table with attempt/backoff timeline, enqueue form, fail button, status filter, connection indicator

### Modified Capabilities
None (greenfield project).

## Approach

Redis Streams for ready queue + ZSET for delayed retries. PostgreSQL owns job state with conditional `UPDATE ... WHERE status=$expected` transitions. A short-ticker scheduler promotes due ZSET entries to the stream. Workers acknowledge only after durable DB transition. `XAUTOCLAIM` recovers abandoned entries after crashes. Supervisor reuses P2's ownership model for live resize. SSE reuses P2's bounded-queue hub. Frontend embeds via `//go:embed` after Vite build.

## Affected Areas

| Area | Impact | Description |
|------|--------|-------------|
| `cmd/jobs-async/main.go` | New | Wiring, signal handling, lifecycle |
| `internal/config/` | New | Env-driven configuration |
| `internal/jobs/` | New | Domain model, state transitions, retry policy |
| `internal/store/` | New | PostgreSQL repository, atomic claims |
| `internal/queue/` | New | Redis Streams + ZSET scheduler |
| `internal/worker/` | New | Worker loop, supervisor |
| `internal/scheduler/` | New | Due-job promotion |
| `internal/sse/` | New | SSE hub (P2 pattern) |
| `internal/httpapi/` | New | REST + SSE + metrics routes |
| `internal/metrics/` | New | Prometheus collectors |
| `internal/web/` | New | `go:embed` for static assets |
| `web/` | New | React Vite+TS+Tailwind dashboard |
| `migrations/` | New | Versioned PostgreSQL schema |
| `Dockerfile` | New | Multi-stage build |

## Risks

| Risk | Likelihood | Mitigation |
|------|------------|------------|
| Postgres commit + Redis publish not atomic → stranded pending jobs | High | Reconciliation loop: periodic scan for `pending` jobs with `published_at IS NULL` older than threshold → republish |
| Worker crash after processing, before ACK → duplicate side effects | Med | Demo processor is idempotent; conditional DB transitions prevent double state change |
| Live resize cancels worker holding claimed job | Med | Cancellation leaves job `running`; stale-lease recovery via `XAUTOCLAIM` + reconciliation resets to `pending` |
| SSE slow consumers → memory growth | Low | Bounded per-client queues with disconnect on overflow (P2 pattern) |
| Implementation exceeds 400-line review budget | High | Task planning splits into chained PR slices with autonomous scope |

## Rollback Plan

Stateless Go binary + external Redis/Postgres. Rollback = deploy previous image. No schema migrations are destructive (additive only). Redis Streams and ZSET are ephemeral — pending jobs reprocess on restart. If a release introduces a bug, revert container tag; in-flight jobs reconcile automatically on next startup.

## Dependencies

- Redis (shared with P2 Event Pipeline)
- PostgreSQL (shared, dedicated schema in Dokploy)
- Go 1.26.5 toolchain
- React/Vite/TS/Tailwind (frontend build)

## Success Criteria

- [ ] Enqueue 20 jobs, observe parallel processing in dashboard
- [ ] Forced-failure job retries with visible backoff, then lands in DLQ
- [ ] `GET /jobs/{id}` shows correct attempts, status, and error after retry
- [ ] Restart worker mid-job → job recovers and completes (no data loss)
- [ ] Idempotency: duplicate `POST /jobs` with same key returns existing job
- [ ] Live resize changes worker count without restart
- [ ] SSE dashboard updates in real-time with no fabricated data
- [ ] `/metrics` exposes job state counters and worker gauge
