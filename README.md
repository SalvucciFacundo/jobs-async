# jobs-async — resilient async job processor

A resilient async job processor demonstrating production-grade retries, exponential
backoff, dead-letter queues, bounded concurrency, and idempotency. PostgreSQL is the
source of truth for job state; Redis Streams carry ready jobs; a Redis ZSET holds
delayed retries; a live-resize worker pool processes them; and a React dashboard
streams the whole thing live over SSE — all served by one Go binary on one port.

**Portfolio differentiator**: most junior candidates can explain retries and a
DLQ from a diagram. This project runs them: conditional-claim semantics, a
publish-gap reconciliation loop, XAUTOCLAIM recovery of abandoned work, and a
force-fail demo that walks a job from `pending` to `dlq` live on screen.

## Architecture

```
   POST /jobs ──► httpapi ──► PostgreSQL (state, source of truth)
     (enqueue)      │              ▲
                    │              │ claim via conditional DB UPDATE
                    ▼              │
              Redis Streams        │
              (jobs:ready)         │
                    │              │
                    ▼              │
              scheduler ────────►  │        supervisor (live resize)
       (ZSET jobs:scheduled ──────┼────►   N workers: claim → process
        promoted in bounded batches│              │
                                  │              ├─ success ─► status=succeeded
                                  ▼              └─ failure ─► retry (backoff → ZSET)
   Dashboard (React) ◄── SSE hub ◄── DB snapshots                 or → DLQ (status=dlq)
    (EventSource, replay)                                       (never lost)
```

- **Enqueue** — `POST /jobs` inserts the job in PostgreSQL (`pending`), pushes
  the ID to the Redis Stream, and marks it published. A duplicate `idempotency_key`
  returns the existing job instead of double-publishing.
- **Scheduler** — every second it promotes due ZSET entries into the ready
  stream in bounded batches, so a delayed retry becomes a fresh stream entry.
- **Workers** — N goroutines claim jobs with a **conditional DB update**
  (`pending → running`), not a stream read: PostgreSQL owns the state and the
  stream is just transport. Each job transitions to `succeeded`, schedules a
  retry, or lands in the DLQ, and the stream entry is ACKed only after the
  store change is durable.
- **Retries** — exponential backoff `base * 2^(attempt-1)` + jitter, capped at
  30s (1s, 2s, 4s, 8s, 16s, 30s). A `force_fail` flag or `{"fail": true}`
  payload fails a job on purpose for the demo.
- **DLQ** — after `MAX_RETRIES` attempts the job transitions to `dlq` in
  PostgreSQL. It never disappears; the dashboard can filter by `dlq`.
- **Recovery** — a reconciliation loop republishes pending jobs that missed
  their publish, resets stale `running` leases back to `pending`, and
  `XAUTOCLAIM` reclaims stream entries abandoned by dead workers. Restarting
  the service mid-job recovers the work automatically.
- **SSE** — the hub replays recent DB snapshots on connect, then fans out
  live transitions with bounded per-client queues; slow clients are
  disconnected. The dashboard updates without a page refresh.
- **Resize** — `JOB_WORKERS` sets the initial pool (1–64); the supervisor
  starts/stops workers deterministically and drains gracefully on shutdown.

## Run locally

Prerequisites:

- Go 1.26+
- Node 20+ (only to rebuild the dashboard)
- Redis 7+ (`redis-server`)
- PostgreSQL 15+ (`psql`, `pg_restore`/`createdb`)

Start the backing services, apply the schema, then run:

```bash
# 1. Backing services (examples)
docker run -d --name jobs-pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
docker run -d --name jobs-redis -p 6379:6379 redis:7

# 2. Schema
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
make migrate

# 3. Service (embedded dashboard included)
export REDIS_URL=redis://localhost:6379/0
export JOB_WORKERS=4
export MAX_RETRIES=5
make run
```

Open `http://localhost:8080`. To rebuild the dashboard after frontend changes:

```bash
make web-build   # rebuilds internal/web/dist, embedded in the binary
```

No fabricated demo data: generate real traffic from the dashboard (see below).

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `REDIS_URL` | *(required)* | Redis DSN, e.g. `redis://localhost:6379/0` |
| `DATABASE_URL` | *(required)* | PostgreSQL DSN, e.g. `postgres://user:pass@localhost:5432/jobs` |
| `JOB_WORKERS` | `4` | Worker pool size (1–64) |
| `MAX_RETRIES` | `5` | Retry budget for new jobs before DLQ |
| `PUBLISH_GAP_THRESHOLD` | `5s` | How long a pending job may stay unpublished before republish |
| `JOB_TIMEOUT` | `30s` | Bounds a single job's processing time |
| `XAUTOCLAIM_VISIBILITY` | `90s` | Visibility window for XAUTOCLAIM and stale-lease recovery |
| `HTTP_ADDR` | `:8080` | HTTP listen address |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` (structured JSON logs) |

## Demo

1. **Enqueue jobs** — open the dashboard and submit a few jobs with different
   payloads; they appear in the table as `pending → running → succeeded` live
   via SSE. Open a second browser tab to see events fan out in both.
2. **Watch a failure** — enqueue a job with payload `{"fail": true}` (or use
   the **fail** button on a pending job to call `POST /jobs/{id}/fail`). The
   job flips to `failed`, then retries with visible backoff (1s, 2s, 4s, …),
   and finally lands in the DLQ — it never disappears.
3. **Filter to DLQ** — select the `dlq` status filter to see every exhausted
   job; `GET /jobs/{id}` shows attempts, error, and timestamps.
4. **Restart recovery** — restart the service mid-run; pending and stale jobs
   are republished and reclaimed automatically.

## Deploy (Dokploy)

- One shared Redis instance (created once, reused with the rest of the portfolio).
- Application → this repo → **Dockerfile** → container port **8080**.
- Environment variables: `REDIS_URL`, `DATABASE_URL`, `JOB_WORKERS=4`, `MAX_RETRIES=5`
  (add the rest only if you change the defaults).
- GitHub auto-deploy: push to the configured branch rebuilds and redeploys.

## Docker

```bash
make docker-build        # docker build -t jobs-async .
docker run -p 8080:8080 \
  -e REDIS_URL=redis://host:6379/0 \
  -e DATABASE_URL=postgres://user:pass@host:5432/jobs \
  jobs-async
```

Multi-stage image (`golang:1.26-alpine` build → `scratch` runtime): the
dashboard is embedded in the binary, so the image contains a single static
file and needs no CA bundle. There is no `HEALTHCHECK` in the image because
`scratch` has no shell; use the `/healthz` endpoint from the platform (Dokploy
health checks) or an external probe instead.

## Endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/jobs` | POST | Enqueue a job `{type, payload, idempotency_key?}` → `201 {job}` |
| `/jobs/{id}` | GET | Job state, attempts, error, timestamps |
| `/jobs?status=` | GET | List jobs, optionally filtered (`pending`/`running`/`succeeded`/`failed`/`dlq`) |
| `/jobs/{id}/fail` | POST | Mark a job to fail on next processing (demo) |
| `/api/jobs/stream` | GET | SSE live stream (replays snapshots on connect) |
| `/healthz` | GET | `200` when PostgreSQL and Redis are reachable, `503` otherwise |
| `/metrics` | GET | Prometheus metrics: job state counters + worker gauge |
| `/` | GET | React dashboard (embedded) |

## Testing

```bash
make test          # go test ./...           (unit, in-memory fakes)
make test-race     # go test -race ./...     (race detector)
make vet           # go vet ./...
make lint          # golangci-lint run ./... (falls back to go vet if not installed)
cd web && npm test # dashboard unit tests (13 cases)
cd web && npm run build  # rebuild the embedded dist
make integration-verify  # manual end-to-end flow against real Redis + PostgreSQL
```

`make integration-verify` is a documented manual harness (no testcontainers,
by design): start real Redis and PostgreSQL, run `make migrate`, launch the
service, and exercise enqueue → retry → DLQ, `/healthz`, `/metrics`, the SSE
stream, a live worker resize, and a mid-job restart.# Rebuild trigger 1787177535
