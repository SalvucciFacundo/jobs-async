# job-api Specification

## Purpose

REST endpoints for job management, SSE fan-out hub with bounded queues and replay, Prometheus metrics, health check, and idempotency-key handling.

## Requirements

### Requirement: REST Job Endpoints

The system MUST expose `POST /jobs`, `GET /jobs/{id}`, `GET /jobs?status=`, and `POST /jobs/{id}/fail`.

#### Scenario: Enqueue job

- GIVEN a valid payload with optional idempotency key
- WHEN POST /jobs is called
- THEN the job is created and its representation returned (HTTP 201)

#### Scenario: Filter by status

- GIVEN jobs with mixed statuses
- WHEN GET /jobs?status=dlq is called
- THEN only DLQ jobs are returned

#### Scenario: Force-failure demo

- GIVEN a job ID
- WHEN POST /jobs/{id}/fail is called
- THEN the job is marked for forced failure on next processing and enqueued

### Requirement: SSE Fan-Out Hub

The system MUST stream job events via `GET /api/jobs/stream` using bounded per-client queues. On connect, the system SHALL replay recent job snapshots. Slow consumers MUST be disconnected to prevent unbounded memory growth.

#### Scenario: Live event delivery

- GIVEN an active SSE client
- WHEN a job transitions state
- THEN the client receives an event with job ID, status, attempts, and backoff data

#### Scenario: Slow consumer disconnected

- GIVEN an SSE client whose bounded queue is full
- WHEN new events arrive
- THEN the client is disconnected

### Requirement: Prometheus Metrics

The system MUST expose `/metrics` with job state counters (`jobs_total` by state) and worker utilization gauge (`workers_active`).

#### Scenario: Metrics served

- GIVEN the server is running
- WHEN GET /metrics is called
- THEN Prometheus-format metrics include job state counters and worker gauge

### Requirement: Health Check

The system MUST expose `/healthz` returning HTTP 200 when Redis and PostgreSQL are reachable, and HTTP 503 otherwise.

#### Scenario: Healthy

- GIVEN Redis and PostgreSQL are reachable
- WHEN GET /healthz is called
- THEN HTTP 200 is returned

#### Scenario: Unhealthy

- GIVEN PostgreSQL is unreachable
- WHEN GET /healthz is called
- THEN HTTP 503 is returned

## Out of Scope

- Rate limiting, priority queue endpoints, authentication.
