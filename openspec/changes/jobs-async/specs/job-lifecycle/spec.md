# job-lifecycle Specification

## Purpose

Job state machine governing creation, conditional transitions, retry policy, DLQ promotion, and reconciliation of publish gaps and stale leases.

## Requirements

### Requirement: Idempotent Job Creation

The system MUST accept job creation with an optional idempotency key. On duplicate key, the system SHALL return the existing job without side effects.

#### Scenario: New job created

- GIVEN no job exists with idempotency key "k1"
- WHEN POST /jobs is called with payload and key "k1"
- THEN a job is created with status `pending`, attempts=0

#### Scenario: Duplicate key returns existing

- GIVEN a job exists with idempotency key "k1"
- WHEN POST /jobs is called again with key "k1"
- THEN the existing job is returned (HTTP 200)

### Requirement: Conditional State Transitions

The system MUST enforce transitions via conditional updates (`UPDATE ... WHERE status=$expected`). Invalid transitions MUST be rejected (zero rows affected).

#### Scenario: Valid pending→running

- GIVEN a job with status `pending`
- WHEN a worker claims it
- THEN status becomes `running`, attempts increments by 1

#### Scenario: Invalid transition rejected

- GIVEN a job with status `succeeded`
- WHEN transition to `running` is attempted
- THEN the update affects zero rows; job state is unchanged

### Requirement: Retry Policy with Exponential Backoff

The system MUST retry failed jobs up to `max_retries` with exponential backoff. After exhaustion, the job MUST transition to `dlq`.

#### Scenario: Retry scheduled

- GIVEN a failed job with attempts=2, max_retries=5
- WHEN failure is recorded
- THEN status returns to `pending`, `next_run_at` is set with exponential delay, worker is released immediately

#### Scenario: DLQ promotion on exhaustion

- GIVEN a failed job with attempts=max_retries
- WHEN failure is recorded
- THEN status becomes `dlq`, final error is persisted

### Requirement: Publish-Gap Reconciliation

The system MUST detect `pending` jobs with `published_at IS NULL` older than a configurable threshold and republish them to Redis.

#### Scenario: Stale pending job republished

- GIVEN a `pending` job with `published_at IS NULL` for longer than threshold
- WHEN the reconciliation loop runs
- THEN the job is published to Redis and `published_at` is set

### Requirement: Stale-Lease Recovery

The system MUST recover jobs stuck in `running` after worker crashes, using heartbeat timeout detection.

#### Scenario: Abandoned running job recovered

- GIVEN a `running` job with no heartbeat beyond visibility timeout
- WHEN reconciliation runs
- THEN status resets to `pending` and the job is republished

## Out of Scope

- Priority queues, rate limiting, external migration tooling review.
