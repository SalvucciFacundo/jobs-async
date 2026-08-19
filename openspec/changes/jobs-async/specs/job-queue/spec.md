# job-queue Specification

## Purpose

Redis Streams producer/consumer with consumer groups, delayed-retry ZSET scheduling, and a context-aware scheduler that promotes due jobs in bounded batches.

## Requirements

### Requirement: Stream-Based Ready Queue

The system MUST publish ready jobs to a Redis Stream and consume via `XREADGROUP` within a named consumer group.

#### Scenario: Publish and consume

- GIVEN a job transitioned to `pending` in PostgreSQL
- WHEN the producer publishes to the stream
- THEN the entry is available for `XREADGROUP` by consumer group members

#### Scenario: Acknowledgement after durable transition

- GIVEN a worker processes a job from the stream
- WHEN the DB transition succeeds
- THEN `XACK` is sent for that entry

### Requirement: Delayed-Retry ZSET

The system MUST store future-retry jobs in a Redis ZSET (`jobs:scheduled`) scored by `next_run_at` as Unix milliseconds.

#### Scenario: Failed job scheduled

- GIVEN a job that failed with remaining retries
- WHEN the retry delay is computed
- THEN the job ID is added to the ZSET with score = `next_run_at`

### Requirement: Bounded-Batch Scheduler

The system MUST promote due jobs from the ZSET to the ready stream in bounded batches using a context-aware ticker. Promotions MUST be idempotent.

#### Scenario: Due jobs promoted in batch

- GIVEN 5 jobs in the ZSET with `next_run_at` in the past, batch size = 3
- WHEN the scheduler ticker fires
- THEN up to 3 jobs are atomically moved from ZSET to stream

#### Scenario: Scheduler stops on cancellation

- GIVEN the scheduler is running
- WHEN the context is cancelled (shutdown)
- THEN the scheduler stops without further promotions

## Out of Scope

- Priority queues, custom Lua scripts beyond atomic promotion, worker-local sleep.
