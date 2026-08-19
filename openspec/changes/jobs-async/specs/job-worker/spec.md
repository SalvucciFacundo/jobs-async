# job-worker Specification

## Purpose

Cancellable worker loop with bounded concurrency, supervisor with live resize, graceful shutdown, and crash-safe claim semantics.

## Requirements

### Requirement: Cancellable Worker Loop

Each worker MUST read from the stream, process, acknowledge only after durable DB transition, and respect context cancellation without ACKing incomplete work.

#### Scenario: Successful processing

- GIVEN a worker reads a job from the stream
- WHEN processing succeeds
- THEN DB transitions to `succeeded`, `XACK` is sent, worker reads next job

#### Scenario: Cancelled mid-processing

- GIVEN a worker is processing a job
- WHEN the supervisor cancels its context (scale down)
- THEN the worker stops without ACKing; the job remains in the pending entry list for recovery

### Requirement: Supervisor with Live Resize

The system MUST support changing worker count at runtime without restart, starting or cancelling workers as needed.

#### Scenario: Scale up

- GIVEN 2 active workers, target changed to 4
- WHEN the supervisor processes the resize
- THEN 2 new workers are started

#### Scenario: Scale down

- GIVEN 4 active workers, target changed to 2
- WHEN the supervisor processes the resize
- THEN 2 newest workers are cancelled; supervisor waits for their exit

### Requirement: Crash-Safe Claim via XAUTOCLAIM

The system MUST use `XAUTOCLAIM` to recover abandoned stream entries after worker crashes or process restarts.

#### Scenario: Abandoned entry recovered

- GIVEN a stream entry unacknowledged longer than the visibility timeout
- WHEN `XAUTOCLAIM` runs
- THEN the entry is claimed by an available worker

### Requirement: Graceful Shutdown

The system MUST drain in-flight work on SIGTERM/SIGINT, acknowledging completed jobs before exiting within a configurable shutdown timeout.

#### Scenario: Graceful drain on signal

- GIVEN 3 workers processing jobs
- WHEN SIGTERM is received
- THEN workers finish current jobs, ACK them, and exit within the shutdown timeout

## Out of Scope

- Worker-local sleep for retries (deferred to ZSET scheduler).
