# job-dashboard Specification

## Purpose

React Vite+TS+Tailwind Industrial dashboard providing live job visibility, enqueue controls, failure demonstration, and connection status.

## Requirements

### Requirement: Live Job Table

The dashboard MUST display a table of jobs with status, attempts, and an attempt/backoff timeline. All data MUST come from the server — no fabricated rows.

#### Scenario: Table renders real jobs

- GIVEN the SSE stream is active and jobs exist
- WHEN the dashboard loads
- THEN the table shows each job's ID, status, attempts, and backoff timeline

### Requirement: EventSource Hook

The dashboard MUST use a custom EventSource hook to receive real-time job events and update state without page refresh.

#### Scenario: Real-time update

- GIVEN the dashboard is open
- WHEN a job transitions to `dlq`
- THEN the table row updates within seconds

### Requirement: Enqueue Form

The dashboard MUST provide a form to enqueue new jobs with optional idempotency key and payload.

#### Scenario: Enqueue via form

- GIVEN the user fills in the enqueue form
- WHEN submitted
- THEN POST /jobs is called and the new job appears in the table

### Requirement: Fail Button

The dashboard MUST provide a per-job button to trigger forced failure via `POST /jobs/{id}/fail`.

#### Scenario: Force failure

- GIVEN a pending job in the table
- WHEN the fail button is clicked
- THEN POST /jobs/{id}/fail is called; the job is marked to fail on processing

### Requirement: Status Filter

The dashboard MUST allow filtering jobs by status (pending/running/succeeded/failed/dlq).

#### Scenario: Filter to DLQ

- GIVEN jobs in multiple states
- WHEN the user selects "dlq" filter
- THEN only DLQ jobs are shown

### Requirement: Connection Indicator

The dashboard MUST display a visual indicator showing SSE connectivity status (connected/disconnected/reconnecting).

#### Scenario: Disconnected indicator

- GIVEN the SSE connection drops
- WHEN 3 seconds pass without reconnection
- THEN a "Disconnected" indicator is shown

## Out of Scope

- Priority queue UI, rate-limit controls, authentication UI.
