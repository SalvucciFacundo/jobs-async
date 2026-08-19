export type JobStatus = 'pending' | 'running' | 'succeeded' | 'failed' | 'dlq'

export const JOB_STATUSES: readonly JobStatus[] = ['pending', 'running', 'succeeded', 'failed', 'dlq']

/**
 * Job mirrors the backend wire format (internal/jobs/domain.go). The Go
 * server serializes Payload ([]byte) as a base64 string, so `payload` is
 * decoded with atob before display.
 */
export interface Job {
  id: string
  status: JobStatus
  attempts: number
  max_retries: number
  next_run_at: string | null
  idempotency_key: string | null
  force_fail: boolean
  payload: string
  error: string | null
  worker_name: string | null
  created_at: string
  updated_at: string
  started_at: string | null
  finished_at: string | null
  last_heartbeat_at: string | null
  published_at: string | null
}

/**
 * SSEEnvelope is the payload carried by both "job" (live) and "snapshot"
 * (replay) events. The server writes `event: <kind>` frames whose data is
 * this envelope (internal/httpapi/handlers.go writeSSEEvent).
 */
export interface SSEEnvelope {
  kind: 'job' | 'snapshot'
  data: Job
}

/** CreateJobRequest is the POST /jobs body (internal/httpapi/handlers.go). */
export interface CreateJobRequest {
  type: string
  payload: Record<string, unknown>
  idempotency_key?: string
}

export type ConnectionStatus = 'connecting' | 'connected' | 'reconnecting' | 'disconnected'