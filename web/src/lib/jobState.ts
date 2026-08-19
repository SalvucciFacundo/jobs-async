import type { Job, JobStatus } from '../types'

/** StatusFilter is the table filter: every status or a single one. */
export type StatusFilter = JobStatus | 'all'

/**
 * decodePayload decodes the base64 payload field the Go backend emits for
 * Job.Payload ([]byte). Returns null on malformed input.
 */
export function decodePayload(payload: string): unknown {
  try {
    return JSON.parse(atob(payload))
  } catch {
    return null
  }
}

/** jobType reads the "type" the backend merges into the payload on create. */
export function jobType(job: Job): string {
  const decoded = decodePayload(job.payload)
  if (decoded !== null && typeof decoded === 'object' && !Array.isArray(decoded)) {
    const t = (decoded as Record<string, unknown>).type
    if (typeof t === 'string') return t
  }
  return 'unknown'
}

/** sortByUpdatedAt orders jobs newest-first by their last transition. */
export function sortByUpdatedAt(jobs: Job[]): Job[] {
  return [...jobs].sort((a, b) => new Date(b.updated_at).getTime() - new Date(a.updated_at).getTime())
}

/**
 * isStale deduplicates SSE frames by job id: an event is stale when it
 * carries the same snapshot we already applied. Replays (snapshot events)
 * and live events therefore never double-apply, while genuine transitions
 * (newer updated_at) still pass through.
 */
export function isStale(seen: Map<string, string>, job: Job): boolean {
  const signature = JSON.stringify(job)
  if (seen.get(job.id) === signature) return true
  seen.set(job.id, signature)
  return false
}

/**
 * applyJobEvent upserts a live job into the current list, honoring the
 * active filter: matching jobs are replaced at the top, non-matching jobs
 * are removed from the visible view.
 */
export function applyJobEvent(prev: Job[], job: Job, filter: StatusFilter): Job[] {
  const matches = filter === 'all' || job.status === filter
  const without = prev.filter((j) => j.id !== job.id)
  if (!matches) return without
  return sortByUpdatedAt([job, ...without])
}

/** nextBackoffDelay doubles the reconnect delay from baseMs, capped at maxMs. */
export function nextBackoffDelay(currentMs: number, maxMs = 8000): number {
  return Math.min(Math.max(currentMs * 2, 500), maxMs)
}