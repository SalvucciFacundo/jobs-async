import { describe, expect, it } from 'vitest'
import type { Job } from '../types'
import { applyJobEvent, decodePayload, isStale, jobType, nextBackoffDelay, sortByUpdatedAt } from './jobState'

function makeJob(partial: Partial<Job> = {}): Job {
  return {
    id: 'job-1',
    status: 'pending',
    attempts: 0,
    max_retries: 5,
    next_run_at: null,
    idempotency_key: null,
    force_fail: false,
    payload: btoa(JSON.stringify({ type: 'echo' })),
    error: null,
    worker_name: null,
    created_at: '2026-01-01T00:00:00Z',
    updated_at: '2026-01-01T00:00:00Z',
    started_at: null,
    finished_at: null,
    last_heartbeat_at: null,
    published_at: null,
    ...partial,
  }
}

describe('decodePayload', () => {
  it('decodes the base64 payload to an object', () => {
    expect(decodePayload(makeJob().payload)).toEqual({ type: 'echo' })
  })

  it('returns null on malformed input', () => {
    expect(decodePayload('not-base64!')).toBeNull()
  })
})

describe('jobType', () => {
  it('reads the type merged into the payload by the backend', () => {
    expect(jobType(makeJob())).toBe('echo')
  })

  it('falls back to unknown', () => {
    const job = makeJob({ payload: btoa(JSON.stringify({ fail: true })) })
    expect(jobType(job)).toBe('unknown')
  })
})

describe('sortByUpdatedAt', () => {
  it('orders jobs newest-first by updated_at', () => {
    const older = makeJob({ id: 'a', updated_at: '2026-01-01T00:00:00Z' })
    const newer = makeJob({ id: 'b', updated_at: '2026-01-02T00:00:00Z' })
    expect(sortByUpdatedAt([older, newer]).map((j) => j.id)).toEqual(['b', 'a'])
  })
})

describe('isStale', () => {
  it('marks the same snapshot as stale on a second delivery', () => {
    const seen = new Map<string, string>()
    const job = makeJob()
    expect(isStale(seen, job)).toBe(false)
    expect(isStale(seen, job)).toBe(true)
  })

  it('passes a genuine transition through', () => {
    const seen = new Map<string, string>()
    const pending = makeJob({ status: 'pending', updated_at: '2026-01-01T00:00:00Z' })
    const running = makeJob({ status: 'running', updated_at: '2026-01-01T00:00:01Z' })
    expect(isStale(seen, pending)).toBe(false)
    expect(isStale(seen, running)).toBe(false)
  })
})

describe('applyJobEvent', () => {
  it('upserts by id and keeps the list newest-first', () => {
    const older = makeJob({ id: 'a', updated_at: '2026-01-01T00:00:00Z' })
    const newer = makeJob({ id: 'b', updated_at: '2026-01-02T00:00:00Z' })
    const updatedA = makeJob({ id: 'a', status: 'running', updated_at: '2026-01-03T00:00:00Z' })
    const result = applyJobEvent(applyJobEvent([older], newer, 'all'), updatedA, 'all')
    expect(result.map((j) => j.id)).toEqual(['a', 'b'])
    expect(result[0].status).toBe('running')
  })

  it('adds new jobs when filter is all', () => {
    const result = applyJobEvent([], makeJob({ id: 'x' }), 'all')
    expect(result.map((j) => j.id)).toEqual(['x'])
  })

  it('removes a job that no longer matches the active filter', () => {
    const job = makeJob({ id: 'x', status: 'dlq', updated_at: '2026-01-01T00:00:00Z' })
    const promoted = makeJob({ id: 'x', status: 'pending', updated_at: '2026-01-02T00:00:00Z' })
    const filtered = applyJobEvent([job], promoted, 'dlq')
    expect(filtered).toEqual([])
  })

  it('ignores jobs that do not match the active filter', () => {
    const result = applyJobEvent([], makeJob({ id: 'y', status: 'succeeded' }), 'dlq')
    expect(result).toEqual([])
  })
})

describe('nextBackoffDelay', () => {
  it('doubles the delay', () => {
    expect(nextBackoffDelay(500)).toBe(1000)
    expect(nextBackoffDelay(1000)).toBe(2000)
  })

  it('caps at the maximum', () => {
    expect(nextBackoffDelay(8000)).toBe(8000)
  })
})