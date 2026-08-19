import { useCallback, useEffect, useRef, useState } from 'react'
import type { CreateJobRequest, Job } from '../types'
import { applyJobEvent, sortByUpdatedAt, type StatusFilter } from '../lib/jobState'

export interface EnqueueInput {
  type: string
  payload: Record<string, unknown>
  idempotency_key?: string
}

/**
 * useJobs owns the dashboard's job list state: initial fetch, refetch on
 * filter change, live upserts from the SSE stream, and the write endpoints
 * (POST /jobs and POST /jobs/{id}/fail). No global state library.
 */
export function useJobs() {
  const [jobs, setJobs] = useState<Job[]>([])
  const [filter, setFilter] = useState<StatusFilter>('all')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const filterRef = useRef(filter)
  filterRef.current = filter

  const fetchJobs = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const status = filterRef.current
      const qs = status === 'all' ? '' : `?status=${status}`
      const res = await fetch(`/jobs${qs}`)
      if (!res.ok) throw new Error(`GET /jobs failed with status ${res.status}`)
      const data = (await res.json()) as Job[]
      setJobs(sortByUpdatedAt(data))
    } catch (err) {
      setError(err instanceof Error ? err.message : 'failed to load jobs')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void fetchJobs()
  }, [fetchJobs, filter])

  const upsertLive = useCallback((job: Job) => {
    setJobs((prev) => applyJobEvent(prev, job, filterRef.current))
  }, [])

  const enqueue = useCallback(async (input: EnqueueInput) => {
    const body: CreateJobRequest = { type: input.type, payload: input.payload }
    if (input.idempotency_key) body.idempotency_key = input.idempotency_key
    const res = await fetch('/jobs', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    })
    if (!res.ok) throw new Error(`POST /jobs failed with status ${res.status}`)
    const job = (await res.json()) as Job
    setJobs((prev) => applyJobEvent(prev, job, filterRef.current))
    return job
  }, [])

  const failJob = useCallback(async (id: string) => {
    const res = await fetch(`/jobs/${id}/fail`, { method: 'POST' })
    if (!res.ok) throw new Error(`POST /jobs/${id}/fail failed with status ${res.status}`)
    const job = (await res.json()) as Job
    setJobs((prev) => applyJobEvent(prev, job, filterRef.current))
    return job
  }, [])

  return { jobs, filter, setFilter, loading, error, fetchJobs, upsertLive, enqueue, failJob }
}