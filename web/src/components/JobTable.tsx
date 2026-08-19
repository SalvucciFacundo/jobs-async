import { useEffect, useState } from 'react'
import type { Job } from '../types'
import { jobType } from '../lib/jobState'
import { FailButton } from './FailButton'

const STATUS_COLOR: Record<Job['status'], string> = {
  pending: 'text-dim',
  running: 'text-amber',
  succeeded: 'text-signal',
  failed: 'text-alert',
  dlq: 'text-alert',
}

function formatTime(iso: string | null): string {
  if (!iso) return '—'
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return iso
  return d.toLocaleTimeString()
}

function nextRetry(job: Job): string {
  if (!job.next_run_at) return '—'
  const ms = new Date(job.next_run_at).getTime() - Date.now()
  if (ms <= 0) return 'due now'
  const s = Math.round(ms / 1000)
  if (s < 60) return `${s}s`
  return `${Math.floor(s / 60)}m ${s % 60}s`
}

/**
 * Row flashes its background once when an SSE event carries a newer state,
 * making each real transition visible at a glance.
 */
function Row({ job, onFail }: { job: Job; onFail: (id: string) => Promise<void> }) {
  const [flash, setFlash] = useState(false)
  const [lastUpdated, setLastUpdated] = useState(job.updated_at)

  useEffect(() => {
    if (job.updated_at === lastUpdated) return
    setLastUpdated(job.updated_at)
    setFlash(true)
    const t = setTimeout(() => setFlash(false), 600)
    return () => clearTimeout(t)
  }, [job.updated_at, lastUpdated])

  return (
    <tr className={`transition-colors ${flash ? 'bg-signal/5' : ''}`}>
      <td className="px-3 py-1.5 font-mono text-xs text-dim tabular-nums">{job.id.slice(0, 8)}</td>
      <td className="px-3 py-1.5 font-mono text-xs text-text">{jobType(job)}</td>
      <td className={`px-3 py-1.5 font-mono text-xs uppercase ${STATUS_COLOR[job.status]}`}>
        {job.status}
      </td>
      <td className="px-3 py-1.5 font-mono text-xs text-text tabular-nums">
        {job.attempts}
        <span className="text-dim">/{job.max_retries}</span>
      </td>
      <td className="px-3 py-1.5 font-mono text-xs text-amber tabular-nums">{nextRetry(job)}</td>
      <td className="max-w-56 truncate px-3 py-1.5 font-mono text-xs text-alert">
        {job.error ?? '—'}
      </td>
      <td className="px-3 py-1.5 font-mono text-xs text-dim tabular-nums">
        {formatTime(job.updated_at)}
      </td>
      <td className="px-3 py-1.5">
        <FailButton job={job} onFail={onFail} />
      </td>
    </tr>
  )
}

/** JobTable renders real jobs from the backend, newest transition first. */
export function JobTable({ jobs, onFail }: { jobs: Job[]; onFail: (id: string) => Promise<void> }) {
  return (
    <div className="border border-line bg-panel">
      <div className="flex items-center justify-between border-b border-line px-3 py-2">
        <span className="font-mono text-[10px] uppercase tracking-widest text-dim">jobs</span>
        <span className="font-mono text-[10px] text-dim tabular-nums">{jobs.length}</span>
      </div>
      <div className="overflow-x-auto">
        <table className="w-full border-collapse text-left">
          <thead>
            <tr className="border-b border-line">
              {['id', 'type', 'status', 'attempts', 'next retry', 'error', 'updated', ''].map(
                (h) => (
                  <th
                    key={h || 'action'}
                    className="px-3 py-1.5 font-mono text-[10px] font-normal uppercase tracking-widest text-dim"
                  >
                    {h}
                  </th>
                ),
              )}
            </tr>
          </thead>
          <tbody className="divide-y divide-line">
            {jobs.length === 0 && (
              <tr>
                <td colSpan={8} className="px-3 py-4 font-mono text-xs text-dim">
                  no jobs match the current filter
                </td>
              </tr>
            )}
            {jobs.map((job) => (
              <Row key={job.id} job={job} onFail={onFail} />
            ))}
          </tbody>
        </table>
      </div>
    </div>
  )
}