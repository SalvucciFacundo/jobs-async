import { useState } from 'react'
import type { Job } from '../types'

const TERMINAL: Job['status'][] = ['succeeded', 'failed', 'dlq']

/**
 * FailButton triggers POST /jobs/{id}/fail, marking the job to fail when
 * processed. Disabled for terminal states (the API rejects them with 409).
 */
export function FailButton({ job, onFail }: { job: Job; onFail: (id: string) => Promise<void> }) {
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')
  const terminal = TERMINAL.includes(job.status)

  const click = async () => {
    setBusy(true)
    setErr('')
    try {
      await onFail(job.id)
    } catch (e) {
      setErr(e instanceof Error ? e.message : 'fail request failed')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="flex items-center gap-2">
      <button
        onClick={click}
        disabled={terminal || busy}
        title={terminal ? 'job is in a terminal state' : undefined}
        className="border border-line px-2 py-0.5 font-mono text-xs text-amber transition-colors hover:border-amber disabled:cursor-not-allowed disabled:opacity-40"
      >
        {busy ? 'marking…' : 'fail'}
      </button>
      {err && <span className="font-mono text-[10px] text-alert">{err}</span>}
    </div>
  )
}