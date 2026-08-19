import { useState, type FormEvent } from 'react'
import type { Job } from '../types'

export interface EnqueueFormProps {
  onEnqueue: (input: {
    type: string
    payload: Record<string, unknown>
    idempotency_key?: string
  }) => Promise<Job>
}

const DEFAULT_PAYLOAD = '{\n  "fail": false\n}'

/** EnqueueForm posts a real job to POST /jobs with optional idempotency key. */
export function EnqueueForm({ onEnqueue }: EnqueueFormProps) {
  const [type, setType] = useState('echo')
  const [payload, setPayload] = useState(DEFAULT_PAYLOAD)
  const [idempotencyKey, setIdempotencyKey] = useState('')
  const [busy, setBusy] = useState(false)
  const [ackId, setAckId] = useState('')
  const [formError, setFormError] = useState('')

  const submit = async (e: FormEvent) => {
    e.preventDefault()
    setFormError('')
    setAckId('')

    let parsed: unknown
    try {
      parsed = JSON.parse(payload)
    } catch {
      setFormError('payload must be valid JSON')
      return
    }
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      setFormError('payload must be a JSON object')
      return
    }

    setBusy(true)
    try {
      const job = await onEnqueue({
        type: type.trim(),
        payload: parsed as Record<string, unknown>,
        idempotency_key: idempotencyKey.trim() || undefined,
      })
      setAckId(job.id)
    } catch (err) {
      setFormError(err instanceof Error ? err.message : 'enqueue failed')
    } finally {
      setBusy(false)
    }
  }

  return (
    <form
      onSubmit={submit}
      className="flex w-full max-w-2xl flex-col gap-3 border border-line bg-panel p-4"
    >
      <div className="font-mono text-[10px] uppercase tracking-widest text-dim">enqueue job</div>

      <label className="flex flex-col gap-1 font-mono text-xs text-text">
        type
        <input
          value={type}
          onChange={(e) => setType(e.target.value)}
          className="border border-line bg-surface px-2 py-1 font-mono text-sm text-text outline-none focus:border-signal"
        />
      </label>

      <label className="flex flex-col gap-1 font-mono text-xs text-text">
        payload (json)
        <textarea
          value={payload}
          onChange={(e) => setPayload(e.target.value)}
          rows={4}
          spellCheck={false}
          className="resize-y border border-line bg-surface px-2 py-1 font-mono text-sm text-text outline-none focus:border-signal"
        />
      </label>

      <label className="flex flex-col gap-1 font-mono text-xs text-text">
        idempotency key <span className="text-dim">(optional)</span>
        <input
          value={idempotencyKey}
          onChange={(e) => setIdempotencyKey(e.target.value)}
          placeholder="replay-safe key"
          className="border border-line bg-surface px-2 py-1 font-mono text-sm text-text outline-none placeholder:text-dim/60 focus:border-signal"
        />
      </label>

      <div className="flex items-center gap-3">
        <button
          type="submit"
          disabled={busy}
          className="border border-line bg-surface px-4 py-1.5 font-mono text-sm text-signal transition-colors hover:border-signal disabled:opacity-50"
        >
          {busy ? 'enqueueing…' : 'enqueue'}
        </button>
        {ackId && <span className="font-mono text-xs text-dim">acked {ackId.slice(0, 8)}</span>}
        {formError && <span className="font-mono text-xs text-alert">{formError}</span>}
      </div>
    </form>
  )
}