import type { ConnectionStatus } from '../types'

const STATUS_META: Record<ConnectionStatus, { label: string; color: string }> = {
  connected: { label: 'connected', color: 'bg-signal' },
  reconnecting: { label: 'reconnecting', color: 'bg-amber' },
  disconnected: { label: 'disconnected', color: 'bg-alert' },
  connecting: { label: 'connecting', color: 'bg-dim' },
}

/** ConnectionIndicator reports the live SSE stream status. */
export function ConnectionIndicator({ status }: { status: ConnectionStatus }) {
  const meta = STATUS_META[status]
  return (
    <div className="flex items-center gap-2 border border-line bg-panel px-3 py-1.5" title="SSE stream">
      <span className={`h-2 w-2 ${meta.color}`} aria-hidden="true" />
      <span className="font-mono text-xs text-text">{meta.label}</span>
    </div>
  )
}