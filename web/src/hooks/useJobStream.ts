import { useEffect, useRef, useState } from 'react'
import type { ConnectionStatus, Job, SSEEnvelope } from '../types'
import { isStale, nextBackoffDelay } from '../lib/jobState'

const RECONNECT_BASE_MS = 500
const RECONNECT_MAX_MS = 8000
// After this long without a working connection, the indicator reports
// "disconnected" instead of "reconnecting" (per the dashboard spec).
const DISCONNECT_AFTER_MS = 3000
// The server pings every 15s; silence past this window means the stream died
// without an onerror, so the hook reconnects on its own.
const SILENCE_TIMEOUT_MS = 30000

/**
 * useJobStream opens an EventSource to /api/jobs/stream and feeds every
 * snapshot (replay) and job (live) event to onEvent. Reconnect is managed
 * manually with exponential backoff; events are deduplicated by job id so
 * replay/live overlap never double-applies a state. Returns the connection
 * status for the indicator.
 */
export function useJobStream(onEvent: (job: Job) => void): ConnectionStatus {
  const [status, setStatus] = useState<ConnectionStatus>('connecting')
  const onEventRef = useRef(onEvent)
  onEventRef.current = onEvent
  const seenRef = useRef(new Map<string, string>())

  useEffect(() => {
    let alive = true
    let es: EventSource | null = null
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null
    let lastConnectedAt = 0
    let lastMessageAt = 0
    let backoffMs = RECONNECT_BASE_MS

    const teardown = () => {
      if (es) {
        es.close()
        es = null
      }
    }

    const scheduleReconnect = () => {
      if (!alive) return
      const elapsed = lastConnectedAt === 0 ? Infinity : Date.now() - lastConnectedAt
      setStatus(elapsed > DISCONNECT_AFTER_MS ? 'disconnected' : 'reconnecting')
      const delay = backoffMs
      backoffMs = nextBackoffDelay(backoffMs, RECONNECT_MAX_MS)
      reconnectTimer = setTimeout(() => {
        if (alive) connect()
      }, delay)
    }

    const handleEvent = (e: Event) => {
      if (!(e instanceof MessageEvent)) return
      lastMessageAt = Date.now()
      let envelope: SSEEnvelope
      try {
        envelope = JSON.parse(e.data as string) as SSEEnvelope
      } catch {
        return
      }
      if (envelope.kind !== 'job' && envelope.kind !== 'snapshot') return
      if (isStale(seenRef.current, envelope.data)) return
      onEventRef.current(envelope.data)
    }

    const connect = () => {
      if (!alive) return
      teardown()
      const source = new EventSource('/api/jobs/stream')
      es = source
      source.onopen = () => {
        lastConnectedAt = Date.now()
        backoffMs = RECONNECT_BASE_MS
        setStatus('connected')
      }
      source.addEventListener('job', handleEvent)
      source.addEventListener('snapshot', handleEvent)
      source.onerror = () => {
        teardown()
        scheduleReconnect()
      }
    }

    connect()

    const silenceTimer = setInterval(() => {
      if (lastMessageAt !== 0 && Date.now() - lastMessageAt > SILENCE_TIMEOUT_MS && es) {
        teardown()
        scheduleReconnect()
      }
    }, SILENCE_TIMEOUT_MS)

    return () => {
      alive = false
      teardown()
      if (reconnectTimer) clearTimeout(reconnectTimer)
      clearInterval(silenceTimer)
    }
  }, [])

  return status
}