import { useCallback, useState } from 'react'
import { useJobStream } from './hooks/useJobStream'
import { useJobs } from './hooks/useJobs'
import { ConnectionIndicator } from './components/ConnectionIndicator'
import { EnqueueForm } from './components/EnqueueForm'
import { JobTable } from './components/JobTable'
import { StatusFilter } from './components/StatusFilter'

const BURST_SIZE = 20

export default function App() {
  const { jobs, filter, setFilter, loading, error, fetchJobs, upsertLive, enqueue, failJob } =
    useJobs()
  const connection = useJobStream(upsertLive)

  const [burst, setBurst] = useState({ running: false, acked: 0, lastError: '' })

  const failOne = useCallback(async (id: string) => {
    await failJob(id)
  }, [failJob])

  /**
   * enqueueTwenty posts BURST_SIZE real jobs; one in five requests failure
   * so the demo exercises retries and the DLQ with actual backend traffic.
   */
  const enqueueTwenty = async () => {
    setBurst({ running: true, acked: 0, lastError: '' })
    const stamp = Date.now()
    let acked = 0
    let lastError = ''
    for (let i = 1; i <= BURST_SIZE; i++) {
      try {
        await enqueue({
          type: 'echo',
          payload: { fail: i % 5 === 0, n: i },
          idempotency_key: `burst-${stamp}-${i}`,
        })
        acked++
      } catch (err) {
        lastError = err instanceof Error ? err.message : 'enqueue failed'
        break
      }
    }
    setBurst({ running: false, acked, lastError })
  }

  return (
    <div className="min-h-screen bg-surface">
      <header className="flex items-center justify-between border-b border-line px-4 py-3">
        <div className="flex items-baseline gap-3">
          <h1 className="font-mono text-lg text-text">jobs-async</h1>
          <span className="font-mono text-[10px] uppercase tracking-widest text-dim">
            live job dashboard
          </span>
        </div>
        <ConnectionIndicator status={connection} />
      </header>

      <main className="space-y-4 p-4">
        <section className="flex flex-wrap items-start gap-4">
          <EnqueueForm onEnqueue={enqueue} />
          <div className="flex flex-col gap-2 border border-line bg-panel p-4">
            <div className="font-mono text-[10px] uppercase tracking-widest text-dim">demo burst</div>
            <button
              onClick={() => void enqueueTwenty()}
              disabled={burst.running}
              className="border border-line bg-surface px-4 py-1.5 font-mono text-sm text-signal transition-colors hover:border-signal disabled:opacity-50"
            >
              {burst.running ? 'posting…' : 'enqueue 20'}
            </button>
            <p className="max-w-56 font-mono text-xs text-dim">
              posts 20 real jobs; one in five is set to fail
            </p>
            {burst.acked > 0 && (
              <span className="font-mono text-xs text-text tabular-nums">
                {burst.acked}/{BURST_SIZE} acked
              </span>
            )}
            {burst.lastError && (
              <span className="font-mono text-xs text-alert">{burst.lastError}</span>
            )}
          </div>
        </section>

        <section className="flex flex-wrap items-center justify-between gap-2">
          <StatusFilter value={filter} onChange={setFilter} />
          <div className="flex items-center gap-3 font-mono text-[10px] text-dim">
            <span className="tabular-nums">{loading ? 'loading…' : `${jobs.length} jobs`}</span>
            <button
              onClick={() => void fetchJobs()}
              className="border border-line px-2 py-0.5 font-mono text-xs text-dim transition-colors hover:border-signal hover:text-signal"
            >
              refresh
            </button>
          </div>
        </section>

        {error && (
          <div className="border border-alert bg-panel px-3 py-2 font-mono text-xs text-alert">
            {error}
          </div>
        )}

        <JobTable jobs={jobs} onFail={failOne} />
      </main>
    </div>
  )
}