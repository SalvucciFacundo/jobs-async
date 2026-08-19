import { JOB_STATUSES } from '../types'
import type { StatusFilter } from '../lib/jobState'

const OPTIONS: StatusFilter[] = ['all', ...JOB_STATUSES]

/** StatusFilter toggles the table between every status and a single one. */
export function StatusFilter({
  value,
  onChange,
}: {
  value: StatusFilter
  onChange: (v: StatusFilter) => void
}) {
  return (
    <div className="flex flex-wrap gap-1">
      {OPTIONS.map((opt) => (
        <button
          key={opt}
          onClick={() => onChange(opt)}
          className={`border px-2 py-0.5 font-mono text-xs transition-colors ${
            value === opt
              ? 'border-signal text-signal'
              : 'border-line text-dim hover:border-amber hover:text-amber'
          }`}
        >
          {opt}
        </button>
      ))}
    </div>
  )
}