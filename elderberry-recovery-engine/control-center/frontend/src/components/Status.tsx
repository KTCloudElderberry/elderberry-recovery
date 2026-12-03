import { getStatusLabel } from '../utils/status'

export default function Status({ value }: { value: string }) {
  const statusClass =
    value === 'COMPLETED' || value === 'ACTIVE' || value === 'READY'
      ? 'status-success'
      : value === 'HOLD' ||
          value === 'WARNING' ||
          value === 'FAILED'
        ? 'status-warning'
        : 'status-neutral'

  return (
    <span className={`status-badge ${statusClass}`}>
      <span className="status-dot" />
      {getStatusLabel(value)}
    </span>
  )
}
