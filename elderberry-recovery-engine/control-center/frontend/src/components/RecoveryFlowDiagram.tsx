import { useEffect, useState } from 'react'
import type { RecoveryHistory } from '../types/recovery'
import { getStatusLabel } from '../utils/status'
import './RecoveryFlowDiagram.css'

interface Props {
  history: RecoveryHistory[]
  eventId: string
}

const TERMINAL = new Set(['HOLD', 'FAILED', 'COMPLETED'])

export default function RecoveryFlowDiagram({
  history,
  eventId,
}: Props) {
  const [visibleCount, setVisibleCount] = useState(0)

  const ordered = [...history].sort(
    (a, b) =>
      new Date(a.created_at).getTime() -
        new Date(b.created_at).getTime() ||
      a.id - b.id,
  )

  useEffect(() => {
    if (ordered.length === 0) return

    const reducedMotion = window.matchMedia(
      '(prefers-reduced-motion: reduce)',
    ).matches

    if (reducedMotion) return

    const timer = window.setTimeout(() => {
      setVisibleCount((count) =>
        Math.min(count + 1, ordered.length),
      )
    }, 650)

    return () => window.clearTimeout(timer)
  }, [visibleCount, ordered.length, eventId])

  const visible = ordered.slice(
    0,
    window.matchMedia('(prefers-reduced-motion: reduce)')
      .matches
      ? ordered.length
      : visibleCount,
  )

  return (
    <div
      className="recovery-diagram"
      aria-label="복구 상태 전이 흐름"
    >
      {visible.map((item, index) => {
        const terminal = TERMINAL.has(item.to_status)

        return (
          <div
            className="recovery-diagram-item"
            key={item.id}
          >
            {index > 0 && (
              <div className="recovery-diagram-line" />
            )}

            <div
              className={
                'recovery-diagram-node ' +
                (terminal
                  ? 'recovery-diagram-terminal'
                  : 'recovery-diagram-progress')
              }
            >
              <span className="recovery-diagram-number">
                {index + 1}
              </span>

              <strong>
                {getStatusLabel(item.to_status)}
              </strong>

              <small>{item.to_status}</small>
            </div>

            {terminal && (
              <div className="recovery-diagram-stop">
                {item.to_status === 'HOLD'
                  ? '안전성 검증 결과 복구 보류'
                  : item.to_status === 'FAILED'
                    ? '복구 실패'
                    : '복구 완료'}
              </div>
            )}
          </div>
        )
      })}
    </div>
  )
}
