import { useEffect, useState } from 'react'
import type { RecoveryHistory } from '../types/recovery'
import { getStatusLabel } from '../utils/status'
import { getRecoveryReasonLabel } from '../utils/recoveryReason'

type Props = {
  history: RecoveryHistory[]
  showMetrics?: boolean
}

function getElapsedLabel(
  history: RecoveryHistory[],
  index: number,
): string {
  if (index === 0) {
    return '시작 기록'
  }

  const currentTime = parseTimestampMicros(
    history[index].created_at,
  )
  const previousTime = parseTimestampMicros(
    history[index - 1].created_at,
  )

  if (currentTime === null || previousTime === null) {
    return '소요 시간: 확인 불가'
  }

  const elapsedMicros = currentTime - previousTime

  if (elapsedMicros < 0) {
    return '소요 시간: 시간 순서 확인 필요'
  }

  return `이전 상태 이후: ${formatDuration(elapsedMicros)}`
}

function parseTimestampMicros(
  value: string,
): number | null {
  const match = value.match(
    /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,6}))?(Z|[+-]\d{2}:\d{2})$/,
  )

  if (!match) return null

  const baseMilliseconds = Date.parse(
    `${match[1]}${match[3]}`,
  )

  if (!Number.isFinite(baseMilliseconds)) {
    return null
  }

  const fractionalMicros = Number(
    (match[2] ?? '').padEnd(6, '0'),
  )

  const timestampMicros =
    baseMilliseconds * 1000 + fractionalMicros

  return Number.isSafeInteger(timestampMicros)
    ? timestampMicros
    : null
}

type RecoveryMetrics = {
  totalElapsedMicros: number | null
  transitionCount: number
  longestIntervalMicros: number | null
  invalidTimestampCount: number
  sameTimestampCount: number
}

function formatDuration(micros: number): string {
  const formatNumber = (value: number): string =>
    Number(value.toFixed(3)).toString()

  if (micros < 1_000_000) {
    return `${formatNumber(micros / 1_000)} ms`
  }

  if (micros < 60_000_000) {
    return `${formatNumber(micros / 1_000_000)} s`
  }

  return `${formatNumber(micros / 60_000_000)} m`
}

function getRecoveryMetrics(
  history: RecoveryHistory[],
): RecoveryMetrics {
  const entries = history.map((item) => ({
    item,
    time: parseTimestampMicros(item.created_at),
  }))

  const validEntries = entries
    .filter(
      (entry): entry is {
        item: RecoveryHistory
        time: number
      } => entry.time !== null,
    )
    .sort(
      (a, b) =>
        a.time - b.time || a.item.id - b.item.id,
    )

  const totalElapsedMicros =
    validEntries.length >= 2
      ? validEntries[validEntries.length - 1].time -
        validEntries[0].time
      : validEntries.length === 1
        ? 0
        : null

  let longestIntervalMicros: number | null = null
  let sameTimestampCount = 0

  for (let i = 1; i < validEntries.length; i++) {
    const elapsed =
      validEntries[i].time - validEntries[i - 1].time

    if (elapsed === 0) {
      sameTimestampCount++
    }

    longestIntervalMicros =
      longestIntervalMicros === null
        ? elapsed
        : Math.max(longestIntervalMicros, elapsed)
  }

  return {
    totalElapsedMicros,
    transitionCount: history.filter(
      (item) => item.from_status !== null,
    ).length,
    longestIntervalMicros,
    invalidTimestampCount:
      entries.length - validEntries.length,
    sameTimestampCount,
  }
}

type RecoveryInterval = {
  id: number
  fromStatus: string
  toStatus: string
  elapsedMicros: number
}

function getRecoveryIntervals(
  history: RecoveryHistory[],
): RecoveryInterval[] {
  const validEntries = history
    .map((item) => ({
      item,
      time: parseTimestampMicros(item.created_at),
    }))
    .filter(
      (entry): entry is {
        item: RecoveryHistory
        time: number
      } => entry.time !== null,
    )
    .sort(
      (a, b) =>
        a.time - b.time || a.item.id - b.item.id,
    )

  return validEntries.slice(1).map((current, index) => {
    const previous = validEntries[index]

    return {
      id: current.item.id,
      fromStatus: previous.item.to_status,
      toStatus: current.item.to_status,
      elapsedMicros: current.time - previous.time,
    }
  })
}

export default function RecoveryHistoryGauge({
  history,
  showMetrics = false,
}: Props) {
  const [flowProgress, setFlowProgress] = useState(0)

  const sortedHistory = [...history].sort((a, b) => {
    const aTime = parseTimestampMicros(a.created_at)
    const bTime = parseTimestampMicros(b.created_at)

    if (aTime === null && bTime === null) {
      return a.id - b.id
    }

    if (aTime === null) return 1
    if (bTime === null) return -1

    return aTime - bTime || a.id - b.id
  })

  const metrics = getRecoveryMetrics(sortedHistory)
  const intervals = getRecoveryIntervals(sortedHistory)

  const longestIntervalMs =
    intervals.length > 0
      ? Math.max(...intervals.map((item) => item.elapsedMicros))
      : null

  useEffect(() => {
    if (sortedHistory.length === 0) return

    const reducedMotion = window.matchMedia(
      '(prefers-reduced-motion: reduce)',
    ).matches

    if (reducedMotion) return

    if (flowProgress >= sortedHistory.length) return

    const timer = window.setTimeout(() => {
      setFlowProgress((current) =>
        Math.min(current + 1, sortedHistory.length),
      )
    }, flowProgress === 0 ? 250 : 1450)

    return () => window.clearTimeout(timer)
  }, [sortedHistory.length, flowProgress])

  if (sortedHistory.length === 0) {
    return (
      <p className="history-message">
        기록된 상태 변경 이력이 없습니다.
      </p>
    )
  }

  return (
    <>
      {showMetrics && (
        <section
          className="recovery-metrics"
          aria-label="복구 시간 분석"
        >
          <div className="recovery-metric-card">
            <span>전체 경과 시간</span>
            <strong>
              {metrics.totalElapsedMicros === null
                ? '계산 불가'
                : formatDuration(metrics.totalElapsedMicros)}
            </strong>
          </div>

          <div className="recovery-metric-card">
            <span>상태 전이 횟수</span>
            <strong>{metrics.transitionCount}회</strong>
          </div>

          <div className="recovery-metric-card">
            <span>최장 소요 단계</span>
            <strong>
              {metrics.longestIntervalMicros === null
                ? '계산 불가'
                : formatDuration(metrics.longestIntervalMicros)}
            </strong>
          </div>

          <div className="recovery-metric-card">
            <span>시간 데이터 신뢰성</span>
            <strong>
              {metrics.invalidTimestampCount > 0
                ? `시간 오류 ${metrics.invalidTimestampCount}건`
                : metrics.sameTimestampCount > 0
                  ? `동일 시각 ${metrics.sameTimestampCount}건`
                  : '정상'}
            </strong>
          </div>
          {intervals.length > 0 && (
            <div className="recovery-interval-analysis">
              <div className="recovery-interval-heading">
                <strong>단계별 소요 시간 분석</strong>
                <span>
                  {intervals.length}개 구간 비교
                </span>
              </div>

              <div
                className="recovery-interval-list"
                role="list"
                aria-label="상태 전이별 소요 시간"
              >
                {intervals.map((interval) => {
                  const isLongest =
                    interval.elapsedMicros === longestIntervalMs

                  const barWidth =
                    longestIntervalMs !== null &&
                    longestIntervalMs > 0
                      ? Math.max(
                          2,
                          (interval.elapsedMicros / longestIntervalMs) * 100,
                        )
                      : 2

                  return (
                    <div
                      className={
                        isLongest
                          ? 'recovery-interval-item recovery-interval-longest'
                          : 'recovery-interval-item'
                      }
                      key={interval.id}
                      role="listitem"
                    >
                      <div className="recovery-interval-label">
                        <strong>
                          {getStatusLabel(interval.fromStatus)}
                          {' → '}
                          {getStatusLabel(interval.toStatus)}
                        </strong>

                        <div className="recovery-interval-value">
                          {isLongest && (
                            <span className="recovery-longest-label">
                              최장
                            </span>
                          )}
                          <span>
                            {formatDuration(interval.elapsedMicros)}
                          </span>
                        </div>
                      </div>

                      <div
                        className="recovery-interval-track"
                        aria-hidden="true"
                      >
                        <div
                          className="recovery-interval-bar"
                          style={{ width: `${barWidth}%` }}
                        />
                      </div>
                    </div>
                  )
                })}
              </div>

              <p className="recovery-interval-note">
                상태 변경 기록의 시각 차이를 기준으로 계산합니다.
              </p>
            </div>
          )}
        </section>
      )}

      <div className="recovery-flow-steps">
      {sortedHistory.map((item, index) => (
        <div
          className={`recovery-flow-step ${
            index === sortedHistory.length - 1
              ? 'recovery-flow-step-last'
              : ''
          } ${
            index < flowProgress
              ? 'flow-step-visible'
              : 'flow-step-pending'
          } ${
            index < flowProgress - 1
              ? 'flow-line-complete'
              : index === flowProgress - 1
                ? 'flow-line-active'
                : ''
          }`}
          key={item.id}
        >
          <div
            className={`recovery-flow-step-marker ${
              item.to_status === 'COMPLETED'
                ? 'recovery-marker-success'
                : item.to_status === 'FAILED'
                  ? 'recovery-marker-failed'
                  : item.to_status === 'HOLD'
                    ? 'recovery-marker-hold'
                    : item.to_status === 'WAITING_APPROVAL'
                      ? 'recovery-marker-approval'
                      : 'recovery-marker-progress'
            }`}
          >
            {index + 1}
          </div>

          <div className="recovery-flow-step-content">
            <div className="recovery-flow-step-top">
              <strong>{getStatusLabel(item.to_status)}</strong>
              <span>
                {new Date(item.created_at).toLocaleString('ko-KR')}
              </span>
            </div>

            <p className="recovery-flow-transition">
              {item.from_status
                ? getStatusLabel(item.from_status)
                : '최초 상태'}
              {' → '}
              {getStatusLabel(item.to_status)}
            </p>

            <p className="recovery-flow-duration">
              {getElapsedLabel(sortedHistory, index)}
            </p>

            <p>{getRecoveryReasonLabel(item.reason)}</p>
          </div>
        </div>
      ))}
      </div>
    </>
  )
}
