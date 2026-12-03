import { Fragment, useCallback, useEffect, useState } from 'react'
import {
  Activity,
  Bell,
  History,
  LayoutDashboard,
  Server,
  Workflow,
} from 'lucide-react'
import type { LucideIcon } from 'lucide-react'
import './App.css'
import './components/AdminLogin.css'
import AdminLogin from './components/AdminLogin'
import {
  setAdminApiKey,
  clearAdminApiKey,
  ADMIN_AUTH_INVALIDATED_EVENT,
} from './api/adminAuth'
import { getRecoveryReasonLabel } from './utils/recoveryReason'
import InfrastructurePage from './components/InfrastructurePage'
import NotificationCenter from './components/NotificationCenter'
import { getUnacknowledgedCount } from './api/notifications'
import RecoveryHistoryGauge from './components/RecoveryHistoryGauge'
import Status from './components/Status'
import StatCard from './components/StatCard'
import RecoveryExecutionProgress from './components/RecoveryExecutionProgress'

import {
  getRecoveryEvents,
  getRecoveryHistory,
} from './api/recovery'
import type { RecoveryEvent, RecoveryHistory } from './types/recovery'
import {
  getFailureTypeLabel,
  getSourceLabel,
  getStatusLabel,
} from './utils/status'

type Page =
  | '대시보드'
  | '인프라 현황'
  | '장애 이벤트'
  | '복구 진행 흐름'
  | '감사 이력'
  | '알림 센터'

const navigation: {
  section: string
  items: { name: Page; icon: LucideIcon }[]
}[] = [
  {
    section: '모니터링',
    items: [
      { name: '대시보드', icon: LayoutDashboard },
      { name: '인프라 현황', icon: Server },
      { name: '장애 이벤트', icon: Activity },
      { name: '알림 센터', icon: Bell },
    ],
  },
  {
    section: '복구 관리',
    items: [
      { name: '복구 진행 흐름', icon: Workflow },
      { name: '감사 이력', icon: History },
    ],
  },
]

const ENVIRONMENT_LABEL =
  import.meta.env.VITE_MUTATIONS_ENABLED === 'true'
    ? 'LIVE 환경 · 변경 허용'
    : 'LIVE 환경 · 읽기 전용'

function Header({
  page,
  onLogout,
}: {
  page: Page
  onLogout: () => void
}) {
  return (
    <header className="topbar">
      <div>
        <div className="breadcrumb">엘더베리 / 통합 관제 / {page}</div>
        <h1>{page}</h1>
      </div>

      <div className="topbar-right">
        <div className="environment-badge">
          <span className="status-dot" />
          {ENVIRONMENT_LABEL}
        </div>
        <button
          type="button"
          className="control-button"
          onClick={onLogout}
        >
          로그아웃
        </button>
        <div className="user-avatar">ER</div>
      </div>
    </header>
  )
}

function EventTable({
  events,
  onSelect,
  selectedEvent,
  onClose,
}: {
  events: RecoveryEvent[]
  onSelect?: (event: RecoveryEvent) => void
  selectedEvent?: RecoveryEvent | null
  onClose?: () => void
}) {
  if (events.length === 0) {
    return (
      <div className="empty-state">
        <h3>조회된 장애 이벤트가 없습니다.</h3>
        <p>새로운 이벤트가 발생하면 이곳에 표시됩니다.</p>
      </div>
    )
  }

  return (
    <div className="table-wrapper">
      <table className="data-table">
        <thead>
          <tr>
            <th>이벤트 ID</th>
            <th>장애 유형</th>
            <th>발생 내용</th>
            <th>데이터 출처</th>
            <th>발생 시간</th>
            <th>현재 상태</th>
          </tr>
        </thead>
        <tbody>
          {events.map((event) => (
            <Fragment key={event.event_id}>
              <tr
                onClick={() => onSelect?.(event)}
                style={{
                  cursor: onSelect ? 'pointer' : 'default',
                  backgroundColor:
                    selectedEvent?.event_id === event.event_id
                      ? '#eff6ff'
                      : undefined,
                }}
              >
                <td className="event-id">
                  {event.event_id.slice(0, 8)}
                </td>
                <td>
                  <span className="scenario-tag">
                    {getFailureTypeLabel(event.failure_type)}
                  </span>
                </td>
                <td>{event.description || event.reason || '내용 없음'}</td>
                <td>{getSourceLabel(event.source)}</td>
                <td>
                  {new Date(event.detected_at).toLocaleString('ko-KR')}
                </td>
                <td>
                  <Status value={event.status} />
                </td>
              </tr>

              {selectedEvent?.event_id === event.event_id && onClose && (
                <tr className="inline-event-detail-row">
                  <td colSpan={6} className="inline-event-detail-cell">
                    <EventDetail
                      key={event.event_id}
                      event={event}
                      onClose={onClose}
                    />
                  </td>
                </tr>
              )}
            </Fragment>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function RecentRecoveryActivity({
  events,
}: {
  events: RecoveryEvent[]
}) {
  const [activities, setActivities] = useState<
    { history: RecoveryHistory; event: RecoveryEvent }[]
  >([])
  const [loading, setLoading] = useState(true)
  const [failedCount, setFailedCount] = useState(0)
  const [expandedActivityKey, setExpandedActivityKey] =
    useState<string | null>(null)

  useEffect(() => {
    let cancelled = false

    async function loadActivities() {
      setLoading(true)
      setFailedCount(0)
      setActivities([])

      const recentEvents = [...events]
        .sort(
          (a, b) =>
            new Date(b.detected_at).getTime() -
            new Date(a.detected_at).getTime(),
        )
        .slice(0, 5)

      if (recentEvents.length === 0) {
        setLoading(false)
        return
      }

      const results = await Promise.allSettled(
        recentEvents.map((event) =>
          getRecoveryHistory(event.event_id),
        ),
      )

      if (cancelled) return

      const combined: {
        history: RecoveryHistory
        event: RecoveryEvent
      }[] = []

      let failed = 0

      results.forEach((result, index) => {
        if (result.status === 'rejected') {
          failed += 1
          return
        }

        result.value.forEach((history) => {
          combined.push({
            history,
            event: recentEvents[index],
          })
        })
      })

      combined.sort(
        (a, b) =>
          new Date(b.history.created_at).getTime() -
            new Date(a.history.created_at).getTime() ||
          b.history.id - a.history.id,
      )

      setActivities(combined.slice(0, 5))
      setFailedCount(failed)
      setLoading(false)
    }

    loadActivities()

    return () => {
      cancelled = true
    }
  }, [events])

  return (
    <section className="panel recent-activity-panel">
      <div className="panel-heading">
        <div>
          <h3>최근 복구 활동</h3>
          <p>Recovery Engine의 실제 상태 변경 감사 이력</p>
        </div>
        <span className="muted-label">
          최근 {activities.length}건
        </span>
      </div>

      {loading ? (
        <p className="history-message">
          복구 활동을 불러오는 중입니다...
        </p>
      ) : activities.length === 0 ? (
        <p className="history-message">
          {failedCount > 0
            ? '복구 활동 조회에 실패했습니다.'
            : '기록된 복구 활동이 없습니다.'}
        </p>
      ) : (
        <>
          <div className="recent-activity-list">
            {activities.map(({ history, event }) => {
              const activityKey = `${event.event_id}-${history.id}`
              const isExpanded = expandedActivityKey === activityKey

              return (
                <Fragment key={activityKey}>
                  <button
                    type="button"
                    className="recent-activity-item"
                    aria-expanded={isExpanded}
                    onClick={() =>
                      setExpandedActivityKey((current) =>
                        current === activityKey ? null : activityKey,
                      )
                    }
                  >
                    <div className="recent-activity-indicator">
                      <Status value={history.to_status} />
                    </div>

                    <div className="recent-activity-content">
                      <div className="recent-activity-top">
                        <strong>
                          {getStatusLabel(history.to_status)}
                        </strong>
                        <time>
                          {new Date(history.created_at).toLocaleString('ko-KR')}
                        </time>
                      </div>

                      <p className="recent-activity-transition">
                        {history.from_status
                          ? getStatusLabel(history.from_status)
                          : '최초 상태'}
                        {' → '}
                        {getStatusLabel(history.to_status)}
                      </p>

                      <p className="recent-activity-reason">
                        {getRecoveryReasonLabel(history.reason)}
                      </p>

                      <span className="recent-activity-event">
                        {getFailureTypeLabel(event.failure_type)}
                        {' · '}
                        {event.event_id.slice(0, 8)}
                      </span>
                    </div>
                  </button>

                  {isExpanded && (
                    <EventDetail
                      key={activityKey}
                      event={event}
                      onClose={() => setExpandedActivityKey(null)}
                    />
                  )}
                </Fragment>
              )
            })}
          </div>

          {failedCount > 0 && (
            <p className="recent-activity-warning">
              일부 이벤트의 감사 이력을 조회하지 못했습니다.
              (실패 {failedCount}건)
            </p>
          )}
        </>
      )}
    </section>
  )
}

function Overview({
  events,
  onSelect,
}: {
  events: RecoveryEvent[]
  onSelect: (event: RecoveryEvent) => void
}) {
  const holdCount = events.filter(
    (event) => event.status === 'HOLD',
  ).length

  const completedCount = events.filter(
    (event) => event.status === 'COMPLETED',
  ).length

  const failedCount = events.filter(
    (event) => event.status === 'FAILED',
  ).length

  const otherCount =
    events.length - holdCount - completedCount - failedCount

  const total = events.length

  const statusSegments = [
    { label: '복구 보류', count: holdCount, color: '#f59e0b' },
    { label: '복구 완료', count: completedCount, color: '#22c55e' },
    { label: '복구 실패', count: failedCount, color: '#ef4444' },
    { label: '기타 상태', count: otherCount, color: '#94a3b8' },
  ]

  const latestEvent = [...events].sort(
    (a, b) =>
      new Date(b.detected_at).getTime() -
      new Date(a.detected_at).getTime(),
  )[0]

  const recentEvents = [...events]
    .sort(
      (a, b) =>
        new Date(b.detected_at).getTime() -
        new Date(a.detected_at).getTime(),
    )
    .slice(0, 5)

  const failureTypes = [
    {
      key: 'SITE_OUTAGE',
      label: '사이트 장애',
      color: '#2563eb',
    },
    {
      key: 'RECOVERY_UNAVAILABLE',
      label: '복구 사이트 사용 불가',
      color: '#f59e0b',
    },
  ]

  const failureData = failureTypes.map((type) => ({
    ...type,
    count: events.filter(
      (event) => event.failure_type === type.key,
    ).length,
  }))

  const knownFailureCount = failureData.reduce(
    (sum, item) => sum + item.count,
    0,
  )

  const unknownFailureCount = total - knownFailureCount

  if (unknownFailureCount > 0) {
    failureData.push({
      key: 'OTHER',
      label: '기타 장애',
      color: '#94a3b8',
      count: unknownFailureCount,
    })
  }

  const [today] = useState(() => {
    const date = new Date()
    date.setHours(0, 0, 0, 0)
    return date
  })

  const dailyData = Array.from({ length: 7 }, (_, index) => {
    const date = new Date(today)
    date.setDate(today.getDate() - (6 - index))

    const nextDate = new Date(date)
    nextDate.setDate(date.getDate() + 1)

    const count = events.filter((event) => {
      const detected = new Date(event.detected_at)
      return detected >= date && detected < nextDate
    }).length

    return {
      label: `${date.getMonth() + 1}/${date.getDate()}`,
      count,
    }
  })

  const maxDailyCount = Math.max(
    1,
    ...dailyData.map((day) => day.count),
  )

  let donutOffset = 0

  return (
    <>
      <section className="welcome-section">
        <div>
          <h2>복구 운영 현황</h2>
          <p>
            Recovery Engine의 장애 이벤트와
            안전성 평가 결과를 한눈에 확인합니다.
          </p>
        </div>
        <div className="data-source">
          <span className="status-dot" />
          Recovery API 조회
        </div>
      </section>

      <section className="stats-grid">
        <StatCard
          label="전체 장애 이벤트"
          value={`${total}건`}
          description="누적 장애 이벤트"
          icon="◈"
          color="blue"
        />
        <StatCard
          label="복구 보류"
          value={`${holdCount}건`}
          description="안전성 조건 미충족"
          icon="!"
          color="orange"
        />
        <StatCard
          label="복구 완료"
          value={`${completedCount}건`}
          description="완료 상태 이벤트"
          icon="✓"
          color="blue"
        />
        <StatCard
          label="복구 실패"
          value={`${failedCount}건`}
          description="실패 상태 이벤트"
          icon="×"
          color="gray"
        />
      </section>

      <section className="dashboard-insights-grid">
        <div className="panel dashboard-status-panel">
          <div className="panel-heading">
            <div>
              <h3>복구 상태 분포</h3>
              <p>전체 장애 이벤트 기준 상태별 비중</p>
            </div>
            <span className="muted-label">{total}건</span>
          </div>

          {total === 0 ? (
            <p className="history-message">
              집계할 장애 이벤트가 없습니다.
            </p>
          ) : (
            <>
              <div
                className="dashboard-status-bar"
                role="img"
                aria-label={statusSegments
                  .map((segment) => `${segment.label} ${segment.count}건`)
                  .join(', ')}
              >
                {statusSegments
                  .filter((segment) => segment.count > 0)
                  .map((segment) => (
                    <div
                      key={segment.label}
                      className="dashboard-status-segment"
                      style={{
                        width: `${(segment.count / total) * 100}%`,
                        backgroundColor: segment.color,
                      }}
                      title={`${segment.label}: ${segment.count}건`}
                    />
                  ))}
              </div>

              <div className="dashboard-status-legend">
                {statusSegments.map((segment) => (
                  <div
                    className="dashboard-status-legend-item"
                    key={segment.label}
                  >
                    <span
                      className="dashboard-status-dot"
                      style={{ backgroundColor: segment.color }}
                    />
                    <span>{segment.label}</span>
                    <strong>{segment.count}건</strong>
                    <span>
                      ({Math.round((segment.count / total) * 100)}%)
                    </span>
                  </div>
                ))}
              </div>
            </>
          )}
        </div>

        <div className="panel dashboard-decision-panel">
          <div className="panel-heading">
            <div>
              <h3>최근 복구 판단</h3>
              <p>가장 최근에 감지된 이벤트 기준</p>
            </div>
          </div>

          {latestEvent ? (
            <div className="dashboard-decision-content">
              <div className="dashboard-decision-top">
                <span className="scenario-tag">
                  {getFailureTypeLabel(latestEvent.failure_type)}
                </span>
                <Status value={latestEvent.status} />
              </div>

              <div className="dashboard-decision-summary">
                <p className="dashboard-decision-reason">
                  {getRecoveryReasonLabel(latestEvent.reason)}
                </p>

                {latestEvent.status === 'HOLD' && (
                  <p className="dashboard-decision-guidance">
                    안전성 조건을 확인하기 전까지 복구가 보류됩니다.
                  </p>
                )}

                {latestEvent.reason &&
                  getRecoveryReasonLabel(latestEvent.reason) !==
                    latestEvent.reason && (
                    <p className="dashboard-decision-original">
                      원본 판단 사유: {latestEvent.reason}
                    </p>
                  )}
              </div>

              <div className="dashboard-decision-meta">
                <span>
                  이벤트 ID: {latestEvent.event_id.slice(0, 8)}
                </span>
                <span>
                  {new Date(latestEvent.detected_at)
                    .toLocaleString('ko-KR')}
                </span>
              </div>

              <button
                type="button"
                className="control-button control-button-secondary"
                onClick={() => onSelect(latestEvent)}
              >
                이벤트 상세 보기
              </button>
            </div>
          ) : (
            <p className="history-message">
              최근 복구 판단 기록이 없습니다.
            </p>
          )}
        </div>
      </section>

      <section className="dashboard-charts-grid">
        <div className="panel dashboard-chart-panel">
          <div className="panel-heading">
            <div>
              <h3>장애 유형 분포</h3>
              <p>전체 장애 이벤트의 유형별 비중</p>
            </div>
            <span className="muted-label">{total}건</span>
          </div>

          {total === 0 ? (
            <p className="history-message">
              표시할 장애 유형 데이터가 없습니다.
            </p>
          ) : (
            <div className="dashboard-donut-layout">
              <div className="dashboard-donut">
                <svg
                  viewBox="0 0 120 120"
                  role="img"
                  aria-label="장애 유형별 분포"
                >
                  <circle
                    cx="60"
                    cy="60"
                    r="46"
                    fill="none"
                    stroke="#e2e8f0"
                    strokeWidth="15"
                  />
                  {failureData.map((item) => {
                    const circumference = 2 * Math.PI * 46
                    const length =
                      (item.count / total) * circumference
                    const offset = donutOffset
                    donutOffset += length

                    return (
                      <circle
                        key={item.key}
                        cx="60"
                        cy="60"
                        r="46"
                        fill="none"
                        stroke={item.color}
                        strokeWidth="15"
                        strokeDasharray={`${length} ${circumference}`}
                        strokeDashoffset={-offset}
                        transform="rotate(-90 60 60)"
                      >
                        <title>
                          {item.label}: {item.count}건
                        </title>
                      </circle>
                    )
                  })}
                  <text
                    x="60"
                    y="56"
                    textAnchor="middle"
                    className="dashboard-donut-total"
                  >
                    {total}
                  </text>
                  <text
                    x="60"
                    y="72"
                    textAnchor="middle"
                    className="dashboard-donut-caption"
                  >
                    전체 이벤트
                  </text>
                </svg>
              </div>

              <div className="dashboard-chart-legend">
                {failureData.map((item) => (
                  <div
                    className="dashboard-chart-legend-item"
                    key={item.key}
                  >
                    <span
                      className="dashboard-status-dot"
                      style={{ backgroundColor: item.color }}
                    />
                    <span>{item.label}</span>
                    <strong>{item.count}건</strong>
                    <span>
                      {Math.round((item.count / total) * 100)}%
                    </span>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>

        <div className="panel dashboard-chart-panel">
          <div className="panel-heading">
            <div>
              <h3>최근 7일 장애 발생 추이</h3>
              <p>감지 시각 기준 일별 이벤트 발생 건수</p>
            </div>
          </div>

          <div
            className="dashboard-trend-chart"
            role="img"
            aria-label={dailyData
              .map((day) => `${day.label}: ${day.count}건`)
              .join(', ')}
          >
            {dailyData.map((day) => (
              <div
                className="dashboard-trend-column"
                key={day.label}
              >
                <span className="dashboard-trend-value">
                  {day.count}
                </span>
                <div className="dashboard-trend-track">
                  <div
                    className="dashboard-trend-bar"
                    style={{
                      height: `${
                        (day.count / maxDailyCount) * 100
                      }%`,
                    }}
                  />
                </div>
                <span className="dashboard-trend-label">
                  {day.label}
                </span>
              </div>
            ))}
          </div>
        </div>
      </section>

      <RecentRecoveryActivity
        events={events}
      />

      <section className="panel incidents-panel">
        <div className="panel-heading">
          <div>
            <h3>최근 장애 이벤트</h3>
            <p>최근 감지 시각 기준 최대 5건</p>
          </div>
          <span className="muted-label">
            {recentEvents.length} / {total}건
          </span>
        </div>

        <EventTable events={recentEvents} onSelect={onSelect} />
      </section>
    </>
  )
}

function Incidents({
  events,
  onSelect,
  selectedEvent,
  onClose,
}: {
  events: RecoveryEvent[]
  onSelect: (event: RecoveryEvent) => void
  selectedEvent: RecoveryEvent | null
  onClose: () => void
}) {
  return (
    <section className="page-section">
      <div className="page-intro">
        <h2>장애 이벤트</h2>
        <p>
          Recovery Engine에 저장된 장애 이벤트와 복구 판단 결과입니다.
        </p>
      </div>

      <div className="panel incidents-panel">
        <div className="panel-heading">
          <div>
            <h3>전체 장애 목록</h3>
            <p>이벤트를 선택하면 상세 정보를 확인할 수 있습니다.</p>
          </div>
          <span className="muted-label">{events.length}건</span>
        </div>

        <EventTable
          events={events}
          onSelect={onSelect}
          selectedEvent={selectedEvent}
          onClose={onClose}
        />
      </div>
    </section>
  )
}

function EventDetail({
  event,
  onClose,
}: {
  event: RecoveryEvent
  onClose: () => void
}) {
  const [history, setHistory] = useState<RecoveryHistory[]>([])
  const [historyLoading, setHistoryLoading] = useState(true)
  const [historyError, setHistoryError] = useState('')

  useEffect(() => {
    let cancelled = false

    getRecoveryHistory(event.event_id)
      .then((result) => {
        if (!cancelled) {
          setHistory(result)
          setHistoryError('')
          setHistoryLoading(false)
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setHistoryError(
            err instanceof Error
              ? err.message
              : '감사 이력을 불러오지 못했습니다.',
          )
          setHistoryLoading(false)
        }
      })

    return () => {
      cancelled = true
    }
  }, [event.event_id])

  const sortedHistory = [...history].sort(
    (a, b) =>
      new Date(a.created_at).getTime() -
        new Date(b.created_at).getTime() ||
      a.id - b.id,
  )

  return (
    <section className="panel event-detail-panel">
      <div className="panel-heading">
        <div>
          <h3>장애 이벤트 상세 정보</h3>
          <p>{event.event_id}</p>
        </div>
        <button
          className="control-button control-button-secondary"
          onClick={onClose}
        >
          닫기
        </button>
      </div>

      <div className="event-detail-grid">
        <div className="event-detail-card">
          <span className="event-detail-label">장애 유형</span>
          <strong>{getFailureTypeLabel(event.failure_type)}</strong>
        </div>

        <div className="event-detail-card">
          <span className="event-detail-label">데이터 출처</span>
          <strong>{getSourceLabel(event.source)}</strong>
        </div>

        <div className="event-detail-card">
          <span className="event-detail-label">발생 시간</span>
          <strong>{new Date(event.detected_at).toLocaleString('ko-KR')}</strong>
        </div>

        <div className="event-detail-card event-detail-status">
          <span className="event-detail-label">현재 복구 상태</span>
          <Status value={event.status} />
        </div>

        <div className="event-detail-card event-detail-wide">
          <span className="event-detail-label">Incident ID</span>
          <strong>{event.incident_id || '연결된 Incident 없음'}</strong>
        </div>

        <div className="event-detail-card">
          <span className="event-detail-label">Incident 상태</span>
          <strong>
            {event.incident_id
              ? event.incident_status === 'CLOSED'
                ? 'CLOSED (종료)'
                : 'OPEN (진행 중)'
              : '해당 없음'}
          </strong>
        </div>

        {event.incident_id && event.incident_status === 'CLOSED' && (
          <>
            <div className="event-detail-card">
              <span className="event-detail-label">종료 시간</span>
              <strong>
                {event.closed_at
                  ? new Date(event.closed_at).toLocaleString('ko-KR')
                  : '기록 없음'}
              </strong>
            </div>

            <div className="event-detail-card">
              <span className="event-detail-label">종료 담당자</span>
              <strong>{event.closed_by || '기록 없음'}</strong>
            </div>

            <div className="event-detail-card event-detail-wide">
              <span className="event-detail-label">종료 사유</span>
              <p>{event.close_reason || '기록 없음'}</p>
            </div>
          </>
        )}

        {event.incident_id &&
          event.incident_status === 'OPEN' &&
          event.status === 'HOLD' && (
            <div className="event-detail-card event-detail-wide">
              <span className="event-detail-label">HOLD 재평가</span>
              <p>
                실제 인프라 안전성 검증이 아직 연결되지 않았습니다.
                현재 재평가는 HOLD 상태를 유지하며 판단 이력만 기록합니다.
                현재 환경에서는 화면을 통한 재평가 요청이 제한됩니다.
              </p>
            </div>
          )}

        <div className="event-detail-card event-detail-wide">
          <span className="event-detail-label">장애 발생 내용</span>
          <p>{event.description || '내용 없음'}</p>
        </div>

        <div className="event-detail-decision">
          <span className="event-detail-label">현재 판단 사유</span>
          <p>{getRecoveryReasonLabel(event.reason)}</p>
        </div>
      </div>

      <RecoveryExecutionProgress key={event.event_id} eventId={event.event_id} />

      <div className="recovery-history-section">
        <div className="recovery-history-heading">
          <h3>복구 상태 변경 이력</h3>
          <p>Recovery Engine에서 기록한 실제 상태 전이 및 감사 이력입니다.</p>
        </div>

        {historyLoading ? (
          <p className="history-message">감사 이력을 불러오는 중입니다...</p>
        ) : historyError ? (
          <p className="history-message history-error">{historyError}</p>
        ) : sortedHistory.length === 0 ? (
          <p className="history-message">기록된 감사 이력이 없습니다.</p>
        ) : (
          <div className="recovery-timeline">
            {sortedHistory.map((item) => (
              <div className="recovery-timeline-item" key={item.id}>
                <div className="recovery-timeline-marker" />
                <div className="recovery-timeline-content">
                  <div className="recovery-timeline-top">
                    <strong>{getStatusLabel(item.to_status)}</strong>
                    <span>
                      {new Date(item.created_at).toLocaleString('ko-KR')}
                    </span>
                  </div>
                  <div className="recovery-timeline-transition">
                    {item.from_status
                      ? getStatusLabel(item.from_status)
                      : '최초 상태'}
                    {' → '}
                    {getStatusLabel(item.to_status)}
                  </div>
                  <p>{getRecoveryReasonLabel(item.reason)}</p>
                </div>
              </div>
            ))}
          </div>
        )}
      </div>
    </section>
  )
}

function AuditLogs({
  events,
}: {
  events: RecoveryEvent[]
}) {
  const [history, setHistory] = useState<RecoveryHistory[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [retryCount, setRetryCount] = useState(0)
  const [searchQuery, setSearchQuery] = useState('')
  const [failureFilter, setFailureFilter] = useState('ALL')
  const [statusFilter, setStatusFilter] = useState('ALL')
  const [expandedHistoryKey, setExpandedHistoryKey] =
    useState<string | null>(null)
  const [expandedEventId, setExpandedEventId] =
    useState<string | null>(null)
  const [currentPage, setCurrentPage] = useState(1)

  const PAGE_SIZE = 10

  const eventIds = events.map((event) => event.event_id).join('|')

  useEffect(() => {
    let cancelled = false

    async function loadHistory() {
      setLoading(true)
      setError('')

      const ids = eventIds ? eventIds.split('|') : []

      const results = await Promise.allSettled(
        ids.map((id) => getRecoveryHistory(id)),
      )

      if (cancelled) return

      const combined: RecoveryHistory[] = []
      let failed = 0

      results.forEach((result) => {
        if (result.status === 'fulfilled') {
          combined.push(...result.value)
        } else {
          failed += 1
        }
      })

      combined.sort(
        (a, b) =>
          new Date(b.created_at).getTime() -
            new Date(a.created_at).getTime() ||
          b.id - a.id,
      )

      setHistory(combined)

      if (failed > 0) {
        setError(
          `${failed}개 이벤트의 감사 이력을 조회하지 못했습니다.`,
        )
      }

      setLoading(false)
    }

    void loadHistory()

    return () => {
      cancelled = true
    }
  }, [eventIds, retryCount])

  const eventMap = new Map(
    events.map((event) => [event.event_id, event]),
  )

  // 1. 전체 감사 이력을 이벤트 ID별로 먼저 그룹화
  const groupedHistory = history.reduce<
    Array<{ eventId: string; items: RecoveryHistory[] }>
  >((groups, item) => {
    const group = groups.find(
      (entry) => entry.eventId === item.event_id,
    )

    if (group) {
      group.items.push(item)
    } else {
      groups.push({
        eventId: item.event_id,
        items: [item],
      })
    }

    return groups
  }, [])

  // 2. 그룹 내부 이력을 최신순으로 정렬
  groupedHistory.forEach((group) => {
    group.items.sort(
      (a, b) =>
        new Date(b.created_at).getTime() -
          new Date(a.created_at).getTime() ||
        b.id - a.id,
    )
  })

  // 3. 검색 및 필터는 이벤트 그룹 단위로 적용
  const filteredGroups = groupedHistory.filter((group) => {
    const query = searchQuery.trim().toLowerCase()
    const event = eventMap.get(group.eventId)

    const matchesSearch =
      query === '' ||
      group.eventId.toLowerCase().includes(query) ||
      group.items.some((item) =>
        (item.reason || '').toLowerCase().includes(query),
      )

    const matchesFailure =
      failureFilter === 'ALL' ||
      event?.failure_type === failureFilter

    const matchesStatus =
      statusFilter === 'ALL' ||
      group.items.some((item) => item.to_status === statusFilter)

    return matchesSearch && matchesFailure && matchesStatus
  })

  const totalPages = Math.max(
    1,
    Math.ceil(filteredGroups.length / PAGE_SIZE),
  )

  const safeCurrentPage = Math.min(currentPage, totalPages)

  const paginatedGroups = filteredGroups.slice(
    (safeCurrentPage - 1) * PAGE_SIZE,
    safeCurrentPage * PAGE_SIZE,
  )

  const resetFilters = () => {
    setSearchQuery('')
    setFailureFilter('ALL')
    setStatusFilter('ALL')
    setCurrentPage(1)
  }

  return (
    <section className="page-section">
      <div className="page-intro">
        <h2>감사 이력</h2>
        <p>
          Recovery Engine이 기록한 실제 복구 상태 변경과
          판단 사유를 시간순으로 확인합니다.
        </p>
      </div>

      <div className="panel incidents-panel">
        <div className="panel-heading">
          <div>
            <h3>복구 상태 변경 로그</h3>
            <p>개별 상태 전이를 최신 기록부터 표시합니다.</p>
          </div>
          <span className="muted-label">
            {filteredGroups.length} / {groupedHistory.length}개 이벤트
          </span>
        </div>

        <div className="audit-filter-bar">
          <input
            className="audit-search-input"
            type="search"
            placeholder="이벤트 ID 또는 판단 사유 검색"
            aria-label="감사 이력 검색"
            value={searchQuery}
            onChange={(event) => {
              setSearchQuery(event.target.value)
              setCurrentPage(1)
            }}
          />

          <select
            className="audit-filter-select"
            aria-label="장애 유형 필터"
            value={failureFilter}
            onChange={(event) => {
              setFailureFilter(event.target.value)
              setCurrentPage(1)
            }}
          >
            <option value="ALL">전체 장애 유형</option>
            <option value="SITE_OUTAGE">사이트 장애</option>
            <option value="RECOVERY_UNAVAILABLE">
              복구 사이트 사용 불가
            </option>
          </select>

          <select
            className="audit-filter-select"
            aria-label="변경 상태 필터"
            value={statusFilter}
            onChange={(event) => {
              setStatusFilter(event.target.value)
              setCurrentPage(1)
            }}
          >
            <option value="ALL">전체 변경 상태</option>
            <option value="DETECTED">장애 감지</option>
            <option value="VALIDATING">안전성 검증</option>
            <option value="HOLD">복구 보류</option>
            <option value="COMPLETED">복구 완료</option>
            <option value="FAILED">복구 실패</option>
            <option value="WAITING_APPROVAL">승인 대기</option>
            <option value="RECOVERING">복구 진행 중</option>
            <option value="VERIFYING">복구 결과 검증</option>
          </select>

          <button
            type="button"
            className="control-button control-button-secondary"
            onClick={resetFilters}
          >
            필터 초기화
          </button>

          <button
            type="button"
            className="control-button control-button-secondary"
            onClick={() => setRetryCount((count) => count + 1)}
            disabled={loading}
          >
            새로고침
          </button>
        </div>

        {error && (
          <p className="history-message history-error" role="alert">
            {error} 조회된 기록은 계속 표시합니다.
          </p>
        )}

        {loading ? (
          <p className="history-message">
            감사 이력을 불러오는 중입니다...
          </p>
        ) : filteredGroups.length === 0 ? (
          <div className="audit-empty-state">
            <h3>표시할 감사 이력이 없습니다.</h3>
            <p>검색 조건을 변경하거나 새로고침해 주세요.</p>
          </div>
        ) : (
          <>
          <div className="table-wrapper">
            <table className="data-table">
              <thead>
                <tr>
                  <th>이벤트 ID</th>
                  <th>장애 유형</th>
                  <th>현재 상태</th>
                  <th>변경 횟수</th>
                  <th>최근 변경 시각</th>
                  <th>최근 판단 사유</th>
                </tr>
              </thead>
              <tbody>
                {paginatedGroups.map((group) => {
                  const event = eventMap.get(group.eventId)
                  const latestHistory = group.items[0]
                  const isEventExpanded =
                    expandedEventId === group.eventId

                  return (
                    <Fragment key={group.eventId}>
                      <tr
                        className={
                          isEventExpanded
                            ? 'audit-event-group-row audit-event-group-expanded'
                            : 'audit-event-group-row'
                        }
                      >
                        <td className="event-id">
                          <button
                            type="button"
                            className="audit-event-toggle"
                            aria-expanded={isEventExpanded}
                            onClick={() => {
                              setExpandedEventId((current) =>
                                current === group.eventId
                                  ? null
                                  : group.eventId,
                              )
                              setExpandedHistoryKey(null)
                            }}
                          >
                            <span className="audit-expand-icon">
                              {isEventExpanded ? '▼' : '▶'}
                            </span>
                            <span title={group.eventId}>
                              {group.eventId.slice(0, 8)}
                            </span>
                          </button>
                        </td>

                        <td>
                          {event
                            ? getFailureTypeLabel(event.failure_type)
                            : '정보 없음'}
                        </td>

                        <td>
                          <Status value={latestHistory.to_status} />
                        </td>

                        <td>{group.items.length}건</td>

                        <td>
                          {new Date(
                            latestHistory.created_at,
                          ).toLocaleString('ko-KR')}
                        </td>

                        <td>
                          {getRecoveryReasonLabel(latestHistory.reason)}
                        </td>
                      </tr>

                      {isEventExpanded && (
                        <tr className="audit-event-history-row">
                          <td colSpan={6}>
                            <div className="audit-event-history">
                              <div className="audit-event-history-heading">
                                <strong>상태 변경 이력</strong>
                                <span>{group.items.length}건</span>
                              </div>

                              <div className="audit-event-history-list">
                                {group.items.map((item) => {
                                  const historyKey =
                                    `${item.event_id}-${item.id}`

                                  const isHistoryExpanded =
                                    expandedHistoryKey === historyKey

                                  return (
                                    <div
                                      className="audit-history-entry"
                                      key={historyKey}
                                    >
                                      <button
                                        type="button"
                                        className={
                                          isHistoryExpanded
                                            ? 'audit-history-select audit-history-selected'
                                            : 'audit-history-select'
                                        }
                                        aria-expanded={isHistoryExpanded}
                                        onClick={() =>
                                          setExpandedHistoryKey(
                                            (current) =>
                                              current === historyKey
                                                ? null
                                                : historyKey,
                                          )
                                        }
                                      >
                                        <span className="audit-history-time">
                                          {new Date(
                                            item.created_at,
                                          ).toLocaleString('ko-KR')}
                                        </span>

                                        <span className="audit-history-transition">
                                          {item.from_status
                                            ? getStatusLabel(item.from_status)
                                            : '최초 상태'}
                                          {' → '}
                                          {getStatusLabel(item.to_status)}
                                        </span>

                                        <Status value={item.to_status} />

                                        <span className="audit-history-arrow">
                                          {isHistoryExpanded ? '▲' : '▼'}
                                        </span>
                                      </button>

                                      {isHistoryExpanded && (
                                        <div className="audit-history-detail">
                                          <div className="audit-history-detail-grid">
                                            <div>
                                              <span>이벤트 ID</span>
                                              <strong>{item.event_id}</strong>
                                            </div>

                                            <div>
                                              <span>장애 유형</span>
                                              <strong>
                                                {event
                                                  ? getFailureTypeLabel(
                                                      event.failure_type,
                                                    )
                                                  : '정보 없음'}
                                              </strong>
                                            </div>

                                            <div>
                                              <span>변경 시각</span>
                                              <strong>
                                                {new Date(
                                                  item.created_at,
                                                ).toLocaleString('ko-KR')}
                                              </strong>
                                            </div>

                                            <div>
                                              <span>이전 상태</span>
                                              <strong>
                                                {item.from_status
                                                  ? getStatusLabel(
                                                      item.from_status,
                                                    )
                                                  : '최초 상태'}
                                              </strong>
                                            </div>

                                            <div>
                                              <span>변경 상태</span>
                                              <strong>
                                                {getStatusLabel(
                                                  item.to_status,
                                                )}
                                              </strong>
                                            </div>

                                            <div className="audit-history-reason">
                                              <span>판단 사유</span>
                                              <p>
                                                {getRecoveryReasonLabel(
                                                  item.reason,
                                                )}
                                              </p>
                                            </div>

                                            {event && (
                                              <div className="audit-history-reason">
                                                <span>장애 발생 내용</span>
                                                <p>
                                                  {event.description ||
                                                    '내용 없음'}
                                                </p>
                                              </div>
                                            )}
                                          </div>
                                        </div>
                                      )}
                                    </div>
                                  )
                                })}
                              </div>
                            </div>
                          </td>
                        </tr>
                      )}
                    </Fragment>
                  )
                })}
              </tbody>
            </table>
          </div>

          <div className="audit-pagination">
            <button
              type="button"
              className="control-button control-button-secondary"
              disabled={safeCurrentPage === 1}
              onClick={() =>
                setCurrentPage((page) => Math.max(1, page - 1))
              }
            >
              이전
            </button>

            <div className="audit-pagination-pages">
              {Array.from(
                { length: totalPages },
                (_, index) => index + 1,
              ).map((page) => (
                <button
                  type="button"
                  key={page}
                  className={
                    page === safeCurrentPage
                      ? 'audit-page-button audit-page-active'
                      : 'audit-page-button'
                  }
                  aria-current={
                    page === safeCurrentPage ? 'page' : undefined
                  }
                  onClick={() => setCurrentPage(page)}
                >
                  {page}
                </button>
              ))}
            </div>

            <button
              type="button"
              className="control-button control-button-secondary"
              disabled={safeCurrentPage === totalPages}
              onClick={() =>
                setCurrentPage((page) =>
                  Math.min(totalPages, page + 1),
                )
              }
            >
              다음
            </button>

            <span className="audit-pagination-info">
              {safeCurrentPage} / {totalPages} 페이지
            </span>
          </div>
          </>
        )}
      </div>
    </section>
  )
}

function RecoveryFlow({
  events,
}: {
  events: RecoveryEvent[]
}) {
  const [selectedId, setSelectedId] = useState('')
  const [history, setHistory] = useState<RecoveryHistory[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')

  const selectedEvent = events.find(
    (event) => event.event_id === selectedId,
  )

  useEffect(() => {
    if (!selectedId) return

    let cancelled = false

    getRecoveryHistory(selectedId)
      .then((result) => {
        if (!cancelled) {
          setHistory(result)
          setError('')
          setLoading(false)
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setError(
            err instanceof Error
              ? err.message
              : '복구 이력을 불러오지 못했습니다.',
          )
          setLoading(false)
        }
      })

    return () => {
      cancelled = true
    }
  }, [selectedId])

  const handleSelect = (eventId: string) => {
    setSelectedId(eventId)
    setHistory([])
    setError('')
    setLoading(Boolean(eventId))
  }

  const sortedHistory = [...history].sort(
    (a, b) =>
      new Date(a.created_at).getTime() -
        new Date(b.created_at).getTime() ||
      a.id - b.id,
  )

  const latestHistory = sortedHistory.length > 0
    ? sortedHistory[sortedHistory.length - 1]
    : null

  const isStatusConsistent =
    latestHistory !== null &&
    latestHistory.to_status === selectedEvent?.status

  return (
    <section className="page-section">
      <div className="page-intro">
        <h2>복구 진행 흐름</h2>
        <p>
          Recovery State Machine의 실제 상태 전이와
          복구 진행 결과를 확인합니다.
        </p>
      </div>

      <div className="panel recovery-flow-panel">
        <div className="panel-heading">
          <div>
            <h3>복구 이벤트 선택</h3>
            <p>조회할 장애 이벤트를 선택하세요.</p>
          </div>
          <span className="muted-label">
            {events.length}건
          </span>
        </div>

        <select
          className="recovery-flow-select"
          value={selectedId}
          onChange={(event) =>
            handleSelect(event.target.value)
          }
        >
          <option value="">장애 이벤트를 선택하세요</option>
          {events.map((event) => (
            <option
              key={event.event_id}
              value={event.event_id}
            >
              {event.event_id.slice(0, 8)}
              {' · '}
              {getFailureTypeLabel(event.failure_type)}
              {' · '}
              {getStatusLabel(event.status)}
            </option>
          ))}
        </select>

        {!selectedEvent ? (
          <div className="recovery-flow-empty">
            <h3>선택된 장애 이벤트가 없습니다.</h3>
            <p>이벤트를 선택하면 복구 진행 흐름을 표시합니다.</p>
          </div>
        ) : (
          <>
            <div className="recovery-flow-summary">
              <div>
                <span>이벤트 ID</span>
                <strong>{selectedEvent.event_id}</strong>
              </div>
              <div>
                <span>장애 유형</span>
                <strong>
                  {getFailureTypeLabel(
                    selectedEvent.failure_type,
                  )}
                </strong>
              </div>
              <div>
                <span>현재 복구 상태</span>
                <Status value={selectedEvent.status} />
              </div>
            </div>

            <div className="recovery-flow-reason">
              <strong>현재 판단 사유</strong>
              <p>{getRecoveryReasonLabel(selectedEvent.reason)}</p>
            </div>

            {latestHistory && (
              <div
                className={
                  isStatusConsistent
                    ? 'recovery-consistency consistency-success'
                    : 'recovery-consistency consistency-warning'
                }
                role={isStatusConsistent ? 'status' : 'alert'}
              >
                <strong>
                  {isStatusConsistent
                    ? '상태 일치 확인'
                    : '상태 불일치 감지'}
                </strong>

                <p>
                  현재 이벤트 상태:
                  {' '}
                  {getStatusLabel(selectedEvent.status)}
                </p>

                <p>
                  마지막 이력 상태:
                  {' '}
                  {getStatusLabel(latestHistory.to_status)}
                </p>

                {!isStatusConsistent && (
                  <span>
                    현재 이벤트 상태와 마지막 상태 변경 기록을
                    확인해야 합니다.
                  </span>
                )}
              </div>
            )}

            <RecoveryExecutionProgress key={selectedEvent.event_id} eventId={selectedEvent.event_id} />

            <div className="recovery-flow-history">
              <h3>실제 복구 상태 전이</h3>

              {loading ? (
                <p className="history-message">
                  복구 이력을 불러오는 중입니다...
                </p>
              ) : error ? (
                <p className="history-message history-error">
                  {error}
                </p>
              ) : sortedHistory.length === 0 ? (
                <p className="history-message">
                  기록된 상태 변경 이력이 없습니다.
                </p>
              ) : (
                <RecoveryHistoryGauge key={selectedId} history={sortedHistory} showMetrics />
              )}
            </div>
          </>
        )}
      </div>
    </section>
  )
}

function GenericPage({ page }: { page: Page }) {
  const descriptions: Record<Page, string> = {
    대시보드: '',
    '인프라 현황': '운영 사이트와 대기 사이트의 인프라 상태를 확인합니다.',
    '장애 이벤트': '',
    '복구 진행 흐름': 'Recovery State Machine의 상태 정보를 확인합니다.',
     '감사 이력': '장애 판단 및 상태 변경 감사 이력을 확인합니다.',
    '알림 센터': '복구 보류 및 실패 알림과 운영자 확인 상태를 관리합니다.',
  }

  return (
    <section className="page-section">
      <div className="page-intro">
        <h2>{page}</h2>
        <p>{descriptions[page] || '해당 기능은 다음 개발 단계에서 연결합니다.'}</p>
      </div>
      <div className="panel empty-state">
        <div className="empty-icon">◫</div>
        <h3>{page} 화면 준비 중</h3>
        <p>기존 Recovery Engine API 연동을 순차적으로 진행하고 있습니다.</p>
        <span className="scenario-tag">개발 진행 중</span>
      </div>
    </section>
  )
}

function ControlCenter({
  onLogout,
}: {
  onLogout: () => void
}) {
  const [activePage, setActivePage] = useState<Page>('대시보드')
  const [unacknowledgedCount, setUnacknowledgedCount] = useState<number | null>(null)
  const [events, setEvents] = useState<RecoveryEvent[]>([])
  const [selectedEvent, setSelectedEvent] = useState<RecoveryEvent | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const refreshNotificationCount = useCallback(async () => {
    try {
      const count = await getUnacknowledgedCount()
      setUnacknowledgedCount(count)
    } catch (err) {
      console.error('미확인 알림 건수 조회 실패:', err)
    }
  }, [])

  useEffect(() => {
    void refreshNotificationCount()

    const timer = window.setInterval(() => {
      void refreshNotificationCount()
    }, 10000)

    return () => window.clearInterval(timer)
  }, [refreshNotificationCount])

  useEffect(() => {
    if (activePage === '알림 센터') {
      void refreshNotificationCount()
    }
  }, [activePage, refreshNotificationCount])

  const loadEvents = useCallback(async () => {
    setLoading(true)
    setError('')

    try {
      const result = await getRecoveryEvents()
      setEvents(result)
    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : '장애 이벤트를 불러오지 못했습니다.',
      )
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    let cancelled = false

    const initializeEvents = async () => {
      try {
        const result = await getRecoveryEvents()

        if (!cancelled) {
          setEvents(result)
          setError('')
        }
      } catch (err) {
        if (!cancelled) {
          setError(
            err instanceof Error
              ? err.message
              : '장애 이벤트를 불러오지 못했습니다.',
          )
        }
      } finally {
        if (!cancelled) {
          setLoading(false)
        }
      }
    }

    void initializeEvents()

    const timer = window.setInterval(() => {
      void initializeEvents()
    }, 2000)

    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [])

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">E</div>
          <div>
            <strong>ELDERBERRY</strong>
            <span>복구 관제 플랫폼</span>
          </div>
        </div>

        <div className="sidebar-environment">
          <span className="status-dot" />
          {ENVIRONMENT_LABEL}
        </div>

        <nav className="navigation">
          {navigation.map((group) => (
            <div className="nav-group" key={group.section}>
              <div className="nav-section-title">{group.section}</div>
              {group.items.map((item) => (
                <button
                  key={item.name}
                  className={`nav-item ${activePage === item.name ? 'active' : ''}`}
                  onClick={() => {
                    setActivePage(item.name)
                    setSelectedEvent(null)
                  }}
                >
                  <span className="nav-icon">
                    <item.icon size={19} strokeWidth={1.8} aria-hidden="true" />
                  </span>
                  {item.name}
                  {item.name === '알림 센터' &&
                    unacknowledgedCount !== null &&
                    unacknowledgedCount > 0 && (
                      <span
                        className="notification-nav-badge"
                        aria-label={`미확인 알림 ${unacknowledgedCount}건`}
                      >
                        {unacknowledgedCount > 99
                          ? '99+'
                          : unacknowledgedCount}
                      </span>
                    )}
                </button>
              ))}
            </div>
          ))}
        </nav>

        <div className="sidebar-bottom">
          <div className="engine-status">
            <span className="status-dot" />
            <div>
              <strong>통합 관제 시스템</strong>
              <span>선택형 독립 모듈</span>
            </div>
          </div>
          <div className="sidebar-version">Elderberry Recovery Engine</div>
        </div>
      </aside>

      <main className="main-content">
        <Header page={activePage} onLogout={onLogout} />

        <div className="page-content">
          {activePage !== '인프라 현황' && activePage !== '알림 센터' && (
          <div
            style={{
              display: 'flex',
              justifyContent: 'flex-end',
              alignItems: 'center',
              gap: 12,
              marginBottom: 16,
            }}
          >
            <span className="muted-label">
              {loading ? '데이터 조회 중...' : error ? 'API 연결 오류' : 'API 연결 정상'}
            </span>
            <button
              className="control-button control-button-primary"
              onClick={() => void loadEvents()}
              disabled={loading}
            >
              {loading ? '조회 중' : '새로고침'}
            </button>
          </div>
          )}

          {activePage !== '인프라 현황' && activePage !== '알림 센터' && error && (
            <div className="api-error-feedback" role="alert">
              장애 이벤트 조회 실패: {error}
            </div>
          )}

          {activePage !== '인프라 현황' && activePage !== '알림 센터' && loading && (
            <div className="panel empty-state">
              <h3>데이터를 불러오고 있습니다.</h3>
              <p>Recovery Engine API에 연결하고 있습니다.</p>
            </div>
          )}

          {(activePage === '인프라 현황' || activePage === '알림 센터' || (!loading && !error)) && (
            <>
              {activePage === '인프라 현황' ? (
                <InfrastructurePage />
              ) : activePage === '알림 센터' ? (
                <NotificationCenter onAcknowledged={refreshNotificationCount} />
              ) : activePage === '대시보드' ? (
                <Overview
                  events={events}
                  onSelect={(event) => setSelectedEvent(event)}
                />
              ) : activePage === '장애 이벤트' ? (
                <Incidents
                  events={events}
                  onSelect={(event) => setSelectedEvent(event)}
                  selectedEvent={selectedEvent}
                  onClose={() => setSelectedEvent(null)}
                />
              ) : activePage === '감사 이력' ? (
                <AuditLogs events={events} />
              ) : activePage === '복구 진행 흐름' ? (
                <RecoveryFlow events={events} />
              ) : (
                <GenericPage page={activePage} />
              )}

              {selectedEvent && activePage !== '장애 이벤트' && (
                <EventDetail
                  key={selectedEvent.event_id}
                  event={selectedEvent}
                  onClose={() => setSelectedEvent(null)}
                />
              )}
            </>
          )}

          <footer className="page-footer">
            엘더베리 복구 플랫폼 · 통합 관제 시스템
            <span>선택형 독립 모듈</span>
          </footer>
        </div>
      </main>
    </div>
  )
}

function App() {
  const [authenticated, setAuthenticated] = useState(false)

  useEffect(() => {
    const handleAuthInvalidated = () => {
      setAuthenticated(false)
    }

    window.addEventListener(
      ADMIN_AUTH_INVALIDATED_EVENT,
      handleAuthInvalidated,
    )

    return () => {
      window.removeEventListener(
        ADMIN_AUTH_INVALIDATED_EVENT,
        handleAuthInvalidated,
      )
    }
  }, [])

  const handleAuthenticated = (apiKey: string) => {
    setAdminApiKey(apiKey)
    setAuthenticated(true)
  }

  const handleLogout = () => {
    clearAdminApiKey()
    setAuthenticated(false)
  }

  if (!authenticated) {
    return (
      <AdminLogin
        onAuthenticated={handleAuthenticated}
      />
    )
  }

  return <ControlCenter onLogout={handleLogout} />
}

export default App
